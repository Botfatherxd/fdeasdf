import asyncio
import html
import json
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone

import aiosqlite
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatType, ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandObject, CommandStart, Filter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (BotCommand, CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup,
                           LabeledPrice, LinkPreviewOptions, Message, PreCheckoutQuery)
from dotenv import load_dotenv

# ======================================================================
# Конфигурация (всё берётся из переменных окружения)
# ======================================================================
load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_USERNAME = os.getenv("ADMIN_USERNAME", "aqrip").lstrip("@").lower()
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if x}
DELIVERY_USERNAME = os.getenv("DELIVERY_USERNAME", "cardgiver0").lstrip("@").lower()
DB_PATH = os.getenv("DB_PATH", "data/bot.db")
DEFAULT_PRICE = int(os.getenv("PRICE_STARS", "25"))
DEFAULT_EFFECT = os.getenv("EFFECT_ID", "5046509860389126442")

MSK = timezone(timedelta(hours=3))
INVOICE_TTL = 300  # секунд на оплату счёта
STYLES = ["primary", "success", "danger", "default"]
STYLE_NAMES = {"primary": "синий", "success": "зелёный", "danger": "красный", "default": "обычный"}

# ======================================================================
# База данных
# ======================================================================
_db: aiosqlite.Connection | None = None
_admins: set[int] = set(ADMIN_IDS)

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
    id INTEGER PRIMARY KEY, username TEXT, first_name TEXT,
    lang TEXT, joined INTEGER, blocked INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS orders(
    id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, username TEXT,
    stars INTEGER, charge_id TEXT, status TEXT, created INTEGER, recipient TEXT);
CREATE TABLE IF NOT EXISTS invoices(
    id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, recipient TEXT,
    message_id INTEGER, created INTEGER, status TEXT);
CREATE TABLE IF NOT EXISTS referrals(
    referred_id INTEGER PRIMARY KEY, referrer_id INTEGER, created INTEGER, rewarded INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS wallet(
    user_id INTEGER PRIMARY KEY, balance INTEGER DEFAULT 0, earned INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS withdrawals(
    id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, username TEXT, amount INTEGER,
    details TEXT, status TEXT, created INTEGER);
CREATE TABLE IF NOT EXISTS channels(
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER UNIQUE, title TEXT, url TEXT);
CREATE TABLE IF NOT EXISTS tickets(
    id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, username TEXT, status TEXT,
    created INTEGER, updated INTEGER);
CREATE TABLE IF NOT EXISTS ticket_msgs(
    id INTEGER PRIMARY KEY AUTOINCREMENT, ticket_id INTEGER, sender TEXT, text TEXT, created INTEGER);
CREATE TABLE IF NOT EXISTS reviews(
    id INTEGER PRIMARY KEY AUTOINCREMENT, order_id INTEGER UNIQUE, user_id INTEGER, username TEXT,
    q1 INTEGER, q2 INTEGER, q3 INTEGER, rating INTEGER, comment TEXT,
    status TEXT DEFAULT 'draft', hidden INTEGER DEFAULT 0, created INTEGER);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
"""


async def db_init():
    global _db
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    _db = await aiosqlite.connect(DB_PATH)
    _db.row_factory = aiosqlite.Row
    await _db.executescript(SCHEMA)
    try:
        await _db.execute("ALTER TABLE orders ADD COLUMN recipient TEXT")
    except Exception:
        pass
    await _db.commit()
    raw = await get_setting("admin_ids")
    if raw and not ADMIN_IDS:
        _admins.update(json.loads(raw))


async def fetch(sql, args=(), one=False):
    async with _db.execute(sql, args) as cur:
        rows = await cur.fetchall()
    if one:
        return rows[0] if rows else None
    return rows


async def execute(sql, args=()):
    cur = await _db.execute(sql, args)
    await _db.commit()
    return cur.lastrowid


async def get_setting(key, default=None):
    r = await fetch("SELECT value FROM settings WHERE key=?", (key,), one=True)
    return r["value"] if r else default


async def set_setting(key, value):
    await execute("INSERT INTO settings(key,value) VALUES(?,?) "
                  "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))


async def del_setting(key):
    await execute("DELETE FROM settings WHERE key=?", (key,))


async def get_price() -> int:
    return int(await get_setting("price", DEFAULT_PRICE))


async def get_effect():
    v = await get_setting("effect", DEFAULT_EFFECT)
    return v if v and v != "-" else None


async def get_review(oid):
    return await fetch("SELECT * FROM reviews WHERE order_id=?", (oid,), one=True)


async def review_start(oid, uid, username):
    await execute("INSERT OR IGNORE INTO reviews(order_id,user_id,username,created) VALUES(?,?,?,?)",
                  (oid, uid, username, int(time.time())))


async def review_set(oid, col, val):
    if col in ("q1", "q2", "q3", "rating"):
        await execute(f"UPDATE reviews SET {col}=? WHERE order_id=?", (val, oid))


async def review_stats():
    r = await fetch("SELECT AVG(rating) a, COUNT(*) c FROM reviews WHERE status='done' AND hidden=0", one=True)
    return (f"{r['a']:.1f}" if r["a"] else "-"), r["c"]


async def recent_reviews(n):
    return await fetch("SELECT * FROM reviews WHERE status='done' AND hidden=0 ORDER BY id DESC LIMIT ?", (n,))


async def pending_review_order(uid):
    return await fetch(
        "SELECT o.* FROM orders o LEFT JOIN reviews r ON r.order_id=o.id AND r.status='done' "
        "WHERE o.user_id=? AND o.status='delivered' AND r.id IS NULL ORDER BY o.id DESC LIMIT 1",
        (uid,), one=True)


def gram(n) -> str:
    return f"{n / 1000:.3f}"


async def ref_reward() -> int:
    return int(await get_setting("ref_reward", 50))


async def ref_min() -> int:
    return int(await get_setting("ref_min", 2000))


async def wallet(uid):
    r = await fetch("SELECT balance, earned FROM wallet WHERE user_id=?", (uid,), one=True)
    return (r["balance"], r["earned"]) if r else (0, 0)


async def wallet_add(uid, amount, earned=True):
    await execute(
        "INSERT INTO wallet(user_id,balance,earned) VALUES(?,?,?) ON CONFLICT(user_id) DO UPDATE SET "
        "balance=balance+excluded.balance, earned=earned+excluded.earned",
        (uid, amount, amount if earned else 0))


async def wallet_take(uid, amount) -> bool:
    cur = await _db.execute("UPDATE wallet SET balance=balance-? WHERE user_id=? AND balance>=?",
                            (amount, uid, amount))
    await _db.commit()
    return cur.rowcount > 0


async def ref_stats(uid):
    total = (await fetch("SELECT COUNT(*) c FROM referrals WHERE referrer_id=?", (uid,), one=True))["c"]
    bought = (await fetch("SELECT COUNT(*) c FROM referrals WHERE referrer_id=? AND rewarded=1", (uid,), one=True))["c"]
    return total, bought


async def audience_ids(aud):
    base = "SELECT id FROM users WHERE blocked=0"
    buyers = "(SELECT user_id FROM orders WHERE status!='refunded')"
    sql = {
        "buyers": f"{base} AND id IN {buyers}",
        "nobuy": f"{base} AND id NOT IN {buyers}",
        "ru": f"{base} AND lang='ru'",
        "en": f"{base} AND lang='en'",
    }.get(aud, base)
    return [r["id"] for r in await fetch(sql)]


async def sale_open() -> bool:
    return await get_setting("sale_off", "0") != "1"


async def is_paused() -> bool:
    return await get_setting("paused", "0") == "1"


async def upsert_user(u):
    await execute("INSERT INTO users(id,username,first_name,joined) VALUES(?,?,?,?) "
                  "ON CONFLICT(id) DO UPDATE SET username=excluded.username, "
                  "first_name=excluded.first_name, blocked=0",
                  (u.id, u.username, u.first_name, int(time.time())))


async def get_lang(uid):
    r = await fetch("SELECT lang FROM users WHERE id=?", (uid,), one=True)
    return r["lang"] if r else None


async def set_lang(uid, lang):
    await execute("UPDATE users SET lang=? WHERE id=?", (lang, uid))


async def user_ids():
    return [r["id"] for r in await fetch("SELECT id FROM users WHERE blocked=0")]


async def mark_blocked(uid):
    await execute("UPDATE users SET blocked=1 WHERE id=?", (uid,))


async def add_order(user, stars, charge_id, recipient):
    return await execute(
        "INSERT INTO orders(user_id,username,stars,charge_id,status,created,recipient) VALUES(?,?,?,?,?,?,?)",
        (user.id, user.username, stars, charge_id, "paid", int(time.time()), recipient))


async def get_order(oid):
    return await fetch("SELECT * FROM orders WHERE id=?", (oid,), one=True)


async def set_order_status(oid, status):
    await execute("UPDATE orders SET status=? WHERE id=?", (status, oid))


async def user_orders(uid):
    return await fetch("SELECT * FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 10", (uid,))


async def get_stats():
    day = int(time.time()) - 86400

    async def one(sql, args=()):
        return (await fetch(sql, args, one=True))[0]

    return {
        "users": await one("SELECT COUNT(*) FROM users"),
        "new24": await one("SELECT COUNT(*) FROM users WHERE joined>?", (day,)),
        "blocked": await one("SELECT COUNT(*) FROM users WHERE blocked=1"),
        "langs": await fetch("SELECT COALESCE(lang,'-') l, COUNT(*) c FROM users GROUP BY lang"),
        "pending": await one("SELECT COUNT(*) FROM orders WHERE status='paid'"),
        "delivered": await one("SELECT COUNT(*) FROM orders WHERE status='delivered'"),
        "refunded": await one("SELECT COUNT(*) FROM orders WHERE status='refunded'"),
        "revenue": await one("SELECT COALESCE(SUM(stars),0) FROM orders WHERE status!='refunded'"),
        "rev24": await one("SELECT COALESCE(SUM(stars),0) FROM orders "
                           "WHERE status!='refunded' AND created>?", (day,)),
    }


async def is_admin(user) -> bool:
    if user.id in _admins:
        return True
    if ADMIN_IDS:
        return False
    if user.username and user.username.lower() == ADMIN_USERNAME:
        _admins.add(user.id)
        await set_setting("admin_ids", json.dumps(sorted(_admins)))
        return True
    return False


# ======================================================================
# Тексты, кнопки, эмодзи
# ======================================================================
FALLBACK = {
    "blue": "💠", "card": "💳", "star": "⭐", "info": "🔹", "buy": "💎", "check": "✅",
    "faq": "🔷", "support": "💬", "lang": "🌐", "profile": "👤", "back": "◀️", "rocket": "🚀",
}
EMOJI_LABELS = {
    "blue": "Маркер списка", "card": "Карта", "star": "Звезда", "info": "Инфо", "buy": "Покупка",
    "check": "Галочка", "faq": "FAQ", "support": "Поддержка", "lang": "Язык",
    "profile": "Профиль", "back": "Назад", "rocket": "Ракета",
}
TEXT_LABELS = {
    "welcome": "Приветствие", "what": "Что такое карта", "buy": "Покупка", "success": "После оплаты",
    "faq": "FAQ", "support": "Поддержка", "profile": "Профиль",
    "recipient": "Выбор получателя", "soldout": "Нет в наличии", "paused": "Бот остановлен",
    "reviews": "Отзывы (экран)", "rv_invite": "Отзыв: приглашение", "rv_q1": "Отзыв: вопрос 1",
    "rv_q2": "Отзыв: вопрос 2", "rv_q3": "Отзыв: вопрос 3", "rv_final": "Отзыв: итоговая оценка",
    "rv_comment": "Отзыв: комментарий", "rv_thanks": "Отзыв: благодарность",
    "ref": "Рефералы", "subscribe": "Обязательная подписка",
}
IMAGE_KEYS = ["welcome", "what", "buy", "faq", "support", "profile"]

DEFAULT_TEXTS = {
    "welcome": {
        "ru": '{e:blue} <b>Добро пожаловать в CardLink</b>\n'
              '<i>Карточка в профиле Telegram, которую видят все</i>\n\n'
              '<blockquote>{e:check} Оплата звёздами Telegram\n'
              '{e:check} Выдача аккаунтом @{delivery}\n'
              '{e:check} Себе или в подарок другу</blockquote>\n\n'
              '{e:star} Стоимость: <b>{price} ⭐</b>\n\n'
              'Выберите раздел ниже {e:rocket}',
        "en": '{e:blue} <b>Welcome to CardLink</b>\n'
              '<i>A profile card on Telegram that everyone can see</i>\n\n'
              '<blockquote>{e:check} Pay with Telegram Stars\n'
              '{e:check} Issued by @{delivery}\n'
              '{e:check} For yourself or as a gift</blockquote>\n\n'
              '{e:star} Price: <b>{price} ⭐</b>\n\n'
              'Choose a section below {e:rocket}',
    },
    "what": {
        "ru": '{e:info} <b>Что такое карта?</b>\n\n'
              'Это оформленная карточка в вашем профиле Telegram. Её видит каждый, '
              'кто открывает профиль, поэтому он сразу выделяется среди остальных.\n\n'
              '<blockquote>{e:check} Отображается публично\n'
              '{e:check} Привлекает внимание к профилю\n'
              '{e:check} Активация выдаётся вручную</blockquote>\n\n'
              'Готовы получить такую же? Нажмите "Купить карту".',
        "en": '{e:info} <b>What is a card?</b>\n\n'
              'It is a styled card on your Telegram profile. Everyone who opens '
              'your profile can see it, so yours stands out.\n\n'
              '<blockquote>{e:check} Publicly visible\n'
              '{e:check} Draws attention to your profile\n'
              '{e:check} Activated manually</blockquote>\n\n'
              'Ready to get one? Tap "Buy a card".',
    },
    "buy": {
        "ru": '{e:card} <b>Активация карты</b>\n\n'
              '<blockquote>{e:blue} <b>Уникальность:</b> профиль выделяется среди остальных\n'
              '{e:blue} <b>Виден всем,</b> кто заходит в профиль\n'
              '{e:blue} <b>Выдача</b> аккаунтом @{delivery}\n'
              '{e:blue} <b>Оплата</b> звёздами Telegram</blockquote>\n\n'
              'После покупки у вас будет такая карточка: '
              '<a href="https://t.me/CardLinkchannel/2">посмотреть пример</a>\n\n'
              '{e:star} Стоимость: <b>{price} ⭐</b>',
        "en": '{e:card} <b>Card activation</b>\n\n'
              '<blockquote>{e:blue} <b>Uniqueness:</b> your profile stands out\n'
              '{e:blue} <b>Visible to everyone</b> who opens your profile\n'
              '{e:blue} <b>Issued</b> by @{delivery}\n'
              '{e:blue} <b>Payment</b> with Telegram Stars</blockquote>\n\n'
              'After purchase you will get a card like this: '
              '<a href="https://t.me/CardLinkchannel/2">see example</a>\n\n'
              '{e:star} Price: <b>{price} ⭐</b>',
    },
    "success": {
        "ru": '{e:check} <b>Оплата получена</b>\n\n'
              '<blockquote>Заказ: <b>#{order}</b>\nПолучатель: <b>@{recipient}</b></blockquote>\n\n'
              'Карточку выдаст аккаунт @{delivery}. Мы напишем вам здесь, как только всё будет готово. Спасибо!',
        "en": '{e:check} <b>Payment received</b>\n\n'
              '<blockquote>Order: <b>#{order}</b>\nRecipient: <b>@{recipient}</b></blockquote>\n\n'
              'The card will be issued by @{delivery}. We will message you here when it is done. Thank you!',
    },
    "faq": {
        "ru": '{e:faq} <b>Вопросы и ответы</b>\n\n'
              '<b>Как оплатить?</b>\nВ разделе "Купить карту" выберите получателя и оплатите счёт в звёздах Telegram. Счёт действует 5 минут.\n\n'
              '<b>Кто выдаёт карту?</b>\nАккаунт @{delivery}, вручную после оплаты.\n\n'
              '<b>Как работают рефералы?</b>\nВ профиле есть ваша ссылка. За каждого друга, купившего карту, вы получаете GRAM.\n\n'
              '<b>Что-то пошло не так?</b>\nСоздайте обращение в разделе "Поддержка".\n\n'
              '<blockquote>/buy - купить карту\n/profile - профиль и рефералы\n/help - справка</blockquote>',
        "en": '{e:faq} <b>FAQ</b>\n\n'
              '<b>How do I pay?</b>\nIn "Buy a card" choose the recipient and pay the invoice in Telegram Stars. The invoice is valid for 5 minutes.\n\n'
              '<b>Who issues the card?</b>\n@{delivery}, manually after payment.\n\n'
              '<b>How do referrals work?</b>\nYour link is in the profile. For every friend who buys a card you receive GRAM.\n\n'
              '<b>Something went wrong?</b>\nCreate a ticket in "Support".\n\n'
              '<blockquote>/buy - buy a card\n/profile - profile and referrals\n/help - help</blockquote>',
    },
    "support": {
        "ru": '{e:support} <b>Поддержка</b>\n\n'
              'Создайте обращение, и мы ответим прямо в этом чате. Все переписки сохраняются в разделе "Мои обращения".\n\n'
              '<blockquote>Напрямую: @{support}</blockquote>',
        "en": '{e:support} <b>Support</b>\n\n'
              'Create a ticket and we will reply right here in the chat. All conversations are kept in "My tickets".\n\n'
              '<blockquote>Directly: @{support}</blockquote>',
    },
    "profile": {
        "ru": '{e:profile} <b>Профиль</b>\n\n<blockquote>ID: <code>{uid}</code></blockquote>\n\n<b>Ваши заказы</b>\n{orders}',
        "en": '{e:profile} <b>Profile</b>\n\n<blockquote>ID: <code>{uid}</code></blockquote>\n\n<b>Your orders</b>\n{orders}',
    },
    "ref": {
        "ru": '{e:star} <b>Реферальная программа</b>\n\n'
              'Приглашайте друзей и получайте <b>{reward} GRAM</b> за каждого, кто купил карту.\n\n'
              '<blockquote>Ваша ссылка:\n<code>{link}</code></blockquote>\n\n'
              '<b>Статистика</b>\n'
              '<blockquote>Приглашено: <b>{total}</b>\nКупили карту: <b>{bought}</b>\n'
              'Баланс: <b>{balance} GRAM</b>\nВсего заработано: <b>{earned} GRAM</b></blockquote>\n\n'
              'Минимальная сумма вывода: <b>{min} GRAM</b>',
        "en": '{e:star} <b>Referral program</b>\n\n'
              'Invite friends and get <b>{reward} GRAM</b> for each one who buys a card.\n\n'
              '<blockquote>Your link:\n<code>{link}</code></blockquote>\n\n'
              '<b>Statistics</b>\n'
              '<blockquote>Invited: <b>{total}</b>\nBought a card: <b>{bought}</b>\n'
              'Balance: <b>{balance} GRAM</b>\nTotal earned: <b>{earned} GRAM</b></blockquote>\n\n'
              'Minimum withdrawal: <b>{min} GRAM</b>',
    },
    "subscribe": {
        "ru": '{e:info} <b>Подпишитесь, чтобы продолжить</b>\n\n'
              'Для работы с ботом нужна подписка на каналы ниже. После подписки нажмите "Проверить подписку".',
        "en": '{e:info} <b>Subscribe to continue</b>\n\n'
              'To use the bot you need to subscribe to the channels below. Then tap "Check subscription".',
    },
    "recipient": {
        "ru": '{e:card} <b>Отправляем:</b>\n\nКому выдать карточку? Выберите вариант ниже.',
        "en": '{e:card} <b>Send to:</b>\n\nWho will receive the card? Choose below.',
    },
    "soldout": {
        "ru": 'GRAM кончились, возвращайтесь позже',
        "en": 'GRAM is sold out, please come back later',
    },
    "paused": {
        "ru": 'Бот временно остановлен. Возвращайтесь позже.',
        "en": 'The bot is temporarily stopped. Please come back later.',
    },
    "reviews": {
        "ru": '{e:star} <b>Отзывы</b>\n\n<blockquote>Средняя оценка: <b>{avg}</b> из 5\nВсего отзывов: <b>{count}</b></blockquote>\n\n{list}',
        "en": '{e:star} <b>Reviews</b>\n\n<blockquote>Average rating: <b>{avg}</b> out of 5\nTotal reviews: <b>{count}</b></blockquote>\n\n{list}',
    },
    "rv_invite": {
        "ru": '{e:star} <b>Как всё прошло?</b>\n\nЗаказ #{order} выдан. Оставьте отзыв, это займёт меньше минуты.',
        "en": '{e:star} <b>How did it go?</b>\n\nOrder #{order} has been issued. Please leave a review, it takes less than a minute.',
    },
    "rv_q1": {
        "ru": 'Как быстро вам выдали карточку?\n\n<i>1 - очень долго, 5 - мгновенно</i>',
        "en": 'How fast was your card issued?\n\n<i>1 - very slow, 5 - instant</i>',
    },
    "rv_q2": {
        "ru": 'Как вы оцениваете общение и сервис?',
        "en": 'How would you rate communication and service?',
    },
    "rv_q3": {
        "ru": 'Карточка соответствует вашим ожиданиям?',
        "en": 'Does the card match your expectations?',
    },
    "rv_final": {
        "ru": 'Ваша итоговая оценка нашего сервиса:',
        "en": 'Your overall rating of our service:',
    },
    "rv_comment": {
        "ru": 'Хотите добавить комментарий? Напишите его сообщением или нажмите "Пропустить".',
        "en": 'Want to add a comment? Send it as a message or tap "Skip".',
    },
    "rv_thanks": {
        "ru": '{e:check} <b>Спасибо за отзыв!</b>\n\nВаша итоговая оценка: <b>{rating} из 5</b>. Это помогает нам становиться лучше.',
        "en": '{e:check} <b>Thank you for your review!</b>\n\nYour overall rating: <b>{rating} out of 5</b>. It helps us improve.',
    },
}

UI = {
    "back": {"ru": "Назад", "en": "Back"},
    "buy": {"ru": "Купить", "en": "Buy"},
    "pay": {"ru": "Оплатить {price} ⭐", "en": "Pay {price} ⭐"},
    "support_btn": {"ru": "Написать в поддержку", "en": "Contact support"},
    "open_bot": {"ru": "Открыть бота", "en": "Open the bot"},
    "no_orders": {"ru": "пока нет", "en": "none yet"},
    "st_paid": {"ru": "ожидает выдачи", "en": "awaiting delivery"},
    "st_delivered": {"ru": "выдано", "en": "delivered"},
    "st_refunded": {"ru": "возврат", "en": "refunded"},
    "inv_title": {"ru": "Активация карты", "en": "Card activation"},
    "inv_desc": {
        "ru": "Карточка в профиле Telegram. Получатель: @{recipient}. Счёт действует 5 минут",
        "en": "Telegram profile card. Recipient: @{recipient}. The invoice is valid for 5 minutes",
    },
    "me": {"ru": "Себе", "en": "Myself"},
    "friend": {"ru": "Другу", "en": "A friend"},
    "ask_friend": {
        "ru": "Отправьте юзернейм друга, например @username",
        "en": "Send your friend's username, for example @username",
    },
    "bad_username": {
        "ru": "Некорректный юзернейм. Нужно от 5 до 32 символов: латиница, цифры и нижнее подчёркивание, первая буква обязательно. Попробуйте ещё раз.",
        "en": "Invalid username. It needs 5 to 32 characters: Latin letters, digits and underscores, starting with a letter. Try again.",
    },
    "no_username": {
        "ru": 'У вас не задан юзернейм. Выберите "Другу" или установите юзернейм в настройках Telegram.',
        "en": 'You have no username. Choose "A friend" or set a username in Telegram settings.',
    },
    "inv_expired": {
        "ru": "Время оплаты истекло, счёт аннулирован. Оформите покупку заново.",
        "en": "The payment time has expired and the invoice was cancelled. Please start again.",
    },
    "inv_expired_short": {
        "ru": "Время оплаты истекло, создайте счёт заново",
        "en": "Payment time expired, please create a new invoice",
    },
    "delivered_msg": {
        "ru": "✅ <b>Заказ #{order} выполнен</b>\nКарточка выдана. Спасибо, что выбрали нас.",
        "en": "✅ <b>Order #{order} completed</b>\nYour card has been issued. Thank you.",
    },
    "refund_msg": {
        "ru": "По заказу #{order} оформлен возврат звёзд.",
        "en": "Stars for order #{order} have been refunded.",
    },
    "reviews": {"ru": "Отзывы", "en": "Reviews"},
    "leave_review": {"ru": "Оставить отзыв", "en": "Leave a review"},
    "skip": {"ru": "Пропустить", "en": "Skip"},
    "rv_step": {"ru": "Вопрос {n} из {total}", "en": "Question {n} of {total}"},
    "rv_none": {"ru": "Отзывов пока нет.", "en": "No reviews yet."},
    "rv_done_already": {"ru": "Отзыв по этому заказу уже отправлен", "en": "You have already reviewed this order"},
    "rv_no_access": {"ru": "Отзыв недоступен", "en": "Review is not available"},
    "rv_need_text": {"ru": "Отправьте комментарий текстом или нажмите Пропустить.", "en": "Send your comment as text or tap Skip."},
    "rv_too_long": {"ru": "Комментарий не должен быть длиннее 500 символов.", "en": "The comment must not exceed 500 characters."},
    "cancel": {"ru": "Отмена", "en": "Cancel"},
    "referrals": {"ru": "Рефералы", "en": "Referrals"},
    "withdraw": {"ru": "Вывести", "en": "Withdraw"},
    "ref_new": {
        "ru": "👤 <b>Новый реферал</b>\n{name} перешёл по вашей ссылке.\nНаграда {reward} GRAM придёт после покупки карты.",
        "en": "👤 <b>New referral</b>\n{name} joined with your link.\nYou will get {reward} GRAM after they buy a card.",
    },
    "ref_reward_msg": {
        "ru": "💰 <b>Реферальное начисление</b>\nВаш реферал {name} купил карту: <b>+{amount} GRAM</b>\nБаланс: {balance} GRAM",
        "en": "💰 <b>Referral reward</b>\nYour referral {name} bought a card: <b>+{amount} GRAM</b>\nBalance: {balance} GRAM",
    },
    "wd_ask": {
        "ru": "Сумма вывода: <b>{amount} GRAM</b>.\nУкажите реквизиты для выплаты (кошелёк или юзернейм) одним сообщением.",
        "en": "Withdrawal amount: <b>{amount} GRAM</b>.\nSend your payout details (wallet or username) in one message.",
    },
    "wd_need": {"ru": "Отправьте реквизиты текстом, до 300 символов.", "en": "Send the details as text, up to 300 characters."},
    "wd_low": {"ru": "Минимум для вывода: {min} GRAM", "en": "Minimum withdrawal: {min} GRAM"},
    "wd_created": {
        "ru": "Заявка #{id} на {amount} GRAM создана. Мы сообщим о выплате.",
        "en": "Request #{id} for {amount} GRAM created. We will notify you about the payout.",
    },
    "wd_paid": {
        "ru": "✅ Выплата по заявке #{id} ({amount} GRAM) выполнена.",
        "en": "✅ Payout for request #{id} ({amount} GRAM) is done.",
    },
    "wd_rejected": {
        "ru": "Заявка #{id} отклонена, {amount} GRAM возвращены на баланс.",
        "en": "Request #{id} was rejected, {amount} GRAM returned to your balance.",
    },
    "sub_check": {"ru": "Проверить подписку", "en": "Check subscription"},
    "sub_fail": {"ru": "Вы ещё не подписались на все каналы", "en": "You have not subscribed to all channels yet"},
    "tk_new": {"ru": "Новое обращение", "en": "New ticket"},
    "tk_my": {"ru": "Мои обращения", "en": "My tickets"},
    "tk_ask": {
        "ru": "Опишите вопрос одним сообщением. Если вопрос по заказу, укажите его номер. Принимается только текст.",
        "en": "Describe your question in one message. If it is about an order, include its number. Text only.",
    },
    "tk_created": {"ru": "Обращение #{id} создано. Ответ придёт сюда.", "en": "Ticket #{id} created. The reply will come here."},
    "tk_limit": {
        "ru": "У вас уже 3 открытых обращения. Дополните или закройте старые.",
        "en": "You already have 3 open tickets. Add to or close the old ones.",
    },
    "tk_empty": {"ru": "У вас пока нет обращений.", "en": "You have no tickets yet."},
    "tk_list": {"ru": "<b>Мои обращения</b>", "en": "<b>My tickets</b>"},
    "tk_title": {"ru": "<b>Обращение #{id}</b> ({status})", "en": "<b>Ticket #{id}</b> ({status})"},
    "tk_reply_btn": {"ru": "Дополнить", "en": "Add message"},
    "tk_close_btn": {"ru": "Закрыть", "en": "Close"},
    "tk_ask_more": {"ru": "Напишите дополнение к обращению #{id}.", "en": "Write your message for ticket #{id}."},
    "tk_added": {"ru": "Сообщение добавлено в обращение #{id}.", "en": "Message added to ticket #{id}."},
    "tk_closed": {"ru": "Обращение #{id} закрыто.", "en": "Ticket #{id} is closed."},
    "tk_support_reply": {
        "ru": "💬 <b>Ответ поддержки</b> по обращению #{id}\n\n{text}",
        "en": "💬 <b>Support reply</b> to ticket #{id}\n\n{text}",
    },
    "tk_status_open": {"ru": "ожидает ответа", "en": "waiting for reply"},
    "tk_status_answered": {"ru": "есть ответ", "en": "answered"},
    "tk_status_closed": {"ru": "закрыто", "en": "closed"},
    "tk_you": {"ru": "Вы", "en": "You"},
    "tk_staff": {"ru": "Поддержка", "en": "Support"},
    "tk_need_text": {"ru": "Отправьте сообщение текстом.", "en": "Send your message as text."},
    "tk_too_long": {"ru": "Сообщение не должно быть длиннее 1500 символов.", "en": "The message must not exceed 1500 characters."},
    "group": {
        "buy": {"ru": "Чтобы оформить активацию карты, откройте бота.", "en": "To buy a card activation, open the bot."},
        "help": {"ru": "Справка и команды доступны в боте.", "en": "Help and commands are available in the bot."},
        "profile": {"ru": "Профиль и заказы доступны в личном чате с ботом.", "en": "Your profile and orders are available in the private chat with the bot."},
    },
}

LANG_PROMPT = "🌐 <b>Выберите язык / Choose your language</b>"

DEFAULT_BUTTONS = [
    {"action": "buy", "ru": "Купить карту", "en": "Buy a card", "style": "primary", "emoji": "buy", "half": False, "hidden": False},
    {"action": "what", "ru": "Что такое карта?", "en": "What is a card?", "style": "default", "emoji": "info", "half": False, "hidden": False},
    {"action": "profile", "ru": "Профиль", "en": "Profile", "style": "default", "emoji": "profile", "half": False, "hidden": False},
    {"action": "faq", "ru": "FAQ", "en": "FAQ", "style": "default", "emoji": "faq", "half": True, "hidden": False},
    {"action": "support", "ru": "Поддержка", "en": "Support", "style": "default", "emoji": "support", "half": False, "hidden": False},
    {"action": "lang", "ru": "Язык", "en": "Language", "style": "default", "emoji": "lang", "half": True, "hidden": False},
]

_emoji_ids: dict[str, str] = {}


async def load_emoji():
    global _emoji_ids
    raw = await get_setting("emoji_ids")
    _emoji_ids = json.loads(raw) if raw else {}


async def set_emoji(name, eid):
    if eid:
        _emoji_ids[name] = eid
    else:
        _emoji_ids.pop(name, None)
    await set_setting("emoji_ids", json.dumps(_emoji_ids))


def render(text: str) -> str:
    def sub(m):
        name = m.group(1)
        fb = FALLBACK.get(name, "")
        eid = _emoji_ids.get(name)
        return f'<tg-emoji emoji-id="{eid}">{fb}</tg-emoji>' if eid else fb
    return re.sub(r"\{e:(\w+)\}", sub, text)


async def get_buttons():
    raw = await get_setting("buttons")
    return json.loads(raw) if raw else [dict(b) for b in DEFAULT_BUTTONS]


async def migrate():
    if await get_setting("layout_v") != "3":
        await set_setting("buttons", json.dumps(DEFAULT_BUTTONS, ensure_ascii=False))
        await set_setting("layout_v", "3")


async def save_buttons(buttons):
    await set_setting("buttons", json.dumps(buttons, ensure_ascii=False))


async def get_raw(key, lang):
    custom = await get_setting(f"text:{key}:{lang}")
    return custom if custom is not None else DEFAULT_TEXTS[key][lang]


async def get_text(key, lang, **vars):
    t = await get_raw(key, lang)
    vars.setdefault("price", await get_price())
    vars.setdefault("delivery", DELIVERY_USERNAME)
    vars.setdefault("support", await get_setting("support", ADMIN_USERNAME))
    for k, v in vars.items():
        t = t.replace("{" + k + "}", str(v))
    return render(t)


def tr(key, lang, **vars):
    t = UI[key][lang]
    for k, v in vars.items():
        t = t.replace("{" + k + "}", str(v))
    return t


# ======================================================================
# Клавиатуры и отправка экранов
# ======================================================================
def btn(text, cb=None, url=None, style="default", emoji=None):
    kw = {"text": text}
    if cb:
        kw["callback_data"] = cb
    if url:
        kw["url"] = url
    eid = _emoji_ids.get(emoji) if emoji else None
    if eid:
        kw["icon_custom_emoji_id"] = eid
    elif emoji:
        kw["text"] = f"{FALLBACK[emoji]} {text}"
    if style and style != "default":
        kw["style"] = style
    return InlineKeyboardButton(**kw)


def kb(rows):
    return InlineKeyboardMarkup(inline_keyboard=rows)


def lang_kb():
    return kb([[btn("🇷🇺 Русский", "lang:ru"), btn("🇬🇧 English", "lang:en")]])


def back_btn(lang):
    return btn(tr("back", lang), "m:home", style="default", emoji="back")


async def menu_kb(lang):
    rows = []
    for b in await get_buttons():
        if b.get("hidden"):
            continue
        button = btn(b[lang], f"m:{b['action']}", style=b.get("style"), emoji=b.get("emoji"))
        if b.get("half") and rows and len(rows[-1]) < 2:
            rows[-1].append(button)
        else:
            rows.append([button])
    return kb(rows)


async def show(bot: Bot, chat_id, key, lang, markup, old=None, text=None, effect=None):
    if old:
        try:
            await old.delete()
        except TelegramBadRequest:
            pass
    if text is None:
        text = await get_text(key, lang)
    img = await get_setting(f"img:{key}")
    use_img = bool(img) and len(text) <= 1024
    preview = LinkPreviewOptions(is_disabled=(key != "buy"), prefer_large_media=True)
    for eff in ([effect, None] if effect else [None]):
        extra = {"message_effect_id": eff} if eff else {}
        try:
            if use_img:
                return await bot.send_photo(chat_id, img, caption=text, reply_markup=markup, **extra)
            return await bot.send_message(chat_id, text, reply_markup=markup,
                                          link_preview_options=preview, **extra)
        except TelegramBadRequest:
            continue
    return await bot.send_message(chat_id, text, reply_markup=markup, link_preview_options=preview)


def mask_name(name):
    if not name:
        return "***"
    return html.escape(name[:2]) + "***"


def review_line(r):
    comment = f"\n{html.escape(r['comment'][:200])}" if r["comment"] else ""
    return f"<b>{mask_name(r['username'])}</b> {'⭐' * (r['rating'] or 0)}{comment}"


def order_line(o, lang):
    rcpt = f"@{o['recipient']} | " if o["recipient"] else ""
    return (f"#{o['id']} | {rcpt}{o['stars']} ⭐ | {tr('st_' + o['status'], lang)} | "
            f"{datetime.fromtimestamp(o['created'], MSK):%d.%m.%Y}")


async def missing_channels(bot: Bot, uid):
    if uid in _admins:
        return []
    out = []
    for ch in await fetch("SELECT * FROM channels"):
        try:
            mem = await bot.get_chat_member(ch["chat_id"], uid)
            ok = mem.status in ("creator", "administrator", "member") or (
                mem.status == "restricted" and getattr(mem, "is_member", False))
        except Exception:
            ok = True  # бот не видит канал, проверку пропускаем
        if not ok:
            out.append(ch)
    return out


async def screen(bot: Bot, uid, action, lang, old=None, effect=None):
    if action != "lang":
        missing = await missing_channels(bot, uid)
        if missing:
            rows = [[btn(c["title"], url=c["url"])] for c in missing if c["url"]]
            rows.append([btn(tr("sub_check", lang), "sub:check", emoji="check")])
            await show(bot, uid, "subscribe", lang, kb(rows), old)
            return
    back = back_btn(lang)
    price = await get_price()
    text = None
    to_profile = btn(tr("back", lang), "m:profile", style="default", emoji="back")
    if action in ("buy", "who") and not await sale_open():
        key, markup = "soldout", kb([[back]])
    elif action == "home":
        key, markup = "welcome", await menu_kb(lang)
    elif action in ("what", "faq"):
        key = action
        markup = kb([[btn(tr("buy", lang), "m:buy", emoji="buy")], [back]])
    elif action == "buy":
        key = "buy"
        markup = kb([[btn(tr("pay", lang, price=price), "m:who", emoji="card")], [back]])
    elif action == "who":
        key = "recipient"
        markup = kb([
            [btn(tr("me", lang), "to:me", emoji="profile"), btn(tr("friend", lang), "to:friend", emoji="star")],
            [btn(tr("back", lang), "m:buy", style="default", emoji="back")],
        ])
    elif action == "support":
        key = "support"
        markup = kb([[btn(tr("tk_new", lang), "tk:new", emoji="support")],
                     [btn(tr("tk_my", lang), "tk:list", emoji="faq")], [back]])
    elif action == "profile":
        key = "profile"
        orders = await user_orders(uid)
        body = "\n".join(order_line(o, lang) for o in orders) if orders else tr("no_orders", lang)
        text = await get_text("profile", lang, uid=uid, orders=body)
        extra = [[btn(tr("referrals", lang), "m:referrals", emoji="star"),
                  btn(tr("reviews", lang), "m:reviews", emoji="faq")]]
        pend = await pending_review_order(uid)
        if pend:
            extra.append([btn(tr("leave_review", lang), f"rv:s:{pend['id']}", emoji="star")])
        markup = kb(extra + [[back]])
    elif action == "referrals":
        key = "ref"
        me = await bot.me()
        total, bought = await ref_stats(uid)
        bal, earned = await wallet(uid)
        mn = await ref_min()
        text = await get_text("ref", lang, link=f"https://t.me/{me.username}?start=ref_{uid}",
                              total=total, bought=bought, balance=gram(bal), earned=gram(earned),
                              reward=gram(await ref_reward()), min=gram(mn))
        rows = [[btn(tr("withdraw", lang), "ref:w", emoji="card")]] if bal >= mn else []
        markup = kb(rows + [[to_profile]])
    elif action == "reviews":
        key = "reviews"
        avg, cnt = await review_stats()
        recent = await recent_reviews(5)
        listing = "\n\n".join(review_line(r) for r in recent) if recent else tr("rv_none", lang)
        text = await get_text("reviews", lang, avg=avg, count=cnt, list=listing)
        buttons = []
        pend = await pending_review_order(uid)
        if pend:
            buttons.append([btn(tr("leave_review", lang), f"rv:s:{pend['id']}", emoji="star")])
        markup = kb(buttons + [[to_profile]])
    elif action == "lang":
        await show(bot, uid, "lang", "ru", lang_kb(), old, text=LANG_PROMPT)
        return
    else:
        return
    await show(bot, uid, key, lang, markup, old, text, effect)


# ======================================================================
# Пользовательская часть
# ======================================================================
user_router = Router()
PRIVATE = F.chat.type == ChatType.PRIVATE
GROUP = F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP})

DEEP = {"buy": "buy", "profile": "profile", "help": "faq"}
CMD_TO_ACTION = {"buy": "buy", "activation": "buy", "profile": "profile", "help": "faq"}
USERNAME_RE = re.compile(r"[A-Za-z][A-Za-z0-9_]{4,31}")

_tasks: set = set()


class U(StatesGroup):
    friend = State()
    comment = State()
    payout = State()
    ticket = State()
    treply = State()


def spawn(coro):
    t = asyncio.create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)


def plain(text: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", text))


async def safe_delete(msg):
    try:
        await msg.delete()
    except TelegramBadRequest:
        pass


async def open_screen(m: Message, bot: Bot, action, state: FSMContext, effect=None):
    await state.clear()
    u = m.from_user
    await upsert_user(u)
    if u.username and u.username.lower() == DELIVERY_USERNAME:
        await set_setting("delivery_id", str(u.id))
    lang = await get_lang(u.id)
    if not lang:
        await show(bot, u.id, "lang", "ru", lang_kb(), text=LANG_PROMPT, effect=effect)
        return
    await screen(bot, u.id, action, lang, effect=effect)


@user_router.message(CommandStart(), PRIVATE)
async def cmd_start(m: Message, bot: Bot, command: CommandObject, state: FSMContext):
    arg = (command.args or "").strip()
    u = m.from_user
    is_new = await fetch("SELECT 1 FROM users WHERE id=?", (u.id,), one=True) is None
    await open_screen(m, bot, DEEP.get(arg, "home"), state, effect=await get_effect())
    if is_new and arg.startswith("ref_") and arg[4:].isdigit():
        await register_referral(bot, u, int(arg[4:]))


@user_router.message(Command("buy", "activation", "help", "profile"), PRIVATE)
async def cmd_private(m: Message, bot: Bot, command: CommandObject, state: FSMContext):
    await open_screen(m, bot, CMD_TO_ACTION[command.command], state)


@user_router.message(Command("buy", "activation", "help", "profile"), GROUP)
async def cmd_group(m: Message, bot: Bot, command: CommandObject):
    me = await bot.me()
    lang = (await get_lang(m.from_user.id)) or "ru"
    cmd = command.command
    group_key = "buy" if cmd in ("buy", "activation") else cmd
    url = f"https://t.me/{me.username}?start={DEEP[group_key]}"
    await m.reply(UI["group"][group_key][lang], reply_markup=kb([[btn(tr("open_bot", lang), url=url)]]))


@user_router.callback_query(F.data.startswith("lang:"))
async def cb_lang(cb: CallbackQuery, bot: Bot, state: FSMContext):
    lang = cb.data.split(":")[1]
    await state.clear()
    await upsert_user(cb.from_user)
    await set_lang(cb.from_user.id, lang)
    await cb.answer()
    await screen(bot, cb.from_user.id, "home", lang, cb.message)


@user_router.callback_query(F.data.startswith("m:"))
async def cb_menu(cb: CallbackQuery, bot: Bot, state: FSMContext):
    uid = cb.from_user.id
    lang = await get_lang(uid) or "ru"
    await state.clear()
    await cb.answer()
    await screen(bot, uid, cb.data[2:], lang, cb.message)


# ---------- выбор получателя и счёт ----------
@user_router.callback_query(F.data.in_({"to:me", "to:friend"}))
async def cb_recipient(cb: CallbackQuery, bot: Bot, state: FSMContext):
    uid = cb.from_user.id
    lang = await get_lang(uid) or "ru"
    if not await sale_open():
        return await cb.answer(plain(await get_text("soldout", lang))[:200], show_alert=True)
    if cb.data == "to:me":
        if not cb.from_user.username:
            return await cb.answer(tr("no_username", lang), show_alert=True)
        await cb.answer()
        await state.clear()
        await safe_delete(cb.message)
        await create_invoice(bot, uid, lang, cb.from_user.username)
    else:
        await cb.answer()
        await state.set_state(U.friend)
        back = btn(tr("back", lang), "m:buy", style="default", emoji="back")
        await show(bot, uid, "ask_friend", lang, kb([[back]]), cb.message, text=tr("ask_friend", lang))


@user_router.message(U.friend, PRIVATE)
async def got_friend(m: Message, bot: Bot, state: FSMContext):
    lang = await get_lang(m.from_user.id) or "ru"
    name = re.sub(r"^(?:https?://)?(?:t\.me/)?@?", "", (m.text or "").strip())
    if not USERNAME_RE.fullmatch(name):
        return await m.answer(tr("bad_username", lang))
    await state.clear()
    if not await sale_open():
        return await m.answer(await get_text("soldout", lang))
    await create_invoice(bot, m.from_user.id, lang, name)


def inv_id_from(payload):
    m = re.fullmatch(r"inv:(\d+)", payload or "")
    return int(m.group(1)) if m else None


async def create_invoice(bot: Bot, uid, lang, recipient):
    for old in await fetch("SELECT * FROM invoices WHERE user_id=? AND status='open'", (uid,)):
        await close_invoice(bot, old, "expired")
    price = await get_price()
    inv_id = await execute("INSERT INTO invoices(user_id,recipient,created,status) VALUES(?,?,?,'open')",
                           (uid, recipient, int(time.time())))
    msg = await bot.send_invoice(
        chat_id=uid,
        title=tr("inv_title", lang),
        description=tr("inv_desc", lang, recipient=recipient),
        payload=f"inv:{inv_id}",
        currency="XTR",
        prices=[LabeledPrice(label=tr("inv_title", lang), amount=price)],
    )
    await execute("UPDATE invoices SET message_id=? WHERE id=?", (msg.message_id, inv_id))
    spawn(expire_invoice(bot, inv_id, INVOICE_TTL))


async def close_invoice(bot: Bot, inv, status):
    await execute("UPDATE invoices SET status=? WHERE id=?", (status, inv["id"]))
    if inv["message_id"]:
        try:
            await bot.delete_message(inv["user_id"], inv["message_id"])
        except Exception:
            pass


async def expire_invoice(bot: Bot, inv_id, delay):
    await asyncio.sleep(delay)
    inv = await fetch("SELECT * FROM invoices WHERE id=?", (inv_id,), one=True)
    if not inv or inv["status"] != "open":
        return
    await close_invoice(bot, inv, "expired")
    lang = await get_lang(inv["user_id"]) or "ru"
    try:
        await bot.send_message(inv["user_id"], tr("inv_expired", lang),
                               reply_markup=kb([[btn(tr("buy", lang), "m:buy", emoji="buy")]]))
    except Exception:
        pass


async def restore_invoices(bot: Bot):
    now = int(time.time())
    for inv in await fetch("SELECT * FROM invoices WHERE status='open'"):
        spawn(expire_invoice(bot, inv["id"], max(INVOICE_TTL - (now - inv["created"]), 0)))


@user_router.pre_checkout_query()
async def pre_checkout(q: PreCheckoutQuery):
    lang = await get_lang(q.from_user.id) or "ru"
    inv_id = inv_id_from(q.invoice_payload)
    inv = await fetch("SELECT * FROM invoices WHERE id=?", (inv_id,), one=True) if inv_id else None
    if (not inv or inv["user_id"] != q.from_user.id or inv["status"] not in ("open", "paying")
            or time.time() - inv["created"] > INVOICE_TTL):
        return await q.answer(ok=False, error_message=tr("inv_expired_short", lang))
    if not await sale_open():
        return await q.answer(ok=False, error_message=plain(await get_text("soldout", lang))[:200])
    await execute("UPDATE invoices SET status='paying' WHERE id=?", (inv_id,))
    await q.answer(ok=True)


@user_router.message(F.successful_payment)
async def on_paid(m: Message, bot: Bot):
    sp = m.successful_payment
    u = m.from_user
    await upsert_user(u)
    lang = await get_lang(u.id) or "ru"
    inv_id = inv_id_from(sp.invoice_payload)
    inv = await fetch("SELECT * FROM invoices WHERE id=?", (inv_id,), one=True) if inv_id else None
    recipient = (inv["recipient"] if inv else None) or u.username or str(u.id)
    if inv:
        await execute("UPDATE invoices SET status='paid' WHERE id=?", (inv_id,))
    oid = await add_order(u, sp.total_amount, sp.telegram_payment_charge_id, recipient)
    await bot.send_message(u.id, await get_text("success", lang, order=oid, recipient=recipient))
    await notify_staff(bot, oid, u, sp.total_amount, recipient)


async def notify_staff(bot: Bot, oid, user, stars, recipient):
    name = f"@{user.username}" if user.username else html.escape(user.first_name or "без имени")
    text = (f"🆕 <b>Новый заказ #{oid}</b>\n\n"
            f"Покупатель: {name}\nID: <code>{user.id}</code>\n"
            f'Профиль: <a href="tg://user?id={user.id}">открыть</a>\n'
            f"Выдать на юзернейм: <b>@{html.escape(recipient)}</b>\n"
            f"Сумма: <b>{stars} ⭐</b>\n\nПосле выдачи карты нажмите кнопку ниже.")
    markup = kb([[btn("✅ Выдано", f"del:{oid}")]])
    targets = set(_admins)
    did = await get_setting("delivery_id")
    if did:
        targets.add(int(did))
    for t in targets:
        try:
            await bot.send_message(t, text, reply_markup=markup)
        except Exception:
            pass
    if not did:
        for a in _admins:
            try:
                await bot.send_message(a, f"@{DELIVERY_USERNAME} ещё не запускал бота, поэтому не получил заказ #{oid}.")
            except Exception:
                pass


@user_router.callback_query(F.data.startswith("del:"))
async def cb_deliver(cb: CallbackQuery, bot: Bot):
    oid = int(cb.data.split(":")[1])
    did = await get_setting("delivery_id")
    if not (await is_admin(cb.from_user) or str(cb.from_user.id) == did):
        return await cb.answer("Нет доступа", show_alert=True)
    order = await get_order(oid)
    if not order or order["status"] != "paid":
        return await cb.answer("Заказ уже обработан", show_alert=True)
    await set_order_status(oid, "delivered")
    await cb.answer("Отмечено как выданное")
    await reward_referrer(bot, order["user_id"])
    try:
        await cb.message.edit_text(cb.message.html_text + "\n\n✅ <b>Выдано</b>", reply_markup=None)
    except Exception:
        pass
    lang = await get_lang(order["user_id"]) or "ru"
    try:
        await bot.send_message(order["user_id"], tr("delivered_msg", lang, order=oid))
        await bot.send_message(order["user_id"], await get_text("rv_invite", lang, order=oid),
                               reply_markup=kb([[btn(tr("leave_review", lang), f"rv:s:{oid}", emoji="star")]]))
    except Exception:
        pass


@user_router.message(Command("refund"), PRIVATE)
async def cmd_refund(m: Message, bot: Bot):
    if not await is_admin(m.from_user):
        return
    parts = (m.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        return await m.answer("Использование: /refund номер_заказа")
    order = await get_order(int(parts[1]))
    if not order or order["status"] == "refunded":
        return await m.answer("Заказ не найден или уже возвращён")
    try:
        await bot.refund_star_payment(order["user_id"], order["charge_id"])
    except Exception as e:
        return await m.answer(f"Ошибка возврата: {html.escape(str(e))}")
    await set_order_status(order["id"], "refunded")
    await m.answer(f"Заказ #{order['id']}: звёзды возвращены")
    lang = await get_lang(order["user_id"]) or "ru"
    try:
        await bot.send_message(order["user_id"], tr("refund_msg", lang, order=order["id"]))
    except Exception:
        pass


# ---------- отзывы ----------
RV_STEPS = ["q1", "q2", "q3", "rating"]
RV_TEXT_KEYS = {"q1": "rv_q1", "q2": "rv_q2", "q3": "rv_q3", "rating": "rv_final"}


async def edit_or_send(bot: Bot, uid, msg, text, markup):
    if msg:
        try:
            await msg.edit_text(text, reply_markup=markup)
            return
        except TelegramBadRequest:
            await safe_delete(msg)
    await bot.send_message(uid, text, reply_markup=markup)


async def rv_show_step(bot: Bot, uid, lang, oid, step, msg=None):
    n = RV_STEPS.index(step) + 1
    head = tr("rv_step", lang, n=n, total=len(RV_STEPS))
    text = f"<b>{head}</b>\n\n{await get_text(RV_TEXT_KEYS[step], lang)}"
    row = [btn(f"{v}⭐", f"rv:a:{oid}:{step}:{v}") for v in range(1, 6)]
    await edit_or_send(bot, uid, msg, text, kb([row]))


async def finish_review(bot: Bot, uid, lang, oid, comment, msg=None):
    rev = await get_review(oid)
    if not rev or rev["rating"] is None:
        return await rv_show_step(bot, uid, lang, oid, "q1", msg)
    await execute("UPDATE reviews SET comment=?, status='done', created=? WHERE id=?",
                  (comment, int(time.time()), rev["id"]))
    markup = kb([[btn(tr("reviews", lang), "m:reviews", emoji="star")], [back_btn(lang)]])
    await edit_or_send(bot, uid, msg, await get_text("rv_thanks", lang, rating=rev["rating"]), markup)
    who = f"@{rev['username']}" if rev["username"] else str(uid)
    text = (f"⭐ <b>Новый отзыв</b> по заказу #{oid}\n{html.escape(who)}\n\n"
            f"Скорость: {rev['q1']}, сервис: {rev['q2']}, ожидания: {rev['q3']}\n"
            f"Итоговая оценка: <b>{rev['rating']}/5</b>")
    if comment:
        text += f"\n\n{html.escape(comment)}"
    for a in _admins:
        try:
            await bot.send_message(a, text)
        except Exception:
            pass


@user_router.callback_query(F.data.startswith("rv:"))
async def cb_review(cb: CallbackQuery, bot: Bot, state: FSMContext):
    p = cb.data.split(":")
    uid = cb.from_user.id
    lang = await get_lang(uid) or "ru"
    try:
        oid = int(p[2])
    except (IndexError, ValueError):
        return await cb.answer()
    order = await get_order(oid)
    if not order or order["user_id"] != uid or order["status"] != "delivered":
        return await cb.answer(tr("rv_no_access", lang), show_alert=True)
    rev = await get_review(oid)
    if rev and rev["status"] == "done":
        return await cb.answer(tr("rv_done_already", lang), show_alert=True)
    await cb.answer()
    await review_start(oid, uid, cb.from_user.username)
    cmd = p[1]
    if cmd == "s":
        await rv_show_step(bot, uid, lang, oid, "q1", cb.message)
    elif cmd == "a" and len(p) == 5 and p[3] in RV_STEPS and p[4].isdigit() and 1 <= int(p[4]) <= 5:
        step = p[3]
        await review_set(oid, step, int(p[4]))
        i = RV_STEPS.index(step)
        if i + 1 < len(RV_STEPS):
            await rv_show_step(bot, uid, lang, oid, RV_STEPS[i + 1], cb.message)
        else:
            await state.set_state(U.comment)
            await state.update_data(order=oid)
            markup = kb([[btn(tr("skip", lang), f"rv:skip:{oid}", style="default")]])
            await edit_or_send(bot, uid, cb.message, await get_text("rv_comment", lang), markup)
    elif cmd == "skip":
        await state.clear()
        await finish_review(bot, uid, lang, oid, None, cb.message)


@user_router.message(U.comment, PRIVATE)
async def got_comment(m: Message, bot: Bot, state: FSMContext):
    lang = await get_lang(m.from_user.id) or "ru"
    text = (m.text or "").strip()
    if not text:
        return await m.answer(tr("rv_need_text", lang))
    if len(text) > 500:
        return await m.answer(tr("rv_too_long", lang))
    oid = (await state.get_data()).get("order")
    await state.clear()
    rev = await get_review(oid) if oid else None
    if rev and rev["status"] != "done" and rev["user_id"] == m.from_user.id:
        await finish_review(bot, m.from_user.id, lang, oid, text)


# ---------- рефералы ----------
def person(u):
    return f"@{u.username}" if u.username else html.escape(u.first_name or str(u.id))


async def register_referral(bot: Bot, user, referrer_id):
    if referrer_id == user.id:
        return
    if not await fetch("SELECT 1 FROM users WHERE id=?", (referrer_id,), one=True):
        return
    await execute("INSERT OR IGNORE INTO referrals(referred_id,referrer_id,created) VALUES(?,?,?)",
                  (user.id, referrer_id, int(time.time())))
    lang = await get_lang(referrer_id) or "ru"
    try:
        await bot.send_message(referrer_id, tr("ref_new", lang, name=person(user), reward=gram(await ref_reward())))
    except Exception:
        pass


async def reward_referrer(bot: Bot, buyer_id):
    r = await fetch("SELECT * FROM referrals WHERE referred_id=? AND rewarded=0", (buyer_id,), one=True)
    if not r:
        return
    await execute("UPDATE referrals SET rewarded=1 WHERE referred_id=?", (buyer_id,))
    amount = await ref_reward()
    ref_id = r["referrer_id"]
    await wallet_add(ref_id, amount)
    bal, _ = await wallet(ref_id)
    b = await fetch("SELECT username, first_name FROM users WHERE id=?", (buyer_id,), one=True)
    name = f"@{b['username']}" if b and b["username"] else html.escape((b["first_name"] if b else None) or str(buyer_id))
    lang = await get_lang(ref_id) or "ru"
    try:
        await bot.send_message(ref_id, tr("ref_reward_msg", lang, name=name, amount=gram(amount), balance=gram(bal)))
    except Exception:
        pass


@user_router.callback_query(F.data == "ref:w")
async def cb_withdraw(cb: CallbackQuery, bot: Bot, state: FSMContext):
    uid = cb.from_user.id
    lang = await get_lang(uid) or "ru"
    bal, _ = await wallet(uid)
    mn = await ref_min()
    if bal < mn:
        return await cb.answer(tr("wd_low", lang, min=gram(mn)), show_alert=True)
    await cb.answer()
    await state.set_state(U.payout)
    cancel = btn(tr("cancel", lang), "m:referrals", style="default")
    await show(bot, uid, "wd_ask", lang, kb([[cancel]]), cb.message, text=tr("wd_ask", lang, amount=gram(bal)))


@user_router.message(U.payout, PRIVATE)
async def got_payout(m: Message, bot: Bot, state: FSMContext):
    uid = m.from_user.id
    lang = await get_lang(uid) or "ru"
    details = (m.text or "").strip()
    if not details or len(details) > 300:
        return await m.answer(tr("wd_need", lang))
    await state.clear()
    bal, _ = await wallet(uid)
    mn = await ref_min()
    if bal < mn or not await wallet_take(uid, bal):
        return await m.answer(tr("wd_low", lang, min=gram(mn)))
    wid = await execute("INSERT INTO withdrawals(user_id,username,amount,details,status,created) VALUES(?,?,?,?,?,?)",
                        (uid, m.from_user.username, bal, details, "pending", int(time.time())))
    await m.answer(tr("wd_created", lang, id=wid, amount=gram(bal)), reply_markup=kb([[back_btn(lang)]]))
    text = (f"💸 <b>Заявка на вывод #{wid}</b>\n\n{html.escape(person(m.from_user))} (<code>{uid}</code>)\n"
            f"Сумма: <b>{gram(bal)} GRAM</b>\nРеквизиты: <code>{html.escape(details)}</code>")
    markup = kb([[btn("Выплачено", f"a:wp:{wid}"), btn("Отклонить", f"a:wr:{wid}")]])
    for a in _admins:
        try:
            await bot.send_message(a, text, reply_markup=markup)
        except Exception:
            pass


@user_router.callback_query(F.data == "sub:check")
async def cb_sub(cb: CallbackQuery, bot: Bot):
    uid = cb.from_user.id
    lang = await get_lang(uid) or "ru"
    if await missing_channels(bot, uid):
        return await cb.answer(tr("sub_fail", lang), show_alert=True)
    await cb.answer()
    await screen(bot, uid, "home", lang, cb.message)


# ---------- тикеты поддержки ----------
def who_str(t):
    return f"@{t['username']}" if t["username"] else str(t["user_id"])


async def ticket_thread(tid, lang, limit=6):
    rows = await fetch("SELECT * FROM ticket_msgs WHERE ticket_id=? ORDER BY id DESC LIMIT ?", (tid, limit))
    parts = [f"<b>{tr('tk_you' if r['sender'] == 'user' else 'tk_staff', lang)}:</b>\n{html.escape(r['text'][:500])}"
             for r in reversed(rows)]
    return "\n\n".join(parts)


async def add_ticket_msg(tid, sender, text, status):
    now = int(time.time())
    await execute("INSERT INTO ticket_msgs(ticket_id,sender,text,created) VALUES(?,?,?,?)", (tid, sender, text, now))
    await execute("UPDATE tickets SET status=?, updated=? WHERE id=?", (status, now, tid))


async def notify_ticket(bot: Bot, tid, text, new):
    t = await fetch("SELECT * FROM tickets WHERE id=?", (tid,), one=True)
    head = "🎫 <b>Новый тикет" if new else "💬 <b>Новое сообщение в тикете"
    body = f"{head} #{tid}</b>\n{html.escape(who_str(t))} (<code>{t['user_id']}</code>)\n\n{html.escape(text)}"
    markup = kb([[btn("Ответить", f"a:tr:{tid}"), btn("Закрыть", f"a:tc:{tid}")]])
    for a in _admins:
        try:
            await bot.send_message(a, body, reply_markup=markup)
        except Exception:
            pass


async def close_ticket(bot: Bot, tid, notify_user=True):
    t = await fetch("SELECT * FROM tickets WHERE id=?", (tid,), one=True)
    if not t or t["status"] == "closed":
        return False
    await execute("UPDATE tickets SET status='closed', updated=? WHERE id=?", (int(time.time()), tid))
    if notify_user:
        lang = await get_lang(t["user_id"]) or "ru"
        try:
            await bot.send_message(t["user_id"], tr("tk_closed", lang, id=tid))
        except Exception:
            pass
    return True


@user_router.callback_query(F.data.startswith("tk:"))
async def cb_ticket(cb: CallbackQuery, bot: Bot, state: FSMContext):
    p = cb.data.split(":")
    cmd = p[1]
    uid = cb.from_user.id
    lang = await get_lang(uid) or "ru"
    to_support = btn(tr("back", lang), "m:support", style="default", emoji="back")
    if cmd == "new":
        n = (await fetch("SELECT COUNT(*) c FROM tickets WHERE user_id=? AND status!='closed'", (uid,), one=True))["c"]
        if n >= 3:
            return await cb.answer(tr("tk_limit", lang), show_alert=True)
        await cb.answer()
        await state.set_state(U.ticket)
        cancel = btn(tr("cancel", lang), "m:support", style="default")
        return await edit_or_send(bot, uid, cb.message, tr("tk_ask", lang), kb([[cancel]]))
    if cmd == "list":
        await cb.answer()
        ts = await fetch("SELECT * FROM tickets WHERE user_id=? ORDER BY id DESC LIMIT 10", (uid,))
        if not ts:
            return await edit_or_send(bot, uid, cb.message, tr("tk_empty", lang), kb([[to_support]]))
        rows = [[btn(f"#{t['id']} | {tr('tk_status_' + t['status'], lang)}", f"tk:v:{t['id']}")] for t in ts]
        return await edit_or_send(bot, uid, cb.message, tr("tk_list", lang), kb(rows + [[to_support]]))
    try:
        tid = int(p[2])
    except (IndexError, ValueError):
        return await cb.answer()
    t = await fetch("SELECT * FROM tickets WHERE id=?", (tid,), one=True)
    if not t or t["user_id"] != uid:
        return await cb.answer()
    await cb.answer()
    back_list = btn(tr("back", lang), "tk:list", style="default", emoji="back")
    if cmd == "v":
        head = tr("tk_title", lang, id=tid, status=tr("tk_status_" + t["status"], lang))
        text = f"{head}\n\n{await ticket_thread(tid, lang)}"
        rows = []
        if t["status"] != "closed":
            rows.append([btn(tr("tk_reply_btn", lang), f"tk:r:{tid}"), btn(tr("tk_close_btn", lang), f"tk:c:{tid}")])
        return await edit_or_send(bot, uid, cb.message, text, kb(rows + [[back_list]]))
    if t["status"] == "closed":
        return
    if cmd == "r":
        await state.set_state(U.treply)
        await state.update_data(tid=tid)
        cancel = btn(tr("cancel", lang), f"tk:v:{tid}", style="default")
        return await edit_or_send(bot, uid, cb.message, tr("tk_ask_more", lang, id=tid), kb([[cancel]]))
    if cmd == "c":
        await close_ticket(bot, tid, notify_user=False)
        return await edit_or_send(bot, uid, cb.message, tr("tk_closed", lang, id=tid), kb([[back_list]]))


def ticket_text_ok(m: Message):
    text = (m.text or m.caption or "").strip()
    return text if text and not text.startswith("/") else None


@user_router.message(U.ticket, PRIVATE)
async def got_ticket(m: Message, bot: Bot, state: FSMContext):
    lang = await get_lang(m.from_user.id) or "ru"
    text = ticket_text_ok(m)
    if not text:
        return await m.answer(tr("tk_need_text", lang))
    if len(text) > 1500:
        return await m.answer(tr("tk_too_long", lang))
    await state.clear()
    now = int(time.time())
    tid = await execute("INSERT INTO tickets(user_id,username,status,created,updated) VALUES(?,?,?,?,?)",
                        (m.from_user.id, m.from_user.username, "open", now, now))
    await add_ticket_msg(tid, "user", text, "open")
    await m.answer(tr("tk_created", lang, id=tid),
                   reply_markup=kb([[btn(tr("tk_my", lang), "tk:list", emoji="faq")], [back_btn(lang)]]))
    await notify_ticket(bot, tid, text, new=True)


@user_router.message(U.treply, PRIVATE)
async def got_treply(m: Message, bot: Bot, state: FSMContext):
    lang = await get_lang(m.from_user.id) or "ru"
    text = ticket_text_ok(m)
    if not text:
        return await m.answer(tr("tk_need_text", lang))
    if len(text) > 1500:
        return await m.answer(tr("tk_too_long", lang))
    tid = (await state.get_data()).get("tid")
    await state.clear()
    t = await fetch("SELECT * FROM tickets WHERE id=?", (tid,), one=True) if tid else None
    if not t or t["user_id"] != m.from_user.id or t["status"] == "closed":
        return
    await add_ticket_msg(tid, "user", text, "open")
    await m.answer(tr("tk_added", lang, id=tid),
                   reply_markup=kb([[btn(tr("tk_my", lang), "tk:list", emoji="faq")], [back_btn(lang)]]))
    await notify_ticket(bot, tid, text, new=False)


# ======================================================================
# Админ-панель
# ======================================================================
class IsAdmin(Filter):
    async def __call__(self, event) -> bool:
        return bool(event.from_user) and await is_admin(event.from_user)


admin_router = Router()
admin_router.message.filter(IsAdmin(), PRIVATE)
admin_router.callback_query.filter(IsAdmin())


class A(StatesGroup):
    text = State()
    image = State()
    emoji = State()
    value = State()
    btn_text = State()
    bcast = State()
    bcbtn = State()
    chan = State()
    reply = State()


def B(text, data, style=None):
    return btn(text, data)


CANCEL = [B("Отмена", "a:cancel")]
HOME = [B("◀️ В админку", "a:home")]
async def main_view():
    sale, paused = await sale_open(), await is_paused()
    tk = (await fetch("SELECT COUNT(*) c FROM tickets WHERE status='open'", one=True))["c"]
    wd = (await fetch("SELECT COUNT(*) c FROM withdrawals WHERE status='pending'", one=True))["c"]
    text = ("<b>Админ-панель</b>\n\n"
            f"Продажа: <b>{'открыта' if sale else 'закрыта'}</b>\n"
            f"Бот: <b>{'на паузе' if paused else 'работает'}</b>\n"
            f"Тикетов без ответа: <b>{tk}</b>\n"
            f"Заявок на вывод: <b>{wd}</b>")
    rows = [
        [B("📝 Тексты", "a:texts"), B("🔘 Кнопки", "a:btn")],
        [B("🖼 Картинки", "a:img"), B("😀 Эмодзи", "a:emo")],
        [B("🛒 Продажа: вкл" if sale else "🛒 Продажа: выкл", "a:sale"),
         B("▶️ Снять паузу" if paused else "⏸ Пауза бота", "a:pause")],
        [B(f"🎫 Тикеты ({tk})", "a:tk"), B(f"💸 Выплаты ({wd})", "a:wl")],
        [B("📢 Подписки", "a:sb"), B("📣 Рассылка", "a:bc")],
        [B("📊 Статистика", "a:st"), B("🧾 Покупки", "a:or")],
        [B("👥 Покупатели", "a:by"), B("⭐ Отзывы", "a:rv")],
        [B("⚙️ Настройки", "a:set")],
        [B("Закрыть", "a:close")],
    ]
    return text, rows


async def show_main(cb: CallbackQuery):
    text, rows = await main_view()
    await edit(cb, text, rows)


async def edit(cb: CallbackQuery, text, rows):
    try:
        await cb.message.edit_text(text, reply_markup=kb(rows),
                                   link_preview_options=LinkPreviewOptions(is_disabled=True))
    except TelegramBadRequest:
        pass


def fmt_dt(ts):
    return datetime.fromtimestamp(ts, MSK).strftime("%d.%m %H:%M")


@admin_router.message(Command("admin"))
async def cmd_admin(m: Message, state: FSMContext):
    await state.clear()
    text, rows = await main_view()
    await m.answer(text, reply_markup=kb(rows))


@admin_router.message(Command("cancel"))
async def cmd_cancel(m: Message, state: FSMContext):
    await state.clear()
    await m.answer("Отменено.", reply_markup=kb([HOME]))


@admin_router.callback_query(F.data.startswith("a:"))
async def admin_dispatch(cb: CallbackQuery, state: FSMContext, bot: Bot, dispatcher: Dispatcher):
    p = cb.data.split(":")
    cmd = p[1]
    await cb.answer()

    if cmd in ("home", "cancel"):
        await state.clear()
        return await show_main(cb)
    if cmd == "close":
        await state.clear()
        return await cb.message.delete()

    if cmd == "sale":
        await set_setting("sale_off", "1" if await sale_open() else "0")
        return await show_main(cb)
    if cmd == "pause":
        await set_setting("paused", "0" if await is_paused() else "1")
        return await show_main(cb)
    if cmd == "off":
        rows = [[B("Выключить", "a:offgo", "danger"), B("Отмена", "a:cancel")]]
        return await edit(cb, "Выключить процесс бота? Запустить его снова можно будет только на хостинге.\n"
                              "Чтобы временно закрыть бота для пользователей, используйте паузу.", rows)
    if cmd == "offgo":
        await edit(cb, "Бот выключается.", [])
        return await dispatcher.stop_polling()

    if cmd == "sb":
        return await subs_view(cb)
    if cmd == "sba":
        await state.set_state(A.chan)
        return await edit(cb, "Пришлите @юзернейм канала, ссылку t.me/... или перешлите сюда любое сообщение из канала.\n"
                              "Бот должен быть администратором канала.", [CANCEL])
    if cmd == "sbd":
        await execute("DELETE FROM channels WHERE id=?", (int(p[2]),))
        return await subs_view(cb)

    if cmd == "tk":
        return await tickets_view(cb)
    if cmd == "tv":
        return await ticket_view(cb, int(p[2]))
    if cmd == "tr":
        tid = int(p[2])
        t = await fetch("SELECT * FROM tickets WHERE id=?", (tid,), one=True)
        if not t or t["status"] == "closed":
            return await cb.message.answer("Тикет закрыт или не найден.", reply_markup=kb([[B("🎫 К тикетам", "a:tk")]]))
        await state.set_state(A.reply)
        await state.update_data(tid=tid)
        return await cb.message.answer(f"Напишите ответ по тикету #{tid}. Он уйдёт пользователю.", reply_markup=kb([CANCEL]))
    if cmd == "tc":
        tid = int(p[2])
        done = await close_ticket(bot, tid)
        try:
            await cb.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        return await cb.message.answer(f"Тикет #{tid} закрыт." if done else "Тикет уже закрыт.",
                                       reply_markup=kb([[B("🎫 К тикетам", "a:tk")]]))

    if cmd == "wl":
        return await withdraw_view(cb)
    if cmd in ("wp", "wr"):
        wid = int(p[2])
        w = await fetch("SELECT * FROM withdrawals WHERE id=?", (wid,), one=True)
        if not w or w["status"] != "pending":
            return await edit(cb, "Заявка уже обработана.", [[B("💸 К выплатам", "a:wl")], HOME])
        paid = cmd == "wp"
        await execute("UPDATE withdrawals SET status=? WHERE id=?", ("paid" if paid else "rejected", wid))
        if not paid:
            await wallet_add(w["user_id"], w["amount"], earned=False)
        lang = await get_lang(w["user_id"]) or "ru"
        try:
            await bot.send_message(w["user_id"], tr("wd_paid" if paid else "wd_rejected", lang, id=wid, amount=gram(w["amount"])))
        except Exception:
            pass
        return await withdraw_view(cb)

    if cmd == "texts":
        rows = [[B(label, f"a:tk:{k}")] for k, label in TEXT_LABELS.items()]
        return await edit(cb, "<b>Тексты</b>\nВыберите экран:", rows + [HOME])
    if cmd == "tk":
        k = p[2]
        rows = [[B("RU", f"a:tl:{k}:ru"), B("EN", f"a:tl:{k}:en")], [B("◀️ Назад", "a:texts")]]
        return await edit(cb, f"<b>{TEXT_LABELS[k]}</b>\nКакой язык правим?", rows)
    if cmd == "tl":
        k, lang = p[2], p[3]
        cur = html.escape(await get_raw(k, lang))
        await state.set_state(A.text)
        await state.update_data(key=k, lang=lang)
        note = ("Пришлите новый текст. Форматирование Telegram и премиум-эмодзи сохранятся.\n"
                "Переменные: <code>{price}</code> <code>{delivery}</code> <code>{support}</code> "
                "<code>{order}</code> <code>{uid}</code> <code>{orders}</code>\n"
                "Эмодзи по имени: <code>{e:blue}</code> <code>{e:check}</code> <code>{e:star}</code>")
        rows = [[B("Сбросить к стандартному", f"a:tr:{k}:{lang}")], CANCEL]
        return await edit(cb, f"<b>Текущий текст:</b>\n<pre>{cur}</pre>\n{note}", rows)
    if cmd == "tr":
        await del_setting(f"text:{p[2]}:{p[3]}")
        await state.clear()
        return await edit(cb, "Сброшено.", [[B("◀️ К текстам", "a:texts")], HOME])

    if cmd == "img":
        rows = []
        for k in IMAGE_KEYS:
            mark = "🖼" if await get_setting(f"img:{k}") else "▫️"
            rows.append([B(f"{mark} {TEXT_LABELS[k]}", f"a:ik:{k}")])
        return await edit(cb, "<b>Картинки экранов</b>", rows + [HOME])
    if cmd == "ik":
        k = p[2]
        await state.set_state(A.image)
        await state.update_data(key=k)
        rows = [[B("Убрать картинку", f"a:id:{k}")], CANCEL]
        return await edit(cb, f"<b>{TEXT_LABELS[k]}</b>\nПришлите фото (текст экрана в подписи не больше 1024 символов).", rows)
    if cmd == "id":
        await del_setting(f"img:{p[2]}")
        await state.clear()
        return await edit(cb, "Картинка убрана.", [[B("◀️ К картинкам", "a:img")], HOME])

    if cmd == "emo":
        rows = []
        for name, label in EMOJI_LABELS.items():
            mark = "✅" if name in _emoji_ids else FALLBACK[name]
            rows.append([B(f"{mark} {label} ({name})", f"a:ek:{name}")])
        return await edit(cb, "<b>Премиум-эмодзи</b>\nГалочка означает, что ID задан.", rows + [HOME])
    if cmd == "ek":
        await state.set_state(A.emoji)
        await state.update_data(name=p[2])
        return await edit(cb, f"<b>{p[2]}</b>\nПришлите сообщение с премиум-эмодзи, бот возьмёт его ID. "
                              f"Чтобы убрать, отправьте символ -", [CANCEL])

    if cmd == "btn":
        bs = await get_buttons()
        rows = [[B(f"{'🚫' if b.get('hidden') else '▫️'} {i + 1}. {b['ru']}", f"a:bk:{i}")] for i, b in enumerate(bs)]
        return await edit(cb, "<b>Кнопки главного меню</b>", rows + [HOME])
    if cmd in ("bk", "bs", "bu", "bd", "bw", "bh", "be", "bes", "bt"):
        return await button_action(cb, state, cmd, p)

    if cmd == "set":
        sup = await get_setting("support", ADMIN_USERNAME)
        eff = await get_effect()
        rows = [
            [B("Цена", "a:sp"), B("Контакт поддержки", "a:ss")],
            [B("Награда за реферала", "a:sr"), B("Минимум вывода", "a:sm")],
            [B("Эффект первого сообщения", "a:se")],
            [B("Выключить процесс", "a:off")], HOME,
        ]
        return await edit(cb, f"<b>Настройки</b>\n\nЦена: <b>{await get_price()} ⭐</b>\n"
                              f"Контакт поддержки: @{sup}\nАккаунт выдачи: @{DELIVERY_USERNAME}\n"
                              f"Награда за реферала: <b>{gram(await ref_reward())} GRAM</b>\n"
                              f"Минимум вывода: <b>{gram(await ref_min())} GRAM</b>\n"
                              f"Эффект: <code>{eff or 'выключен'}</code>", rows)
    if cmd in ("sp", "ss", "se", "sr", "sm"):
        key = {"sp": "price", "ss": "support", "se": "effect", "sr": "ref_reward", "sm": "ref_min"}[cmd]
        hint = {"price": "Введите новую цену в звёздах (целое число).",
                "support": "Введите юзернейм для связи напрямую, без @.",
                "ref_reward": "Введите награду за реферала в GRAM, например 0.05",
                "ref_min": "Введите минимальную сумму вывода в GRAM, например 2",
                "effect": "Введите ID эффекта сообщения. Символ - отключает эффект."}[key]
        await state.set_state(A.value)
        await state.update_data(key=key)
        return await edit(cb, hint, [CANCEL])

    if cmd == "bc":
        await state.set_state(A.bcast)
        return await edit(cb, "<b>Рассылка</b>\nПришлите сообщение (текст или медиа с подписью), "
                              "оно уйдёт как есть.", [CANCEL])
    if cmd == "bcskip":
        await state.set_state(None)
        await state.update_data(btns=[])
        return await edit(cb, "Кому отправить?", audience_rows())
    if cmd == "bca":
        data = await state.get_data()
        if "mid" not in data:
            return await edit(cb, "Нет сообщения для рассылки.", [HOME])
        await state.update_data(aud=p[2])
        ids = await audience_ids(p[2])
        try:
            await bot.copy_message(cb.message.chat.id, data["chat"], data["mid"],
                                   reply_markup=broadcast_markup(data.get("btns")))
        except Exception:
            pass
        rows = [[B("🚀 Отправить", "a:bcgo"), B("Отмена", "a:cancel")]]
        return await bot.send_message(cb.message.chat.id,
                                      f"Так сообщение увидят получатели. Получателей: <b>{len(ids)}</b>.",
                                      reply_markup=kb(rows))
    if cmd == "bcgo":
        data = await state.get_data()
        await state.clear()
        if "mid" not in data:
            return await edit(cb, "Нет сообщения для рассылки.", [HOME])
        spawn(run_broadcast(bot, data["chat"], data["mid"], cb.from_user.id, data.get("btns"), data.get("aud", "all")))
        return await edit(cb, "Рассылка запущена, отчёт придёт по окончании.", [HOME])

    if cmd == "rv":
        avg, cnt = await review_stats()
        rows_db = await fetch("SELECT * FROM reviews WHERE status='done' ORDER BY id DESC LIMIT 15")
        rows = [[B(f"{'🚫' if r['hidden'] else '▫️'} #{r['id']} | {r['rating']}/5 | "
                   f"{('@' + r['username']) if r['username'] else r['user_id']}", f"a:rvk:{r['id']}")]
                for r in rows_db]
        return await edit(cb, f"<b>Отзывы</b>\n\nСредняя оценка: <b>{avg}</b>, видимых отзывов: {cnt}", rows + [HOME])
    if cmd in ("rvk", "rvh"):
        rid = int(p[2])
        if cmd == "rvh":
            await execute("UPDATE reviews SET hidden = 1 - hidden WHERE id=?", (rid,))
        r = await fetch("SELECT * FROM reviews WHERE id=?", (rid,), one=True)
        if not r:
            return await edit(cb, "Отзыв не найден.", [[B("◀️ К отзывам", "a:rv")]])
        who = f"@{r['username']}" if r["username"] else str(r["user_id"])
        text = (f"<b>Отзыв #{r['id']}</b> (заказ #{r['order_id']})\n{html.escape(who)}\n\n"
                f"Скорость: {r['q1']}\nСервис: {r['q2']}\nОжидания: {r['q3']}\n"
                f"Итоговая оценка: <b>{r['rating']}/5</b>\n"
                f"Статус: {'скрыт' if r['hidden'] else 'показан'}")
        if r["comment"]:
            text += f"\n\n{html.escape(r['comment'])}"
        rows = [[B("Показать" if r["hidden"] else "Скрыть", f"a:rvh:{rid}")], [B("◀️ К отзывам", "a:rv")]]
        return await edit(cb, text, rows)

    if cmd == "st":
        s = await get_stats()
        langs = ", ".join(f"{r['l']}: {r['c']}" for r in s["langs"]) or "-"
        text = (f"<b>Статистика</b>\n\nПользователей: <b>{s['users']}</b> (за 24 часа +{s['new24']})\n"
                f"Заблокировали бота: {s['blocked']}\nЯзыки: {langs}\n\n"
                f"Ожидают выдачи: <b>{s['pending']}</b>\nВыдано: <b>{s['delivered']}</b>\n"
                f"Возвраты: {s['refunded']}\n\n"
                f"Выручка: <b>{s['revenue']} ⭐</b> (за 24 часа: {s['rev24']})")
        return await edit(cb, text, [[B("Обновить", "a:st")], HOME])
    if cmd == "or":
        rows_db = await fetch("SELECT * FROM orders ORDER BY id DESC LIMIT 15")
        mark = {"paid": "⏳", "delivered": "✅", "refunded": "↩️"}
        lines = [f"{mark.get(o['status'], '')} #{o['id']} | "
                 f"{('@' + o['username']) if o['username'] else o['user_id']} | "
                 f"для @{o['recipient'] or '-'} | {o['stars']} ⭐ | {fmt_dt(o['created'])}" for o in rows_db]
        text = "<b>Последние покупки</b>\n\n" + ("\n".join(map(html.escape, lines)) if lines else "Пока нет.")
        text += "\n\nВозврат: <code>/refund номер</code>"
        return await edit(cb, text, [[B("Обновить", "a:or")], HOME])
    if cmd == "by":
        rows_db = await fetch(
            "SELECT user_id, MAX(username) u, COUNT(*) n, SUM(stars) s FROM orders "
            "WHERE status!='refunded' GROUP BY user_id ORDER BY MAX(created) DESC LIMIT 30")
        lines = [f"{('@' + r['u']) if r['u'] else r['user_id']} | {r['n']} шт | {r['s']} ⭐" for r in rows_db]
        text = "<b>Покупатели</b>\n\n" + ("\n".join(map(html.escape, lines)) if lines else "Пока нет.")
        return await edit(cb, text, [HOME])


async def button_action(cb: CallbackQuery, state: FSMContext, cmd, p):
    bs = await get_buttons()
    i = int(p[2])
    if cmd == "bs":
        b = bs[i]
        b["style"] = STYLES[(STYLES.index(b.get("style", "primary")) + 1) % len(STYLES)]
    elif cmd == "bh":
        bs[i]["hidden"] = not bs[i].get("hidden")
    elif cmd == "bw":
        bs[i]["half"] = not bs[i].get("half")
    elif cmd == "bu" and i > 0:
        bs[i - 1], bs[i] = bs[i], bs[i - 1]
        i -= 1
    elif cmd == "bd" and i < len(bs) - 1:
        bs[i + 1], bs[i] = bs[i], bs[i + 1]
        i += 1
    elif cmd == "bes":
        bs[i]["emoji"] = None if p[3] == "none" else p[3]
    elif cmd == "bt":
        await state.set_state(A.btn_text)
        await state.update_data(i=i, lang=p[3])
        return await edit(cb, f"Пришлите новый текст кнопки ({p[3].upper()}).", [CANCEL])
    elif cmd == "be":
        rows = [[B(f"{FALLBACK[n]} {n}", f"a:bes:{i}:{n}")] for n in EMOJI_LABELS]
        rows.append([B("Без эмодзи", f"a:bes:{i}:none")])
        rows.append([B("◀️ Назад", f"a:bk:{i}")])
        return await edit(cb, "Эмодзи кнопки (премиум-ID задаются в разделе Эмодзи):", rows)
    await save_buttons(bs)
    b = bs[i]
    text = (f"<b>Кнопка {i + 1}</b> (<code>{b['action']}</code>)\n\n"
            f"RU: {html.escape(b['ru'])}\nEN: {html.escape(b['en'])}\n"
            f"Цвет: {STYLE_NAMES[b.get('style', 'primary')]}\nЭмодзи: {b.get('emoji') or 'нет'}\n"
            f"Расположение: {'в паре с предыдущей' if b.get('half') else 'отдельная строка'}\n"
            f"Статус: {'скрыта' if b.get('hidden') else 'показана'}")
    rows = [
        [B("✏️ RU", f"a:bt:{i}:ru"), B("✏️ EN", f"a:bt:{i}:en")],
        [B("🎨 Цвет", f"a:bs:{i}"), B("😀 Эмодзи", f"a:be:{i}")],
        [B("⬆️", f"a:bu:{i}"), B("⬇️", f"a:bd:{i}"), B("↔️ Ряд", f"a:bw:{i}")],
        [B("👁 Показать или скрыть", f"a:bh:{i}")],
        [B("◀️ К кнопкам", "a:btn")],
    ]
    await edit(cb, text, rows)


@admin_router.message(A.text)
async def got_text(m: Message, state: FSMContext):
    if not m.text or m.text.startswith("/"):
        return await m.answer("Нужен текстовый ответ.")
    d = await state.get_data()
    await set_setting(f"text:{d['key']}:{d['lang']}", m.html_text)
    await state.clear()
    await m.answer("Текст сохранён.", reply_markup=kb([[B("📝 К текстам", "a:texts")], HOME]))


@admin_router.message(A.image, F.photo)
async def got_image(m: Message, state: FSMContext):
    d = await state.get_data()
    await set_setting(f"img:{d['key']}", m.photo[-1].file_id)
    await state.clear()
    await m.answer("Картинка сохранена.", reply_markup=kb([[B("🖼 К картинкам", "a:img")], HOME]))


@admin_router.message(A.emoji)
async def got_emoji(m: Message, state: FSMContext):
    name = (await state.get_data())["name"]
    if (m.text or "").strip() == "-":
        eid = None
    else:
        ents = [e for e in (m.entities or []) if e.type == "custom_emoji"]
        if not ents:
            return await m.answer("Не вижу премиум-эмодзи. Пришлите сообщение с ним или символ -")
        eid = ents[0].custom_emoji_id
    await set_emoji(name, eid)
    await state.clear()
    await m.answer(f"{name}: {render('{e:' + name + '}')} {('ID ' + eid) if eid else 'сброшено'}",
                   reply_markup=kb([[B("😀 К эмодзи", "a:emo")], HOME]))


@admin_router.message(A.value)
async def got_value(m: Message, state: FSMContext):
    key = (await state.get_data())["key"]
    v = (m.text or "").strip().lstrip("@")
    if key == "price" and (not v.isdigit() or not 1 <= int(v) <= 10000):
        return await m.answer("Введите целое число от 1 до 10000.")
    if key == "support" and (not v or " " in v):
        return await m.answer("Нужен юзернейм без пробелов.")
    if key == "effect" and v != "-" and not v.isdigit():
        return await m.answer("ID эффекта состоит из цифр. Символ - отключает эффект.")
    if key in ("ref_reward", "ref_min"):
        try:
            amount = int(round(float(v.replace(",", ".")) * 1000))
        except ValueError:
            return await m.answer("Введите число, например 0.05")
        if amount <= 0:
            return await m.answer("Число должно быть больше нуля.")
        v = str(amount)
    await set_setting(key, v)
    await state.clear()
    await m.answer("Сохранено.", reply_markup=kb([[B("⚙️ К настройкам", "a:set")], HOME]))


@admin_router.message(A.btn_text)
async def got_btn_text(m: Message, state: FSMContext):
    if not m.text or len(m.text) > 40:
        return await m.answer("Текст до 40 символов.")
    d = await state.get_data()
    bs = await get_buttons()
    bs[d["i"]][d["lang"]] = m.text.strip()
    await save_buttons(bs)
    await state.clear()
    await m.answer("Кнопка обновлена.", reply_markup=kb([[B("🔘 К кнопке", f"a:bk:{d['i']}")], HOME]))








# ---------- подписки, тикеты, выплаты, рассылка ----------
async def subs_view(cb: CallbackQuery):
    chans = await fetch("SELECT * FROM channels")
    rows = [[B(f"🗑 {c['title']}", f"a:sbd:{c['id']}")] for c in chans]
    rows.append([B("➕ Добавить канал", "a:sba")])
    body = "\n".join(f"{i + 1}. {html.escape(c['title'])}" for i, c in enumerate(chans)) or "Список пуст."
    await edit(cb, "<b>Обязательные подписки</b>\n\n" + body +
               "\n\nБот должен быть администратором канала, иначе проверка подписки не сработает.", rows + [HOME])


async def tickets_view(cb: CallbackQuery):
    ts = await fetch("SELECT * FROM tickets WHERE status!='closed' "
                     "ORDER BY (status='open') DESC, id DESC LIMIT 20")
    if not ts:
        return await edit(cb, "<b>Тикеты</b>\n\nОткрытых обращений нет.", [HOME])
    rows = [[B(f"{'🟢' if t['status'] == 'open' else '💬'} #{t['id']} | {who_str(t)}", f"a:tv:{t['id']}")] for t in ts]
    await edit(cb, "<b>Тикеты</b>\n🟢 ждёт ответа, 💬 есть ответ", rows + [HOME])


async def ticket_view(cb: CallbackQuery, tid):
    t = await fetch("SELECT * FROM tickets WHERE id=?", (tid,), one=True)
    if not t:
        return await edit(cb, "Тикет не найден.", [[B("🎫 К тикетам", "a:tk")]])
    text = (f"<b>Тикет #{tid}</b> | {who_str(t)} (<code>{t['user_id']}</code>)\n"
            f"Статус: {tr('tk_status_' + t['status'], 'ru')}\n\n{await ticket_thread(tid, 'ru', 8)}")
    rows = []
    if t["status"] != "closed":
        rows.append([B("✉️ Ответить", f"a:tr:{tid}"), B("✅ Закрыть", f"a:tc:{tid}")])
    await edit(cb, text, rows + [[B("🎫 К тикетам", "a:tk")], HOME])


async def withdraw_view(cb: CallbackQuery):
    ws = await fetch("SELECT * FROM withdrawals WHERE status='pending' ORDER BY id LIMIT 10")
    if not ws:
        return await edit(cb, "<b>Выплаты</b>\n\nОжидающих заявок нет.", [HOME])
    lines, rows = [], []
    for w in ws:
        who = f"@{w['username']}" if w["username"] else str(w["user_id"])
        lines.append(f"<b>#{w['id']}</b> {html.escape(who)} | {gram(w['amount'])} GRAM\n"
                     f"<code>{html.escape(w['details'])}</code>")
        rows.append([B(f"✅ #{w['id']} Выплачено", f"a:wp:{w['id']}"), B("❌ Отклонить", f"a:wr:{w['id']}")])
    await edit(cb, "<b>Выплаты</b>\n\n" + "\n\n".join(lines), rows + [HOME])


def audience_rows():
    return [[B("Все", "a:bca:all"), B("Покупатели", "a:bca:buyers")],
            [B("Не покупали", "a:bca:nobuy")],
            [B("Только RU", "a:bca:ru"), B("Только EN", "a:bca:en")], CANCEL]


def parse_buttons(text):
    rows = []
    for line in text.splitlines():
        row = []
        for part in line.split("&&"):
            if "|" not in part:
                continue
            title, url = (x.strip() for x in part.split("|", 1))
            if title and re.match(r"(https?://|tg://)", url):
                row.append([title, url])
        if row:
            rows.append(row)
    return rows


def broadcast_markup(btns):
    if not btns:
        return None
    return kb([[btn(t, url=u) for t, u in row] for row in btns])


@admin_router.message(A.reply)
async def got_reply(m: Message, bot: Bot, state: FSMContext):
    text = (m.text or m.caption or "").strip()
    if not text or text.startswith("/"):
        return await m.answer("Отправьте ответ текстом.")
    tid = (await state.get_data()).get("tid")
    await state.clear()
    t = await fetch("SELECT * FROM tickets WHERE id=?", (tid,), one=True) if tid else None
    if not t or t["status"] == "closed":
        return await m.answer("Тикет закрыт или не найден.")
    await add_ticket_msg(tid, "admin", text, "answered")
    lang = await get_lang(t["user_id"]) or "ru"
    markup = kb([[btn(tr("tk_reply_btn", lang), f"tk:r:{tid}"), btn(tr("tk_close_btn", lang), f"tk:c:{tid}")]])
    try:
        await bot.send_message(t["user_id"], tr("tk_support_reply", lang, id=tid, text=html.escape(text)),
                               reply_markup=markup)
        note = "Ответ отправлен."
    except Exception:
        note = "Не удалось доставить: пользователь заблокировал бота."
    await m.answer(note, reply_markup=kb([[B("🎫 К тикетам", "a:tk")], HOME]))


@admin_router.message(A.chan)
async def got_chan(m: Message, bot: Bot, state: FSMContext):
    fo = getattr(m, "forward_origin", None)
    if fo is not None and getattr(fo, "chat", None) is not None:
        target = fo.chat.id
    else:
        t = re.sub(r"^(?:https?://)?t\.me/", "", (m.text or "").strip())
        target = int(t) if re.fullmatch(r"-?\d+", t) else "@" + t.lstrip("@")
    try:
        chat = await bot.get_chat(target)
    except Exception:
        return await m.answer("Не нашёл такой канал. Проверьте юзернейм и что бот добавлен в канал.")
    url = f"https://t.me/{chat.username}" if chat.username else None
    if not url:
        try:
            url = await bot.export_chat_invite_link(chat.id)
        except Exception:
            return await m.answer("Канал приватный: сделайте бота администратором с правом приглашать "
                                  "пользователей и повторите.")
    await execute("INSERT OR REPLACE INTO channels(chat_id,title,url) VALUES(?,?,?)",
                  (chat.id, chat.title or chat.username or str(chat.id), url))
    await state.clear()
    note = ""
    try:
        me = await bot.get_chat_member(chat.id, bot.id)
        if me.status not in ("administrator", "creator"):
            note = " Внимание: бот не администратор, проверка подписки работать не будет."
    except Exception:
        note = " Внимание: бот не видит этот канал, проверка подписки работать не будет."
    await m.answer("Канал добавлен." + note, reply_markup=kb([[B("📢 К подпискам", "a:sb")], HOME]))


@admin_router.message(A.bcast)
async def got_broadcast(m: Message, state: FSMContext):
    await state.update_data(mid=m.message_id, chat=m.chat.id, btns=[])
    await state.set_state(A.bcbtn)
    await m.answer("Добавить кнопки под сообщение?\n\nФормат: <code>Текст | https://ссылка</code>\n"
                   "Каждая строка это новый ряд, кнопки в одном ряду разделяйте знаками "
                   "<code>&amp;&amp;</code>.",
                   reply_markup=kb([[B("Пропустить", "a:bcskip")], CANCEL]))


@admin_router.message(A.bcbtn)
async def got_bcbtn(m: Message, state: FSMContext):
    rows = parse_buttons(m.text or "")
    if not rows:
        return await m.answer("Не удалось разобрать кнопки. Проверьте формат: Текст | https://ссылка")
    await state.update_data(btns=rows)
    await state.set_state(None)
    await m.answer("Кому отправить?", reply_markup=kb(audience_rows()))


async def run_broadcast(bot: Bot, chat, mid, admin_id, btns=None, aud="all"):
    ok = fail = 0
    markup = broadcast_markup(btns)
    for uid in await audience_ids(aud):
        for _ in range(2):
            try:
                await bot.copy_message(uid, chat, mid, reply_markup=markup)
                ok += 1
                break
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after + 1)
            except TelegramForbiddenError:
                await mark_blocked(uid)
                fail += 1
                break
            except Exception:
                fail += 1
                break
        await asyncio.sleep(0.05)
    await bot.send_message(admin_id, f"Рассылка завершена\nДоставлено: {ok}\nНе доставлено: {fail}")


# ======================================================================
# Пауза и запуск
# ======================================================================
class PauseGuard(BaseMiddleware):
    """Пока бот на паузе, отвечает только админам и аккаунту выдачи."""

    async def __call__(self, handler, event, data):
        user = data.get("event_from_user")
        if user and await is_paused():
            staff = await is_admin(user) or str(user.id) == await get_setting("delivery_id")
            if not staff:
                lang = await get_lang(user.id) or "ru"
                if isinstance(event, Message):
                    if event.successful_payment is None:
                        if event.chat.type == ChatType.PRIVATE:
                            await event.answer(await get_text("paused", lang))
                        return None
                elif isinstance(event, CallbackQuery):
                    await event.answer(plain(await get_text("paused", lang))[:200], show_alert=True)
                    return None
                elif isinstance(event, PreCheckoutQuery):
                    await event.answer(ok=False, error_message=plain(await get_text("paused", lang))[:200])
                    return None
        return await handler(event, data)


async def main():
    if not BOT_TOKEN:
        raise SystemExit("Не задан BOT_TOKEN (переменная окружения или файл .env)")
    logging.basicConfig(level=logging.INFO)
    await db_init()
    await load_emoji()
    await migrate()
    bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=MemoryStorage())
    guard = PauseGuard()
    dp.message.outer_middleware(guard)
    dp.callback_query.outer_middleware(guard)
    dp.pre_checkout_query.outer_middleware(guard)
    dp.include_router(admin_router)
    dp.include_router(user_router)
    await bot.set_my_commands([
        BotCommand(command="start", description="Главное меню"),
        BotCommand(command="buy", description="Купить активацию карты"),
        BotCommand(command="activation", description="Активация карты"),
        BotCommand(command="profile", description="Профиль и заказы"),
        BotCommand(command="help", description="Справка"),
    ])
    await bot.delete_webhook(drop_pending_updates=True)
    await restore_invoices(bot)
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


if __name__ == "__main__":
    asyncio.run(main())
