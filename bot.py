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
}
IMAGE_KEYS = ["welcome", "what", "buy", "faq", "support", "profile"]

DEFAULT_TEXTS = {
    "welcome": {
        "ru": '{e:blue} <b>Добро пожаловать в CardLink</b>\n\n'
              'Этот бот создан для покупки активации карточки в профиле. '
              'Она отображается в вашем Telegram-профиле и видна всем.\n\n'
              '{e:check} Оплата звёздами Telegram\n'
              '{e:check} Выдача аккаунтом @{delivery}\n'
              '{e:check} Стоимость: <b>{price} ⭐</b>\n\n'
              'Выберите раздел ниже.',
        "en": '{e:blue} <b>Welcome to CardLink</b>\n\n'
              'This bot is made for buying a profile card activation. '
              'It is shown on your Telegram profile and visible to everyone.\n\n'
              '{e:check} Payment with Telegram Stars\n'
              '{e:check} Issued by @{delivery}\n'
              '{e:check} Price: <b>{price} ⭐</b>\n\n'
              'Choose a section below.',
    },
    "what": {
        "ru": '{e:info} <b>Что такое карта?</b>\n\n'
              'Карта - это оформленная карточка в вашем профиле Telegram. '
              'Её видит каждый, кто открывает ваш профиль, поэтому он сразу выделяется.\n\n'
              '{e:check} Отображается публично\n'
              '{e:check} Привлекает внимание к профилю\n'
              '{e:check} Активация выдаётся вручную\n\n'
              'Хотите такую же? Нажмите "Купить".',
        "en": '{e:info} <b>What is a card?</b>\n\n'
              'A card is a styled card on your Telegram profile. '
              'Everyone who opens your profile can see it, so yours stands out.\n\n'
              '{e:check} Publicly visible\n'
              '{e:check} Draws attention to your profile\n'
              '{e:check} Activated manually\n\n'
              'Want one? Tap "Buy".',
    },
    "buy": {
        "ru": '{e:card} <b>Активация карты</b>\n\n'
              '{e:blue} <b>Уникальность:</b> ваш профиль выделяется среди остальных\n'
              '{e:blue} <b>Виден всем,</b> кто заходит в профиль\n'
              '{e:blue} <b>Выдача</b> аккаунтом @{delivery}\n'
              '{e:blue} <b>Оплата</b> звёздами Telegram, быстро и безопасно\n\n'
              'После покупки у вас будет такая карточка: '
              '<a href="https://t.me/CardLinkchannel/2">посмотреть пример</a>\n\n'
              '{e:star} Стоимость: <b>{price} ⭐</b>',
        "en": '{e:card} <b>Card activation</b>\n\n'
              '{e:blue} <b>Uniqueness:</b> your profile stands out\n'
              '{e:blue} <b>Visible to everyone</b> who opens your profile\n'
              '{e:blue} <b>Issued</b> by @{delivery}\n'
              '{e:blue} <b>Payment</b> with Telegram Stars, fast and secure\n\n'
              'After purchase you will get a card like this: '
              '<a href="https://t.me/CardLinkchannel/2">see example</a>\n\n'
              '{e:star} Price: <b>{price} ⭐</b>',
    },
    "success": {
        "ru": '{e:check} <b>Оплата получена</b>\n\nЗаказ <b>#{order}</b> принят, получатель: @{recipient}. '
              'Карточку выдаст аккаунт @{delivery}. Мы напишем вам здесь, как только всё будет готово. '
              'Спасибо!',
        "en": '{e:check} <b>Payment received</b>\n\nOrder <b>#{order}</b> accepted, recipient: @{recipient}. '
              'The card will be issued by @{delivery}. We will message you here when it is done. '
              'Thank you!',
    },
    "faq": {
        "ru": '{e:faq} <b>Вопросы и ответы</b>\n\n'
              '<b>Как оплатить?</b>\nВ разделе "Купить" нажмите "Оплатить", счёт придёт в звёздах Telegram.\n\n'
              '<b>Кто выдаёт карту?</b>\nАккаунт @{delivery}, вручную после оплаты.\n\n'
              '<b>Где посмотреть заказы?</b>\nВ разделе "Профиль".\n\n'
              '<b>Что-то пошло не так?</b>\nНапишите в поддержку.\n\n'
              '<b>Команды</b>\n/buy - купить активацию\n/profile - профиль и заказы\n/help - эта справка',
        "en": '{e:faq} <b>FAQ</b>\n\n'
              '<b>How do I pay?</b>\nIn "Buy" tap "Pay", the invoice is in Telegram Stars.\n\n'
              '<b>Who issues the card?</b>\n@{delivery}, manually after payment.\n\n'
              '<b>Where are my orders?</b>\nIn the "Profile" section.\n\n'
              '<b>Something went wrong?</b>\nContact support.\n\n'
              '<b>Commands</b>\n/buy - buy activation\n/profile - profile and orders\n/help - this help',
    },
    "support": {
        "ru": '{e:support} <b>Поддержка</b>\n\nВопросы по заказу или оплате: @{support}. '
              'Укажите номер заказа, чтобы мы ответили быстрее.',
        "en": '{e:support} <b>Support</b>\n\nQuestions about an order or payment: @{support}. '
              'Please include your order number.',
    },
    "profile": {
        "ru": '{e:profile} <b>Профиль</b>\n\nВаш ID: <code>{uid}</code>\n\n<b>Ваши заказы:</b>\n{orders}',
        "en": '{e:profile} <b>Profile</b>\n\nYour ID: <code>{uid}</code>\n\n<b>Your orders:</b>\n{orders}',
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
    "group": {
        "buy": {"ru": "Чтобы оформить активацию карты, откройте бота.", "en": "To buy a card activation, open the bot."},
        "help": {"ru": "Справка и команды доступны в боте.", "en": "Help and commands are available in the bot."},
        "profile": {"ru": "Профиль и заказы доступны в личном чате с ботом.", "en": "Your profile and orders are available in the private chat with the bot."},
    },
}

LANG_PROMPT = "🌐 <b>Выберите язык / Choose your language</b>"

DEFAULT_BUTTONS = [
    {"action": "what", "ru": "Что такое карта?", "en": "What is a card?", "style": "primary", "emoji": "info", "half": False, "hidden": False},
    {"action": "buy", "ru": "Купить", "en": "Buy", "style": "primary", "emoji": "buy", "half": False, "hidden": False},
    {"action": "profile", "ru": "Профиль", "en": "Profile", "style": "primary", "emoji": "profile", "half": True, "hidden": False},
    {"action": "faq", "ru": "FAQ", "en": "FAQ", "style": "primary", "emoji": "faq", "half": True, "hidden": False},
    {"action": "support", "ru": "Поддержка", "en": "Support", "style": "primary", "emoji": "support", "half": True, "hidden": False},
    {"action": "lang", "ru": "Язык", "en": "Language", "style": "primary", "emoji": "lang", "half": True, "hidden": False},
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
def btn(text, cb=None, url=None, style="primary", emoji=None):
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


def order_line(o, lang):
    rcpt = f"@{o['recipient']} | " if o["recipient"] else ""
    return (f"#{o['id']} | {rcpt}{o['stars']} ⭐ | {tr('st_' + o['status'], lang)} | "
            f"{datetime.fromtimestamp(o['created'], MSK):%d.%m.%Y}")


async def screen(bot: Bot, uid, action, lang, old=None, effect=None):
    back = back_btn(lang)
    price = await get_price()
    text = None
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
        sup = await get_setting("support", ADMIN_USERNAME)
        markup = kb([[btn(tr("support_btn", lang), url=f"https://t.me/{sup}", emoji="support")], [back]])
    elif action == "profile":
        key = "profile"
        orders = await user_orders(uid)
        body = "\n".join(order_line(o, lang) for o in orders) if orders else tr("no_orders", lang)
        text = await get_text("profile", lang, uid=uid, orders=body)
        markup = kb([[back]])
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
    action = DEEP.get((command.args or "").strip(), "home")
    await open_screen(m, bot, action, state, effect=await get_effect())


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
    markup = kb([[btn("✅ Выдано", f"del:{oid}", style="success")]])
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
    try:
        await cb.message.edit_text(cb.message.html_text + "\n\n✅ <b>Выдано</b>", reply_markup=None)
    except Exception:
        pass
    lang = await get_lang(order["user_id"]) or "ru"
    try:
        await bot.send_message(order["user_id"], tr("delivered_msg", lang, order=oid))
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


def B(text, data, style=None):
    return btn(text, data, style=style)


CANCEL = [B("Отмена", "a:cancel")]
HOME = [B("◀️ В админку", "a:home")]
async def main_view():
    sale, paused = await sale_open(), await is_paused()
    text = ("<b>Админ-панель</b>\n\n"
            f"Продажа: <b>{'открыта' if sale else 'закрыта'}</b>\n"
            f"Бот: <b>{'на паузе' if paused else 'работает'}</b>")
    rows = [
        [B("📝 Тексты", "a:texts", "primary"), B("🔘 Кнопки", "a:btn", "primary")],
        [B("🖼 Картинки", "a:img", "primary"), B("😀 Эмодзи", "a:emo", "primary")],
        [B("🛒 Продажа: вкл" if sale else "🛒 Продажа: выкл", "a:sale", "success" if sale else "danger"),
         B("▶️ Снять паузу" if paused else "⏸ Пауза бота", "a:pause", "success" if paused else "danger")],
        [B("⚙️ Настройки", "a:set", "primary"), B("📣 Рассылка", "a:bc", "primary")],
        [B("📊 Статистика", "a:st", "primary"), B("🧾 Покупки", "a:or", "primary")],
        [B("👥 Покупатели", "a:by", "primary")],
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
        rows = [[B("Цена", "a:sp"), B("Поддержка", "a:ss")], [B("Эффект первого сообщения", "a:se")],
                [B("Выключить процесс", "a:off", "danger")], HOME]
        return await edit(cb, f"<b>Настройки</b>\n\nЦена: <b>{await get_price()} ⭐</b>\n"
                              f"Поддержка: @{sup}\nАккаунт выдачи: @{DELIVERY_USERNAME}\n"
                              f"Эффект: <code>{eff or 'выключен'}</code>", rows)
    if cmd in ("sp", "ss", "se"):
        key = {"sp": "price", "ss": "support", "se": "effect"}[cmd]
        hint = {"price": "Введите новую цену в звёздах (целое число).",
                "support": "Введите юзернейм поддержки без @.",
                "effect": "Введите ID эффекта сообщения. Символ - отключает эффект."}[key]
        await state.set_state(A.value)
        await state.update_data(key=key)
        return await edit(cb, hint, [CANCEL])

    if cmd == "bc":
        await state.set_state(A.bcast)
        return await edit(cb, "<b>Рассылка</b>\nПришлите сообщение (текст или медиа с подписью), "
                              "оно уйдёт всем как есть.", [CANCEL])
    if cmd == "bcgo":
        data = await state.get_data()
        await state.clear()
        if "mid" not in data:
            return await edit(cb, "Нет сообщения для рассылки.", [HOME])
        spawn(run_broadcast(bot, data["chat"], data["mid"], cb.from_user.id))
        return await edit(cb, "Рассылка запущена, отчёт придёт по окончании.", [HOME])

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


@admin_router.message(A.bcast)
async def got_broadcast(m: Message, state: FSMContext):
    await state.update_data(mid=m.message_id, chat=m.chat.id)
    n = len(await user_ids())
    await m.answer(f"Разослать это сообщение <b>{n}</b> пользователям?",
                   reply_markup=kb([[B("🚀 Отправить", "a:bcgo", "success"), B("Отмена", "a:cancel")]]))


async def run_broadcast(bot: Bot, chat, mid, admin_id):
    ok = fail = 0
    for uid in await user_ids():
        for _ in range(2):
            try:
                await bot.copy_message(uid, chat, mid)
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
