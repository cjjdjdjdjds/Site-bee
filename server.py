# server.py — сервер сайта бота «Пчелка» (Python + Flask + libSQL/Turso).
#
# ВАЖНО: база (Turso) является общей с самим ботом. Tables бота:
#   users(id VK, name, money, xp, ban_until, mute_until, ...), admins(user_id, role),
#   clans, biz, ... — НЕ трогаем их схему.
# Все таблицы сайта живут под префиксом web_ (web_users, web_admins, ...),
# чтобы не конфликтовать с таблицами бота.
# Баланс/опыт/бан читаются и пишутся прямо в таблицу бота users,
# профиль сайта (префикс, уровень, kick) — в web_users.
import os
import re
import json
import secrets
import threading
import time
import random
import urllib.parse
import urllib.request
from flask import Flask, request, jsonify, send_file

try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
except Exception:
    pass

try:
    import libsql
except Exception as e:  # pragma: no cover
    libsql = None
    _LIBSQL_ERR = e

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PORT = int(os.environ.get("PORT", "8000"))


def _layero_env_fallback():
    """Если хостинг не подхватил переменные окружения из layero.json автоматически,
    читаем их прямо из этого файла (он лежит в репозитории рядом с server.py и содержит
    корректные значения). Так приложение не «слепнет» из-за незаданных env на деплое."""
    try:
        with open(os.path.join(BASE_DIR, "layero.json"), "r", encoding="utf-8") as f:
            data = json.load(f)
        env = data.get("env") or {}
        return {k: ("" if v is None else str(v)) for k, v in env.items()}
    except Exception:
        return {}


_LAYERO_ENV = _layero_env_fallback()


def _env(key):
    """Значение переменной: сначала os.environ, затем layero.json (fallback)."""
    v = (os.environ.get(key) or "").strip()
    if v:
        return v
    return (_LAYERO_ENV.get(key) or "").strip()


RAW_URL = _env("URL")
RAW_TOKEN = _env("TOKEN")

LOOKS_PLACEHOLDER = re.search(
    r"your|your-db|your-turso|example|замените|вставь|placeholder|xxxx|ваша|ваш_|dummy|change-?me|todo",
    f"{RAW_URL} {RAW_TOKEN}",
    re.I,
) is not None
CONFIGURED = bool(RAW_URL and RAW_TOKEN) and not LOOKS_PLACEHOLDER

# Переменные окружения VK:
#  VK_TOKEN  — ключ сообщества (vk1.a.…), именно с ним работают сообщения от сообщества.
#  VK_ID    — id пользователя ВК (зарезервировано; владельца берём из ADMIN_ID).
#  ADMIN_ID — VK user id владельца бота, с него сейдится права владельца сайта.
#  VK_SECRET/VK_CONFIRM — секрет и строка-подтверждение Callback API (если вебхук валяется на этом же сервере).
VK_TOKEN = _env("VK_TOKEN")
VK_ID = _env("VK_ID")
ADMIN_ID = _env("ADMIN_ID")
VK_SECRET = _env("VK_SECRET")
VK_CONFIRM = _env("VK_CONFIRM")

app = Flask(__name__, static_folder=None)

# ---------- База данных ----------
conn = None
_db_lock = threading.RLock()

WEB_TABLE_NAMES = (
    "web_users",
    "web_admins",
    "web_verify_codes",
    "web_sessions",
    "web_vacancies",
    "web_vacancy_replies",
    "web_support_tickets",
    "web_support_replies",
    "web_command_log",
    "web_announcements",
)


def _reconnect_raw():
    """Переоткрывает соединение с Turso (например, после заморозки/разморозки контейнера)."""
    global conn
    conn = libsql.connect(database=RAW_URL, auth_token=RAW_TOKEN)
    return conn


def connect_db():
    global conn
    with _db_lock:
        if not CONFIGURED:
            if libsql is None:
                print("[DB] Библиотека libsql не установлена:", _LIBSQL_ERR)
            else:
                print("[DB] Переменные окружения URL/TOKEN не заданы или содержат заглушки. "
                      "Задайте их в дашборде Layero → Environment variables.")
            return False
        if libsql is None:
            print("[DB] Библиотека libsql не установлена:", _LIBSQL_ERR)
            return False
        try:
            _reconnect_raw()
            migrate()
            seed_owner()
            print("[DB] Подключение к Turso установлено, схема сайта готова.")
            return True
        except Exception as e:
            print("[DB] Ошибка подключения к Turso:", e)
            conn = None
            return False


def _is_sqlite_constraint_or_syntax(err):
    msg = str(err).lower()
    return any(k in msg for k in ("constraint", "syntax error", "no such column", "datatype mismatch"))


def run(sql, params=()):
    global conn
    with _db_lock:
        if conn is None:
            _reconnect_raw()
        try:
            cur = conn.execute(sql, params)
            conn.commit()
            return cur
        except Exception as e:
            if _is_sqlite_constraint_or_syntax(e):
                raise
            print("[DB] Переподключение после сбоя запроса:", e)
            _reconnect_raw()
            cur = conn.execute(sql, params)
            conn.commit()
            return cur


def fetchall(sql, params=()):
    global conn
    with _db_lock:
        if conn is None:
            _reconnect_raw()
        try:
            cur = conn.execute(sql, params)
            cols = [d[0] for d in cur.description] if cur.description else []
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        except Exception as e:
            if _is_sqlite_constraint_or_syntax(e):
                raise
            print("[DB] Переподключение после сбоя чтения:", e)
            _reconnect_raw()
            cur = conn.execute(sql, params)
            cols = [d[0] for d in cur.description] if cur.description else []
            return [dict(zip(cols, row)) for row in cur.fetchall()]


def fetchone(sql, params=()):
    global conn
    with _db_lock:
        if conn is None:
            _reconnect_raw()
        try:
            cur = conn.execute(sql, params)
            if not cur.description:
                return None
            cols = [d[0] for d in cur.description]
            row = cur.fetchone()
            return dict(zip(cols, row)) if row else None
        except Exception as e:
            if _is_sqlite_constraint_or_syntax(e):
                raise
            print("[DB] Переподключение после сбоя чтения:", e)
            _reconnect_raw()
            cur = conn.execute(sql, params)
            if not cur.description:
                return None
            cols = [d[0] for d in cur.description]
            row = cur.fetchone()
            return dict(zip(cols, row)) if row else None


def migrate():
    # Быстрая проверка при холодном старте: если все 10 таблиц сайта уже созданы,
    # не тратим время на 10 последовательных сетевых запросов.
    placeholders = ",".join("?" for _ in WEB_TABLE_NAMES)
    existing = fetchone(
        f"SELECT COUNT(*) AS cnt FROM sqlite_master WHERE type = 'table' AND name IN ({placeholders})",
        WEB_TABLE_NAMES,
    )
    if existing and (existing.get("cnt") or 0) == len(WEB_TABLE_NAMES):
        return
    # Таблицы сайта — только под префиксом web_, чтобы не мешать таблицам бота.
    tables = [
        """CREATE TABLE IF NOT EXISTS web_users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            vk_id INTEGER UNIQUE,
            username TEXT UNIQUE,
            display_name TEXT,
            level INTEGER NOT NULL DEFAULT 1,
            prefix TEXT DEFAULT '',
            prefix_color TEXT DEFAULT '#ffd34e',
            kicked INTEGER NOT NULL DEFAULT 0,
            created_at TEXT DEFAULT (datetime('now')),
            last_seen TEXT
        )""",
        """CREATE TABLE IF NOT EXISTS web_admins (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE,
            granted_by TEXT DEFAULT '',
            prefix TEXT DEFAULT '',
            prefix_color TEXT DEFAULT '#ffd34e',
            rights TEXT DEFAULT '',
            is_owner INTEGER NOT NULL DEFAULT 0,
            created_at TEXT DEFAULT (datetime('now'))
        )""",
        """CREATE TABLE IF NOT EXISTS web_verify_codes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            vk_id INTEGER NOT NULL,
            username TEXT NOT NULL,
            code TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            used INTEGER NOT NULL DEFAULT 0,
            sent INTEGER NOT NULL DEFAULT 0,
            created_at TEXT DEFAULT (datetime('now'))
        )""",
        """CREATE TABLE IF NOT EXISTS web_sessions (
            token TEXT PRIMARY KEY,
            vk_id INTEGER NOT NULL,
            username TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            created_at TEXT DEFAULT (datetime('now'))
        )""",
        """CREATE TABLE IF NOT EXISTS web_vacancies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            description TEXT NOT NULL,
            author TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'open',
            created_at TEXT DEFAULT (datetime('now')),
            updated_at TEXT DEFAULT (datetime('now'))
        )""",
        """CREATE TABLE IF NOT EXISTS web_vacancy_replies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            vacancy_id INTEGER NOT NULL,
            author TEXT NOT NULL,
            text TEXT NOT NULL,
            created_at TEXT DEFAULT (datetime('now'))
        )""",
        """CREATE TABLE IF NOT EXISTS web_support_tickets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT NOT NULL,
            subject TEXT NOT NULL,
            message TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'open',
            created_at TEXT DEFAULT (datetime('now')),
            updated_at TEXT DEFAULT (datetime('now'))
        )""",
        """CREATE TABLE IF NOT EXISTS web_support_replies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticket_id INTEGER NOT NULL,
            author TEXT NOT NULL,
            text TEXT NOT NULL,
            is_staff INTEGER NOT NULL DEFAULT 0,
            created_at TEXT DEFAULT (datetime('now'))
        )""",
        """CREATE TABLE IF NOT EXISTS web_command_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            admin TEXT NOT NULL,
            command TEXT NOT NULL,
            target TEXT,
            amount INTEGER,
            result TEXT,
            created_at TEXT DEFAULT (datetime('now'))
        )""",
        """CREATE TABLE IF NOT EXISTS web_announcements (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            body TEXT NOT NULL,
            author TEXT NOT NULL,
            created_at TEXT DEFAULT (datetime('now'))
        )""",
    ]
    for t in tables:
        run(t)


def vk_resolve_screen_name(screen_name):
    """VK screen name → user id (или None, если пользователь не найден/закрыт)."""
    res = vk_api("users.get", {"user_ids": screen_name, "fields": "screen_name"})
    items = res.get("response") or []
    if isinstance(items, dict):
        items = [items]
    if not items:
        err = res.get("error") or {}
        print(f"[VK] users.get({screen_name!r}) не найден: {err.get('error_msg', err)}")
        return None
    return items[0].get("id")


def vk_resolve_user_id(user_id):
    """VK user id → {id, username(screen_name), first_name, last_name}."""
    res = vk_api("users.get", {"user_ids": str(user_id), "fields": "screen_name"})
    items = res.get("response") or []
    if isinstance(items, dict):
        items = [items]
    if not items:
        return None
    it = items[0]
    return {
        "id": it.get("id"),
        "username": it.get("screen_name") or str(it.get("id")),
        "display_name": (it.get("first_name", "") + " " + it.get("last_name", "")).strip(),
    }


def seed_owner():
    """Владелец сайта = пользователь из ADMIN_ID (VK user id)."""
    existing_owner = fetchone("SELECT username FROM web_admins WHERE is_owner = 1 LIMIT 1")
    if existing_owner and fetchone(
        "SELECT 1 FROM web_users WHERE username = ?", (existing_owner["username"],)
    ):
        print("[DB] Владелец сайта:", existing_owner["username"])
        return

    OWNER = None
    info = None
    if ADMIN_ID:
        info = vk_resolve_user_id(ADMIN_ID)
        if info:
            OWNER = normalize_username(info["username"]) or info["username"].lower()
    if not OWNER:
        OWNER = "kalashnikov3002"
        print("[DB] ADMIN_ID не задан или не распознан — владелец по умолчанию:", OWNER)
    print("[DB] Владелец сайта:", OWNER)

    if not fetchone("SELECT 1 FROM web_admins WHERE username = ?", (OWNER,)):
        run(
            "INSERT INTO web_admins (username, granted_by, prefix, prefix_color, rights, is_owner) "
            "VALUES (?, 'system', '👑 Владелец', '#ffcf33', '*', 1)",
            (OWNER,),
        )
    if not fetchone("SELECT 1 FROM web_users WHERE username = ?", (OWNER,)):
        run(
            "INSERT INTO web_users (vk_id, username, display_name, level) VALUES (?, ?, ?, 1)",
            (int(ADMIN_ID) if str(ADMIN_ID).isdigit() else None, OWNER, (info or {}).get("display_name") or OWNER),
        )


# ---------- Парсинг команд ----------
def parse_amount(s):
    if s is None:
        return None
    s = str(s).strip().lower().replace(" ", "")
    if not s:
        return None
    m = re.match(r"^(\d+(?:[.,]\d+)?)(ккк|kkk|кк|kk|к|k|млн|м|mln|m)?$", s)
    if not m:
        return None
    num = float(m.group(1).replace(",", "."))
    suf = m.group(2) or ""
    mult = 1
    if suf in ("к", "k"):
        mult = 1_000
    elif suf in ("кк", "kk"):
        mult = 1_000_000
    elif suf in ("ккк", "kkk"):
        mult = 1_000_000_000
    elif suf in ("м", "млн", "mln", "m"):
        mult = 1_000_000
    total = int(num * mult)
    return total if 0 <= total <= 2**53 else None


def normalize_username(raw):
    if not raw:
        return ""
    raw = str(raw).strip()
    if raw.startswith("@"):
        raw = raw[1:]
    return re.sub(r"[^\w]", "", raw).lower()


def parse_command(text):
    if not text:
        return None
    text = str(text).strip()
    if not text.startswith("/"):
        return None
    parts = text[1:].split()
    if not parts:
        return None
    cmd = parts[0].lower()
    rest = parts[1:]
    target = next((p for p in rest if p.startswith("@")), None)
    amount_raw = next((p for p in rest if not p.startswith("@")), None)
    return {
        "cmd": cmd,
        "args": rest,
        "target": normalize_username(target) if target else None,
        "amount": parse_amount(amount_raw) if amount_raw else None,
    }


ALL_RIGHTS = [
    {"id": "givemoney", "label": "Выдать деньги", "cmd": "/givemoney @user 500к"},
    {"id": "takemoney", "label": "Забрать деньги", "cmd": "/takemoney @user 500к"},
    {"id": "ban", "label": "Бан", "cmd": "/ban @user"},
    {"id": "unban", "label": "Разбан", "cmd": "/unban @user"},
    {"id": "kick", "label": "Кик", "cmd": "/kick @user"},
    {"id": "setmoney", "label": "Установить баланс", "cmd": "/setmoney @user 1000"},
    {"id": "setlevel", "label": "Установить уровень", "cmd": "/setlevel @user 10"},
    {"id": "addxp", "label": "Добавить опыт", "cmd": "/addxp @user 500"},
    {"id": "manage_vacancies", "label": "Управление вакансиями", "cmd": ""},
    {"id": "manage_support", "label": "Техподдержка", "cmd": ""},
    {"id": "manage_admins", "label": "Управление админами", "cmd": ""},
    {"id": "news", "label": "Новости/анонсы", "cmd": ""},
]


def has_right(rights, right):
    if not rights:
        return False
    rights_list = str(rights).split(",")
    return "*" in rights_list or right in rights_list


# ---------- Утилиты аутентификации ----------
def now_sec():
    return int(time.time())


def gen_code():
    return f"{random.randint(0, 999999):06d}"


def ensure_db():
    global conn
    # Ленивое (повторное) подключение: если старт произошёл раньше готовности сети/БД
    # или env подтянулся позже — не висим навсегда с 503, а пробуем снова.
    if conn is None and CONFIGURED and libsql is not None:
        connect_db()
    if conn is None:
        return (
            jsonify(
                {
                    "error": "База данных недоступна. Убедитесь, что переменные окружения URL и TOKEN "
                    "(Turso) заданы — они берутся из layero.json (раздел env) либо из окружения хостинга."
                }
            ),
            503,
        )
    return None


def get_current_user():
    token = request.cookies.get("session")
    if not token:
        return None
    sess = fetchone(
        "SELECT * FROM web_sessions WHERE token = ? AND expires_at > ?", (token, now_sec())
    )
    if not sess:
        return None
    user = fetchone("SELECT * FROM web_users WHERE username = ?", (sess["username"],))
    if not user:
        return None
    admin = fetchone("SELECT * FROM web_admins WHERE username = ?", (user["username"],))
    return {"user": user, "admin": admin}


def require_admin(cur, right=None):
    if not cur or not cur.get("admin"):
        return (False, 403, "Нет прав администратора.")
    if (
        right
        and not has_right(cur["admin"]["rights"], right)
        and not cur["admin"]["is_owner"]
    ):
        return (False, 403, f"Недостаточно прав. Требуется право: «{right}».")
    return (True, 200, "")


def public_user(w, b=None):
    """Профиль для фронтенда: данные сайта (w = строка web_users) + реальные данные бота (b = строка users бота)."""
    if not w and not b:
        return None
    now = now_sec()
    banned = 0
    if b is not None:
        ban_until = b.get("ban_until") or 0
        banned = 1 if (ban_until or 0) > now else 0
    return {
        "username": (w or {}).get("username") or (b or {}).get("name", ""),
        "display_name": (w or {}).get("display_name") or (b or {}).get("name", ""),
        "balance": (b or {}).get("money", 0) if b else 0,
        "level": (w or {}).get("level", 1) if w else 1,
        "xp": (b or {}).get("xp", 0) if b else 0,
        "banned": banned,
        "prefix": (w or {}).get("prefix", ""),
        "prefix_color": (w or {}).get("prefix_color", "#ffd34e"),
        "created_at": (b or {}).get("created_at") if b else (w or {}).get("created_at"),
    }


def admin_view(a):
    if not a:
        return None
    return {
        "id": a["id"],
        "username": a["username"],
        "prefix": a.get("prefix", ""),
        "prefix_color": a.get("prefix_color", "#ffd34e"),
        "rights": [r for r in str(a.get("rights", "") or "").split(",") if r],
        "is_owner": bool(a.get("is_owner")),
    }


def cookie_flags():
    return (
        request.headers.get("X-Forwarded-Proto", "") == "https" or request.is_secure
    )


SESSION_TTL = 30 * 24 * 60 * 60
CODE_TTL = 10 * 60

# ---------- Отправка кода в VK (личные сообщения) ----------
VK_API_BASE = "https://api.vk.com/method"

# Ошибки, по которым ВК отказывает писать от имени сообщества:
# 900 — в чёрном списке; 901/6633 — не разрешил сообщения сообщества; 902 — приватность.
VK_SEND_PERMISSION_ERRORS = {900, 901, 6633, 902}


def vk_api(method, params):
    params = dict(params)
    params["access_token"] = VK_TOKEN
    params["v"] = "5.199"
    url = VK_API_BASE + "/" + method + "?" + urllib.parse.urlencode(params)
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print("[VK] ошибка запроса к", method, ":", e)
        return {"error": {"error_msg": str(e)}}


def send_vk_code(vk_id, username, code):
    """Отправляет 6-значный код в ЛС пользователю ВК (по user id)."""
    res = vk_api(
        "messages.send",
        {
            "user_id": str(vk_id),
            "message": f"🐝 Пчелка: ваш код для входа на сайт — {code} (действует 10 минут)",
            "random_id": random.getrandbits(32),
        },
    )
    if "error" in res:
        err = res["error"]
        code_err = err.get("error_code")
        msg = err.get("error_msg", str(err))
        print(f"[VK] не удалось отправить код в ЛС для @{username} (id {vk_id}): {code_err} {msg}")
        return code_err, msg
    return 0, ""


@app.after_request
def _no_cache_api(resp):
    if request.path.startswith("/api"):
        resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    return resp


# ---------- Маршруты API ----------
@app.route("/api/config")
def api_config():
    missing = []
    if not RAW_URL:
        missing.append("URL")
    if not RAW_TOKEN:
        missing.append("TOKEN")
    if RAW_URL and RAW_TOKEN and LOOKS_PLACEHOLDER:
        missing.append("URL/TOKEN(значения похожи на заглушки)")
    if conn is None and CONFIGURED and libsql is not None:
        connect_db()
    db_connected = conn is not None
    return jsonify({
        "configured": CONFIGURED,
        "db_connected": db_connected,
        "name": "Пчелка",
        "missing": missing,
    })


@app.route("/api/health")
def api_health():
    return jsonify({"ok": True})


@app.route("/api/rights")
def api_rights():
    return jsonify(ALL_RIGHTS)


@app.route("/api/debug/env")
def api_debug_env():
    """Диагностика: что из переменных окружения дошло до процесса (значения скрыты)."""
    if conn is None and CONFIGURED and libsql is not None:
        connect_db()
    def mask(v):
        if not v:
            return None
        return f"{v[:6]}…{v[-4:]} (len {len(v)})"
    return jsonify({
        "URL": mask(RAW_URL),
        "TOKEN": mask(RAW_TOKEN),
        "VK_TOKEN": mask(VK_TOKEN),
        "ADMIN_ID": ADMIN_ID or None,
        "configured": CONFIGURED,
        "db_connected": conn is not None,
    })


@app.route("/api/leaderboard")
def api_leaderboard():
    err = ensure_db()
    if err:
        return err
    limit = min(int(request.args.get("limit", 50)), 200)
    rows = fetchall(
        """SELECT u.id AS vk_id, u.name, u.money, u.xp, u.ban_until, u.created,
                  w.username, w.prefix, w.prefix_color, w.level
           FROM users u
           LEFT JOIN web_users w ON w.vk_id = u.id
           WHERE u.ban_until IS NULL OR u.ban_until < ?
           ORDER BY u.money DESC LIMIT ?""",
        (now_sec(), limit),
    )
    out = []
    for i, u in enumerate(rows, 1):
        d = public_user(u, {
            "money": u["money"], "xp": u["xp"], "ban_until": u["ban_until"],
            "name": u["name"], "created_at": _ts_to_iso(u["created"]),
        })
        d["rank"] = i
        d["level"] = u["level"] or 1
        out.append(d)
    return jsonify(out)


def _ts_to_iso(ts):
    try:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(int(ts)))
    except Exception:
        return None


@app.route("/api/announcements")
def api_announcements():
    err = ensure_db()
    if err:
        return err
    return jsonify(fetchall("SELECT * FROM web_announcements ORDER BY created_at DESC LIMIT 10"))


@app.route("/api/me")
def api_me():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    if not cur:
        return jsonify({"user": None, "admin": None})
    bot = fetchone("SELECT * FROM users WHERE id = ?", (cur["user"].get("vk_id"),))
    return jsonify({"user": public_user(cur["user"], bot), "admin": admin_view(cur["admin"])})


@app.route("/api/auth/request-code", methods=["POST"])
def api_request_code():
    err = ensure_db()
    if err:
        return err
    raw = str((request.get_json(silent=True) or {}).get("username") or "").strip()
    if raw.startswith("@"):
        raw = raw[1:]
    username = normalize_username(raw)
    if not username:
        return jsonify({"error": "Введите VK @username."}), 400

    # 1) username → VK user id (screen_name может содержать символы, которые
    #    фронтенд стрипит при нормализаци — пробуем и как есть, и нормализованный).
    vk_id = vk_resolve_screen_name(raw)
    if vk_id is None and raw != username:
        vk_id = vk_resolve_screen_name(username)
    if vk_id is None:
        return jsonify({
            "error": "Пользователь не найден в ВК. Проверьте @username (возможно, пропустили буквы)."
        }), 404

    # 2) Пользователь должен быть в базе бота (написать боту хотя бы раз).
    bot = fetchone("SELECT id, ban_until FROM users WHERE id = ?", (vk_id,))
    if not bot:
        return jsonify({
            "error": "Пользователь не найден в базе бота. Сначала напишите что-нибудь боту «Пчелка», чтобы появиться в системе."
        }), 404
    if (bot.get("ban_until") or 0) > now_sec():
        return jsonify({"error": "Аккаунт заблокирован."}), 403

    # 3) Профиль сайта (создание при первом входе).
    if not fetchone("SELECT 1 FROM web_users WHERE vk_id = ?", (vk_id,)):
        info = vk_resolve_user_id(vk_id)
        uname = normalize_username((info or {}).get("username")) or username
        if not fetchone("SELECT 1 FROM web_users WHERE username = ?", (uname,)):
            run(
                "INSERT INTO web_users (vk_id, username, display_name) VALUES (?, ?, ?)",
                (vk_id, uname, (info or {}).get("display_name") or uname),
            )
        elif not fetchone("SELECT 1 FROM web_users WHERE vk_id = ?", (vk_id,)):
            # username уже занят другим пользователем — привязываем к введённому никнейму
            run(
                "INSERT INTO web_users (vk_id, username, display_name) VALUES (?, ?, ?)",
                (vk_id, username, (info or {}).get("display_name") or username),
            )

    # 4) Код и отправка в ЛС.
    code = gen_code()
    run("DELETE FROM web_verify_codes WHERE vk_id = ? AND used = 0", (vk_id,))
    cur = run(
        "INSERT INTO web_verify_codes (vk_id, username, code, expires_at, used, sent) VALUES (?, ?, ?, ?, 0, 0)",
        (vk_id, username, code, now_sec() + CODE_TTL),
    )
    code_id = cur.lastrowid
    err_code, err_msg = send_vk_code(vk_id, username, code)
    if err_code == 0:
        run("UPDATE web_verify_codes SET sent = 1 WHERE id = ?", (code_id,))
        return jsonify({
            "ok": True,
            "message": "Бот отправил 6-значный код в ваши личные сообщения. Введите его ниже.",
        })
    run("DELETE FROM web_verify_codes WHERE id = ?", (code_id,))
    if err_code in VK_SEND_PERMISSION_ERRORS:
        return jsonify({
            "error": "Не удалось отправить код в ЛС: сообществу запрещено писать первым. "
                     "Откройте диалог с ботом «Пчелка» и напишите ему любой текст "
                     "(или нажмите «Ещё» на странице группы → «Разрешить сообщения»), затем повторите вход."
        }), 403
    return jsonify({
        "error": f"Не удалось отправить код в ЛС (ошибка ВК {err_code}): {err_msg}. Попробуйте позже."
    }), 502


@app.route("/api/auth/verify", methods=["POST"])
def api_verify():
    err = ensure_db()
    if err:
        return err
    data = request.get_json(silent=True) or {}
    username = normalize_username(data.get("username"))
    code = str(data.get("code") or "").strip()
    row = fetchone(
        "SELECT * FROM web_verify_codes WHERE username = ? AND used = 0 AND expires_at > ? "
        "ORDER BY created_at DESC LIMIT 1",
        (username, now_sec()),
    )
    if not row or row["code"] != code:
        return jsonify({"error": "Код неверный или истёк."}), 401
    run("UPDATE web_verify_codes SET used = 1 WHERE id = ?", (row["id"],))
    wuser = fetchone("SELECT * FROM web_users WHERE vk_id = ?", (row["vk_id"],))
    if not wuser:
        wuser = fetchone("SELECT * FROM web_users WHERE username = ?", (username,))
    canonical_username = wuser["username"] if wuser else username
    vk_id = (wuser.get("vk_id") if wuser else None) or row["vk_id"]
    if wuser:
        run("UPDATE web_users SET last_seen = datetime('now') WHERE id = ?", (wuser["id"],))
    token = secrets.token_hex(24)
    run(
        "INSERT INTO web_sessions (token, vk_id, username, expires_at) VALUES (?, ?, ?, ?)",
        (token, vk_id, canonical_username, now_sec() + SESSION_TTL),
    )
    bot = fetchone("SELECT * FROM users WHERE id = ?", (vk_id,)) if vk_id else None
    admin = fetchone("SELECT * FROM web_admins WHERE username = ?", (canonical_username,))
    resp = jsonify({
        "ok": True,
        "user": public_user(wuser, bot),
        "admin": admin_view(admin),
    })
    resp.set_cookie(
        "session", token, httponly=True, samesite="Lax",
        secure=cookie_flags(), max_age=SESSION_TTL,
    )
    return resp


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    err = ensure_db()
    if err:
        return err
    token = request.cookies.get("session")
    if token:
        run("DELETE FROM web_sessions WHERE token = ?", (token,))
    resp = jsonify({"ok": True})
    resp.set_cookie("session", "", httponly=True, samesite="Lax", max_age=0)
    return resp


@app.route("/api/vacancies")
def api_vacancies():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    is_staff = bool(
        cur and cur.get("admin")
        and (has_right(cur["admin"]["rights"], "manage_vacancies") or cur["admin"]["is_owner"])
    )
    where = "" if is_staff else "WHERE status = 'open'"
    rows = fetchall(
        f"SELECT v.*, (SELECT COUNT(*) FROM web_vacancy_replies r WHERE r.vacancy_id = v.id) AS replies "
        f"FROM web_vacancies v {where} ORDER BY v.created_at DESC"
    )
    return jsonify(rows)


@app.route("/api/vacancies/<int:vid>")
def api_vacancy_detail(vid):
    err = ensure_db()
    if err:
        return err
    v = fetchone("SELECT * FROM web_vacancies WHERE id = ?", (vid,))
    if not v:
        return jsonify({"error": "Вакансия не найдена."}), 404
    v["replies"] = fetchall(
        "SELECT * FROM web_vacancy_replies WHERE vacancy_id = ? ORDER BY created_at ASC", (vid,)
    )
    return jsonify(v)


@app.route("/api/vacancies/<int:vid>/replies", methods=["POST"])
def api_vacancy_reply(vid):
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    if not cur:
        return jsonify({"error": "Войдите в аккаунт."}), 401
    text = str((request.get_json(silent=True) or {}).get("text") or "").strip()
    if not text:
        return jsonify({"error": "Пустой ответ."}), 400
    v = fetchone("SELECT * FROM web_vacancies WHERE id = ?", (vid,))
    if not v:
        return jsonify({"error": "Вакансия не найдена."}), 404
    if v["status"] != "open":
        return jsonify({"error": "Вакансия закрыта."}), 400
    run(
        "INSERT INTO web_vacancy_replies (vacancy_id, author, text) VALUES (?, ?, ?)",
        (vid, cur["user"]["username"], text),
    )
    return jsonify({"ok": True})


@app.route("/api/support", methods=["POST"])
def api_support_create():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    if not cur:
        return jsonify({"error": "Войдите в аккаунт."}), 401
    data = request.get_json(silent=True) or {}
    subject = str(data.get("subject") or "").strip()
    message = str(data.get("message") or "").strip()
    if not subject or not message:
        return jsonify({"error": "Заполните тему и сообщение."}), 400
    cur = run(
        "INSERT INTO web_support_tickets (username, subject, message, status) VALUES (?, ?, ?, 'open')",
        (cur["user"]["username"], subject, message),
    )
    return jsonify({"ok": True, "id": cur.lastrowid})


@app.route("/api/support")
def api_support_list():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    if not cur:
        return jsonify({"error": "Войдите в аккаунт."}), 401
    is_staff = bool(
        cur.get("admin")
        and (has_right(cur["admin"]["rights"], "manage_support") or cur["admin"]["is_owner"])
    )
    if is_staff:
        tickets = fetchall("SELECT * FROM web_support_tickets ORDER BY created_at DESC")
    else:
        tickets = fetchall(
            "SELECT * FROM web_support_tickets WHERE username = ? ORDER BY created_at DESC",
            (cur["user"]["username"],),
        )
    return jsonify({"isStaff": is_staff, "tickets": tickets})


@app.route("/api/support/<int:tid>")
def api_support_detail(tid):
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    if not cur:
        return jsonify({"error": "Войдите в аккаунт."}), 401
    t = fetchone("SELECT * FROM web_support_tickets WHERE id = ?", (tid,))
    if not t:
        return jsonify({"error": "Тикет не найден."}), 404
    is_staff = bool(
        cur.get("admin")
        and (has_right(cur["admin"]["rights"], "manage_support") or cur["admin"]["is_owner"])
    )
    if not is_staff and t["username"] != cur["user"]["username"]:
        return jsonify({"error": "Доступ запрещён."}), 403
    t["replies"] = fetchall(
        "SELECT * FROM web_support_replies WHERE ticket_id = ? ORDER BY created_at ASC", (tid,)
    )
    t["isStaff"] = is_staff
    return jsonify(t)


@app.route("/api/support/<int:tid>/reply", methods=["POST"])
def api_support_reply(tid):
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    if not cur:
        return jsonify({"error": "Войдите в аккаунт."}), 401
    is_staff = bool(
        cur.get("admin")
        and (has_right(cur["admin"]["rights"], "manage_support") or cur["admin"]["is_owner"])
    )
    if not is_staff:
        return jsonify({"error": "Только техподдержка может отвечать."}), 403
    text = str((request.get_json(silent=True) or {}).get("text") or "").strip()
    if not text:
        return jsonify({"error": "Пустой ответ."}), 400
    if not fetchone("SELECT 1 FROM web_support_tickets WHERE id = ?", (tid,)):
        return jsonify({"error": "Тикет не найден."}), 404
    run(
        "INSERT INTO web_support_replies (ticket_id, author, text, is_staff) VALUES (?, ?, ?, 1)",
        (tid, cur["user"]["username"], text),
    )
    run(
        "UPDATE web_support_tickets SET status = 'answered', updated_at = datetime('now') WHERE id = ?",
        (tid,),
    )
    return jsonify({"ok": True})


@app.route("/api/admin/admins", methods=["GET"])
def api_admin_admins():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "manage_admins")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    rows = fetchall(
        """SELECT a.*, w.vk_id, w.display_name
           FROM web_admins a LEFT JOIN web_users w ON w.username = a.username
           ORDER BY a.is_owner DESC, a.created_at ASC"""
    )
    return jsonify([admin_view(a) for a in rows])


@app.route("/api/admin/admins", methods=["POST"])
def api_admin_admins_create():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "manage_admins")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    data = request.get_json(silent=True) or {}
    username = normalize_username(data.get("username"))
    if not username:
        return jsonify({"error": "Введите @username."}), 400
    if fetchone("SELECT 1 FROM web_admins WHERE username = ?", (username,)):
        return jsonify({"error": "Админ с таким username уже есть."}), 400
    wuser = fetchone("SELECT * FROM web_users WHERE username = ?", (username,))
    if not wuser:
        return jsonify({"error": "Пользователь не найден в базе сайта."}), 404
    prefix = str(data.get("prefix") or "")[:24]
    prefix_color = data.get("prefix_color")
    prefix_color = prefix_color if re.match(r"^#[0-9a-fA-F]{6}$", prefix_color or "") else "#ffd34e"
    rights = data.get("rights") if isinstance(data.get("rights"), list) else []
    rights = [r for r in rights if any(x["id"] == r for x in ALL_RIGHTS)]
    run(
        "INSERT INTO web_admins (username, granted_by, prefix, prefix_color, rights, is_owner) "
        "VALUES (?, ?, ?, ?, ?, 0)",
        (username, cur["user"]["username"], prefix, prefix_color, ",".join(rights)),
    )
    if prefix:
        run(
            "UPDATE web_users SET prefix = ?, prefix_color = ? WHERE username = ?",
            (prefix, prefix_color, username),
        )
    return jsonify({"ok": True})


@app.route("/api/admin/admins/<int:aid>", methods=["DELETE"])
def api_admin_admins_delete(aid):
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "manage_admins")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    a = fetchone("SELECT * FROM web_admins WHERE id = ?", (aid,))
    if not a:
        return jsonify({"error": "Не найдено."}), 404
    if a["is_owner"]:
        return jsonify({"error": "Владельца нельзя удалить."}), 403
    run("DELETE FROM web_admins WHERE id = ?", (aid,))
    run("UPDATE web_users SET prefix = '', prefix_color = '#ffd34e' WHERE username = ?", (a["username"],))
    return jsonify({"ok": True})


@app.route("/api/admin/vacancies", methods=["POST"])
def api_admin_vac_create():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "manage_vacancies")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    data = request.get_json(silent=True) or {}
    title = str(data.get("title") or "").strip()
    description = str(data.get("description") or "").strip()
    if not title or not description:
        return jsonify({"error": "Заполните название и описание."}), 400
    cur = run(
        "INSERT INTO web_vacancies (title, description, author, status) VALUES (?, ?, ?, 'open')",
        (title, description, cur["user"]["username"]),
    )
    return jsonify({"ok": True, "id": cur.lastrowid})


@app.route("/api/admin/vacancies/<int:vid>", methods=["PUT"])
def api_admin_vac_update(vid):
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "manage_vacancies")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    v = fetchone("SELECT * FROM web_vacancies WHERE id = ?", (vid,))
    if not v:
        return jsonify({"error": "Не найдено."}), 404
    data = request.get_json(silent=True) or {}
    title = data["title"] if "title" in data else v["title"]
    description = data["description"] if "description" in data else v["description"]
    status = data.get("status") if data.get("status") in ("open", "closed") else v["status"]
    run(
        "UPDATE web_vacancies SET title = ?, description = ?, status = ?, updated_at = datetime('now') WHERE id = ?",
        (str(title).strip(), str(description).strip(), status, vid),
    )
    return jsonify({"ok": True})


@app.route("/api/admin/vacancies/<int:vid>", methods=["DELETE"])
def api_admin_vac_delete(vid):
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "manage_vacancies")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    run("DELETE FROM web_vacancy_replies WHERE vacancy_id = ?", (vid,))
    run("DELETE FROM web_vacancies WHERE id = ?", (vid,))
    return jsonify({"ok": True})


@app.route("/api/admin/vacancies/<int:vid>/replies/<int:rid>", methods=["DELETE"])
def api_admin_vac_reply_delete(vid, rid):
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "manage_vacancies")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    run("DELETE FROM web_vacancy_replies WHERE id = ? AND vacancy_id = ?", (rid, vid))
    return jsonify({"ok": True})


@app.route("/api/admin/announcements", methods=["POST"])
def api_admin_ann_create():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "news")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    data = request.get_json(silent=True) or {}
    title = str(data.get("title") or "").strip()
    body = str(data.get("body") or "").strip()
    if not title or not body:
        return jsonify({"error": "Заполните заголовок и текст."}), 400
    cur = run(
        "INSERT INTO web_announcements (title, body, author) VALUES (?, ?, ?)",
        (title, body, cur["user"]["username"]),
    )
    return jsonify({"ok": True, "id": cur.lastrowid})


@app.route("/api/admin/announcements/<int:aid>", methods=["DELETE"])
def api_admin_ann_delete(aid):
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "news")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    run("DELETE FROM web_announcements WHERE id = ?", (aid,))
    return jsonify({"ok": True})


@app.route("/api/admin/logs")
def api_admin_logs():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    chk = require_admin(cur, "manage_admins")
    if not chk[0]:
        return jsonify({"error": chk[2]}), chk[1]
    return jsonify(fetchall("SELECT * FROM web_command_log ORDER BY created_at DESC LIMIT 100"))


@app.route("/api/command", methods=["POST"])
def api_command():
    err = ensure_db()
    if err:
        return err
    cur = get_current_user()
    if not cur or not cur.get("admin"):
        return jsonify({"error": "Нет прав администратора."}), 403
    text = str((request.get_json(silent=True) or {}).get("text") or "").strip()
    if not text.startswith("/"):
        return jsonify({"error": "Команда должна начинаться с /"}), 400
    res = execute_command(cur["admin"], text)
    if res.get("status"):
        return jsonify({"error": res["error"]}), res["status"]
    return jsonify(res)


def execute_command(admin, text):
    parsed = parse_command(text)
    if not parsed:
        return {"status": 400, "error": "Неизвестная команда. Пример: /givemoney @user 500к"}
    right_map = {
        "givemoney": "givemoney", "takemoney": "takemoney", "ban": "ban",
        "unban": "unban", "kick": "kick", "setmoney": "setmoney",
        "setlevel": "setlevel", "addxp": "addxp",
    }
    need = right_map.get(parsed["cmd"])
    if not need:
        return {"status": 400, "error": f"Команда «{parsed['cmd']}» не поддерживается."}
    if not has_right(admin["rights"], need) and not admin["is_owner"]:
        return {"status": 403, "error": f"Нет права: {need}"}
    target = parsed["target"]
    if not target:
        return {"status": 400, "error": "Укажите @пользователя."}
    wuser = fetchone("SELECT * FROM web_users WHERE username = ?", (target,))
    if not wuser or not wuser.get("vk_id"):
        return {"status": 404, "error": f"Пользователь @{target} не найден в базе."}
    bot = fetchone("SELECT * FROM users WHERE id = ?", (wuser["vk_id"],))
    if not bot:
        return {"status": 404, "error": f"Пользователь @{target} не найден в базе бота."}
    log_result = ""
    try:
        if parsed["cmd"] in ("givemoney", "takemoney", "setmoney"):
            if parsed["amount"] is None:
                return {"status": 400, "error": "Укажите сумму, напр. 500к / 2кк / 500000"}
            if parsed["cmd"] == "givemoney":
                new_bal = bot["money"] + parsed["amount"]
            elif parsed["cmd"] == "takemoney":
                new_bal = max(0, bot["money"] - parsed["amount"])
            else:
                new_bal = parsed["amount"]
            run("UPDATE users SET money = ? WHERE id = ?", (new_bal, bot["id"]))
            log_result = f"баланс {bot['money']} → {new_bal}"
        elif parsed["cmd"] == "setlevel":
            if parsed["amount"] is None:
                return {"status": 400, "error": "Укажите уровень."}
            lvl = max(1, int(parsed["amount"]))
            run("UPDATE web_users SET level = ? WHERE username = ?", (lvl, target))
            log_result = f"уровень → {lvl}"
        elif parsed["cmd"] == "addxp":
            if parsed["amount"] is None:
                return {"status": 400, "error": "Укажите опыт."}
            new_xp = bot["xp"] + parsed["amount"]
            run("UPDATE users SET xp = ? WHERE id = ?", (new_xp, bot["id"]))
            log_result = f"опыт {bot['xp']} → {new_xp}"
        elif parsed["cmd"] == "ban":
            run("UPDATE users SET ban_until = ? WHERE id = ?", (now_sec() + 10 * 365 * 24 * 3600, bot["id"]))
            log_result = "забанен"
        elif parsed["cmd"] == "unban":
            run("UPDATE users SET ban_until = 0 WHERE id = ?", (bot["id"],))
            log_result = "разбанен"
        elif parsed["cmd"] == "kick":
            run("UPDATE web_users SET kicked = 1 WHERE username = ?", (target,))
            log_result = "кикнут (kicked=1)"
    except Exception as e:
        return {"status": 500, "error": str(e)}
    run(
        "INSERT INTO web_command_log (admin, command, target, amount, result) VALUES (?, ?, ?, ?, ?)",
        (admin["username"], text, target, parsed["amount"], log_result),
    )
    updated_w = fetchone("SELECT * FROM web_users WHERE username = ?", (target,))
    updated_b = fetchone("SELECT * FROM users WHERE id = ?", (wuser["vk_id"],))
    return {"ok": True, "message": f"@{target}: {log_result}", "user": public_user(updated_w, updated_b)}


# ---------- Callback API ВК (webhook, если на этом же сервере) ----------
@app.route("/api/vk/callback", methods=["POST"])
def api_vk_callback():
    data = request.get_json(silent=True) or {}
    if data.get("type") == "confirmation":
        return VK_CONFIRM or "ok", 200, {"Content-Type": "text/plain"}
    if VK_SECRET and data.get("secret") != VK_SECRET:
        return "invalid secret", 403, {"Content-Type": "text/plain"}
    return "ok", 200, {"Content-Type": "text/plain"}


# ---------- Отдача фронтенда (SPA) ----------
_SAFE_STATIC_EXTS = {
    ".html", ".css", ".js", ".mjs", ".png", ".jpg", ".jpeg", ".gif",
    ".svg", ".ico", ".webp", ".woff", ".woff2", ".ttf",
}


@app.route("/", defaults={"path": ""})
@app.route("/<path:path>")
def spa(path):
    if request.path.startswith("/api"):
        return jsonify({"error": "not found"}), 404
    if path:
        # Никогда не раздаём серверные/конфигурационные и скрытые файлы (server.py, layero.json, .env и т.д.).
        parts = [p for p in path.replace("\\", "/").split("/") if p]
        if any(p.startswith(".") for p in parts):
            return jsonify({"error": "not found"}), 404
        real_base = os.path.realpath(BASE_DIR)
        full = os.path.realpath(os.path.join(BASE_DIR, path))
        _, ext = os.path.splitext(full.lower())
        if full.startswith(real_base + os.sep) and ext in _SAFE_STATIC_EXTS and os.path.isfile(full):
            return send_file(full)
        if ext and ext != ".html":
            return jsonify({"error": "not found"}), 404
    return send_file(os.path.join(BASE_DIR, "index.html"))


if __name__ == "__main__":
    # Диагностика окружения при старте (что именно дошло до процесса).
    def _mask(v):
        return (v[:6] + "…" + v[-4:] + f" len={len(v)}") if v else "не задана"
    print("[ENV] URL:", _mask(RAW_URL))
    print("[ENV] TOKEN:", _mask(RAW_TOKEN))
    print("[ENV] VK_TOKEN:", _mask(VK_TOKEN))
    print("[ENV] ADMIN_ID:", ADMIN_ID or "не задан")
    print("[ENV] CONFIGURED:", CONFIGURED)
    connect_db()
    app.run(host="0.0.0.0", port=PORT)
