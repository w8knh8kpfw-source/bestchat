import os
import re
import base64
import binascii
import logging
from datetime import date
from typing import Any

import asyncpg
import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("nerirka2")

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "")
TELEGRAM_API = f"https://api.telegram.org/bot{BOT_TOKEN}" if BOT_TOKEN else ""
pool: asyncpg.Pool | None = None

app = FastAPI(title="Nerirka#2 Candidate API", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://nerirka2-candidate-portal.onrender.com",
        "http://localhost:3000",
        "http://127.0.0.1:5500",
    ],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "X-Telegram-Bot-Api-Secret-Token"],
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS candidate_applications (
    id BIGSERIAL PRIMARY KEY,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    middle_name TEXT NOT NULL DEFAULT '',
    birth_date DATE NOT NULL,
    telegram_username TEXT NOT NULL,
    consented_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','approved','rejected')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    reviewed_at TIMESTAMPTZ
);
"""

async def tg(method: str, payload: dict[str, Any]) -> dict[str, Any]:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is not configured")
    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(f"{TELEGRAM_API}/{method}", json=payload)
        response.raise_for_status()
        data = response.json()
        if not data.get("ok"):
            raise RuntimeError("Telegram API request failed")
        return data.get("result", {})

async def get_admin():
    if pool is None:
        return None
    # Keep the existing owner identity so the already-connected bot remains usable.
    return await pool.fetchrow(
        "SELECT telegram_user_id FROM bot_owner WHERE id=1"
    )

async def notify_admin(message: str):
    admin = await get_admin()
    if admin and admin["telegram_user_id"]:
        await tg("sendMessage", {
            "chat_id": admin["telegram_user_id"],
            "text": message[:3900],
            "disable_web_page_preview": True,
        })

async def notify_admin_photo(message: str, photo: bytes, filename: str, content_type: str):
    admin = await get_admin()
    if not admin or not admin["telegram_user_id"]:
        return
    async with httpx.AsyncClient(timeout=40) as client:
        response = await client.post(
            f"{TELEGRAM_API}/sendPhoto",
            data={"chat_id": str(admin["telegram_user_id"]), "caption": message[:1024]},
            files={"photo": (filename, photo, content_type)},
        )
        response.raise_for_status()
        result = response.json()
        if not result.get("ok"):
            raise RuntimeError("Telegram photo delivery failed")

def clean_text(value: Any, limit: int) -> str:
    if not isinstance(value, str):
        raise HTTPException(status_code=422, detail="Проверь заполнение полей")
    value = value.strip()
    if not value or len(value) > limit:
        raise HTTPException(status_code=422, detail="Проверь заполнение полей")
    return value

@app.get("/")
async def health():
    return {"ok": True, "service": "nerirka2-candidates", "mode": "applications"}

@app.post("/api/applications")
async def create_application(request: Request):
    if pool is None:
        raise HTTPException(status_code=503, detail="Сервис временно недоступен")
    try:
        data = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Некорректный запрос")

    first = clean_text(data.get("first"), 60)
    last = clean_text(data.get("last"), 60)
    middle = data.get("middle", "")
    if not isinstance(middle, str) or len(middle.strip()) > 60:
        raise HTTPException(status_code=422, detail="Проверь отчество")
    middle = middle.strip()
    username = clean_text(data.get("telegram"), 40).lstrip("@")
    if not re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
        raise HTTPException(status_code=422, detail="Проверь Telegram username")
    birth_raw = clean_text(data.get("birth"), 10)
    try:
        birth = date.fromisoformat(birth_raw)
        if birth >= date.today():
            raise ValueError()
    except ValueError:
        raise HTTPException(status_code=422, detail="Проверь дату рождения")
    if data.get("consent") is not True:
        raise HTTPException(status_code=422, detail="Необходимо согласие на обработку данных")

    photo_bytes = None
    photo_type = ""
    photo_name = "candidate-photo"
    photo_encoded = data.get("photo_base64")
    if photo_encoded:
        if data.get("photo_consent") is not True:
            raise HTTPException(status_code=422, detail="Необходимо отдельное согласие на отправку фотографии")
        photo_type = data.get("photo_type", "")
        if photo_type not in ("image/jpeg", "image/png", "image/webp"):
            raise HTTPException(status_code=422, detail="Допустимы только JPG, PNG и WEBP")
        if not isinstance(photo_encoded, str) or len(photo_encoded) > 7_000_000:
            raise HTTPException(status_code=413, detail="Фото должно быть не больше 5 МБ")
        try:
            photo_bytes = base64.b64decode(photo_encoded, validate=True)
        except (binascii.Error, ValueError):
            raise HTTPException(status_code=422, detail="Не удалось прочитать фотографию")
        if len(photo_bytes) > 5 * 1024 * 1024:
            raise HTTPException(status_code=413, detail="Фото должно быть не больше 5 МБ")
        valid_signature = (
            (photo_type == "image/jpeg" and photo_bytes.startswith(b"\\xff\\xd8\\xff")) or
            (photo_type == "image/png" and photo_bytes.startswith(b"\\x89PNG\\r\\n\\x1a\\n")) or
            (photo_type == "image/webp" and len(photo_bytes) >= 12 and photo_bytes[:4] == b"RIFF" and photo_bytes[8:12] == b"WEBP")
        )
        if not valid_signature:
            raise HTTPException(status_code=422, detail="Формат файла не совпадает с изображением")
        raw_name = data.get("photo_name", "candidate-photo")
        if isinstance(raw_name, str):
            photo_name = raw_name.replace("\\\\", "/").split("/")[-1][:100] or "candidate-photo"

    row = await pool.fetchrow(
        """INSERT INTO candidate_applications
        (first_name,last_name,middle_name,birth_date,telegram_username)
        VALUES ($1,$2,$3,$4,$5) RETURNING id""",
        first, last, middle, birth, username
    )
    application_id = row["id"]
    message = (
        "📩 НОВАЯ ЗАЯВКА · NERIRKA#2\\n\\n"
        f"Номер: #{application_id}\\n"
        f"Имя: {first}\\n"
        f"Фамилия: {last}\\n"
        f"Отчество: {middle or 'не указано'}\\n"
        f"Дата рождения: {birth.isoformat()}\\n"
        f"Telegram: @{username}\\n\\n"
        f"Рассмотрение: /approve {application_id} или /reject {application_id}"
    )
    try:
        if photo_bytes:
            await notify_admin_photo(message, photo_bytes, photo_name, photo_type)
        else:
            await notify_admin(message)
    except Exception:
        log.exception("Could not notify the configured bot owner")
    return JSONResponse({"ok": True, "application_id": application_id}, status_code=201)

async def ensure_owner(user_id: int, chat_id: int):
    admin = await get_admin()
    if not admin:
        await pool.execute(
            """INSERT INTO bot_owner (id,telegram_user_id,enabled)
            VALUES (1,$1,false) ON CONFLICT (id) DO NOTHING""",
            user_id,
        )
        admin = await get_admin()
    if not admin or admin["telegram_user_id"] != user_id:
        await tg("sendMessage", {
            "chat_id": chat_id,
            "text": "Этот бот уже закреплён за другим администратором."
        })
        return False
    return True

async def handle_message(message: dict[str, Any]):
    chat = message.get("chat") or {}
    user = message.get("from") or {}
    if chat.get("type") != "private" or not user.get("id"):
        return
    text = (message.get("text") or "").strip()
    user_id = user["id"]
    chat_id = chat["id"]

    if text.startswith("/start"):
        if await ensure_owner(user_id, chat_id):
            await tg("sendMessage", {
                "chat_id": chat_id,
                "text": (
                    "NERIRKA#2 · Панель заявок\n\n"
                    "Бот принимает заявки с сайта и сообщает о новых кандидатах.\n"
                    "/applications — последние заявки\n"
                    "/approve ID — одобрить заявку\n"
                    "/reject ID — отклонить заявку\n"
                    "/status — статус сервиса"
                )
            })
        return

    if not await ensure_owner(user_id, chat_id):
        return

    if text == "/status":
        count = await pool.fetchval(
            "SELECT count(*) FROM candidate_applications WHERE status='pending'"
        )
        await tg("sendMessage", {
            "chat_id": chat_id,
            "text": f"🟢 Nerirka#2 работает. Заявок ожидают рассмотрения: {count}"
        })
    elif text == "/applications":
        rows = await pool.fetch(
            """SELECT id,first_name,last_name,telegram_username,created_at
            FROM candidate_applications WHERE status='pending'
            ORDER BY created_at DESC LIMIT 10"""
        )
        if not rows:
            answer = "Новых заявок на рассмотрении нет."
        else:
            answer = "📋 ОЖИДАЮТ РАССМОТРЕНИЯ\n\n" + "\n\n".join(
                f"#{r['id']} · {r['first_name']} {r['last_name']}\n"
                f"@{r['telegram_username']} · {r['created_at']:%d.%m.%Y %H:%M}\n"
                f"/approve {r['id']} · /reject {r['id']}"
                for r in rows
            )
        await tg("sendMessage", {"chat_id": chat_id, "text": answer[:3900]})
    elif text.startswith("/approve ") or text.startswith("/reject "):
        parts = text.split()
        if len(parts) != 2 or not parts[1].isdigit():
            await tg("sendMessage", {"chat_id": chat_id, "text": "Формат: /approve ID или /reject ID"})
            return
        new_status = "approved" if parts[0] == "/approve" else "rejected"
        result = await pool.execute(
            """UPDATE candidate_applications SET status=$1, reviewed_at=now()
            WHERE id=$2 AND status='pending'""",
            new_status, int(parts[1])
        )
        if result.endswith(" 0"):
            answer = "Заявка не найдена или уже рассмотрена."
        else:
            answer = f"✅ Заявка #{parts[1]}: " + ("одобрена." if new_status == "approved" else "отклонена.")
        await tg("sendMessage", {"chat_id": chat_id, "text": answer})

@app.post("/telegram/webhook")
async def telegram_webhook(
    request: Request,
    x_telegram_bot_api_secret_token: str | None = Header(default=None),
):
    if not WEBHOOK_SECRET or x_telegram_bot_api_secret_token != WEBHOOK_SECRET:
        raise HTTPException(status_code=403, detail="Invalid webhook secret")
    if pool is None or not BOT_TOKEN:
        raise HTTPException(status_code=503, detail="Bot is not configured")
    update = await request.json()
    try:
        if update.get("message"):
            await handle_message(update["message"])
    except Exception:
        log.exception("Failed to process Telegram update")
        raise HTTPException(status_code=500, detail="Update processing failed")
    return {"ok": True}

@app.on_event("startup")
async def startup():
    global pool
    if not DATABASE_URL:
        log.error("DATABASE_URL is missing")
        return
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5, command_timeout=30)
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA)
    log.info("Nerirka#2 candidate database schema is ready")

    public_url = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")
    if public_url and BOT_TOKEN and WEBHOOK_SECRET:
        try:
            await tg("setWebhook", {
                "url": public_url + "/telegram/webhook",
                "secret_token": WEBHOOK_SECRET,
                "allowed_updates": ["message"],
                "drop_pending_updates": False,
            })
            log.info("Nerirka#2 Telegram webhook configured")
        except Exception:
            log.exception("Telegram webhook registration failed")
