# server.py
import os
import time
import sqlite3
import hashlib
import json
import logging
from contextlib import closing
from typing import Optional

import aiohttp
from fastapi import FastAPI, Request, HTTPException, Header
from fastapi.responses import JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("durak")

BOT_TOKEN       = os.getenv("BOT_TOKEN", "")
WEBAPP_URL      = os.getenv("WEBAPP_URL", "https://your-domain.com")
TON_RECEIVER    = os.getenv("TON_RECEIVER", "UQAzvywgDp437utDB5DMEZEwEhrTYbKCjgnqN9-8BONvaDPR")
ERC20_RECEIVER  = os.getenv("ERC20_RECEIVER", "0xB4b3dE96aA4b93dC07cb0e39d854e51181064DD2")
TONAPI_KEY      = os.getenv("TONAPI_KEY", "")
START_COINS     = int(os.getenv("START_COINS", "500"))
COINS_PER_TON   = int(os.getenv("COINS_PER_TON", "100"))
STARS_PER_TON   = int(os.getenv("STARS_PER_TON", "50"))
DB_PATH         = os.getenv("DB_PATH", "durak.db")
TONAPI_BASE     = "https://tonapi.io/v2"

app = FastAPI(title="Durak TON")

# ---------- DB ----------
def db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with closing(db()) as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS users(
            tg_id INTEGER PRIMARY KEY,
            username TEXT,
            coins INTEGER DEFAULT 0,
            ton_deposited REAL DEFAULT 0,
            created_at INTEGER
        );
        CREATE TABLE IF NOT EXISTS payments(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tx_hash TEXT UNIQUE,
            tg_id INTEGER,
            ton REAL,
            coins INTEGER,
            source TEXT,
            ts INTEGER
        );
        CREATE TABLE IF NOT EXISTS matches(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tg_id INTEGER,
            bet REAL,
            mode TEXT,
            opponent TEXT,
            result TEXT,
            ts INTEGER
        );
        """)

def get_or_create_user(tg_id: int, username: str = ""):
    with closing(db()) as c:
        row = c.execute("SELECT * FROM users WHERE tg_id=?", (tg_id,)).fetchone()
        if row:
            return dict(row)
        c.execute(
            "INSERT INTO users(tg_id, username, coins, created_at) VALUES (?,?,?,?)",
            (tg_id, username, START_COINS, int(time.time()))
        )
        c.commit()
        return dict(c.execute("SELECT * FROM users WHERE tg_id=?", (tg_id,)).fetchone())

# ---------- TON verification ----------
async def verify_ton_boc(boc: str) -> Optional[str]:
    """Отправляет boc в сеть и возвращает hash или None."""
    headers = {"Authorization": f"Bearer {TONAPI_KEY}"} if TONAPI_KEY else {}
    async with aiohttp.ClientSession() as s:
        try:
            async with s.post(f"{TONAPI_BASE}/blockchain/message",
                              json={"boc": boc}, headers=headers, timeout=20) as r:
                if r.status not in (200, 202):
                    log.warning("tonapi message status=%s", r.status)
                    return None
        except Exception as e:
            log.exception("tonapi send failed: %s", e)
            return None
        # Для надёжности ждём и опрашиваем последние транзакции получателя
        # Упрощённо: считаем, что транзакция прошла; в проде — polling by hash
        return hashlib.sha256(boc.encode()).hexdigest()

async def verify_ton_payment_by_hash(tx_hash: str) -> Optional[dict]:
    """Проверяет транзакцию в блокчейне и возвращает {ton, to, comment}."""
    headers = {"Authorization": f"Bearer {TONAPI_KEY}"} if TONAPI_KEY else {}
    async with aiohttp.ClientSession() as s:
        try:
            url = f"{TONAPI_BASE}/blockchain/transactions/{tx_hash}"
            async with s.get(url, headers=headers, timeout=20) as r:
                if r.status != 200:
                    return None
                data = await r.json()
        except Exception as e:
            log.exception("tonapi get failed: %s", e)
            return None

    try:
        in_msg = data["in_msg"]
        value_nano = int(in_msg["value"])
        dest = in_msg["destination"]["address"]
        comment = (in_msg.get("message_content") or {}).get("decoded", {}).get("comment", "")
        return {
            "ton": value_nano / 1e9,
            "to": dest,
            "comment": comment,
            "hash": tx_hash
        }
    except Exception:
        return None

# ---------- Schemas ----------
class VerifyTonIn(BaseModel):
    tg_id: int
    boc: str
    expected_ton: float

class StarsInvoiceIn(BaseModel):
    tg_id: int
    stars: int
    ton_reward: float

class MatchResultIn(BaseModel):
    tg_id: int
    bet: float
    mode: str
    opponent: str
    result: str  # win|lose|draw

# ---------- Endpoints ----------
@app.on_event("startup")
def _startup():
    init_db()
    log.info("DB ready. Receiver=%s", TON_RECEIVER)

@app.get("/api/health")
def health():
    return {"ok": True, "receiver": TON_RECEIVER}

@app.post("/api/register")
def register(payload: dict):
    tg_id = int(payload.get("tg_id", 0))
    username = str(payload.get("username", ""))[:64]
    if not tg_id:
        raise HTTPException(400, "tg_id required")
    user = get_or_create_user(tg_id, username)
    return {"ok": True, "user": user}

@app.get("/api/balance/{tg_id}")
def balance(tg_id: int):
    user = get_or_create_user(tg_id)
    return {"ok": True, "coins": user["coins"], "ton_deposited": user["ton_deposited"]}

@app.post("/api/verify-ton")
async def verify_ton(data: VerifyTonIn):
    # 1. Отправляем boc в сеть
    tx_hash = await verify_ton_boc(data.boc)
    if not tx_hash:
        raise HTTPException(400, "Не удалось отправить транзакцию в сеть")

    # 2. Небольшая пауза и проверка по хешу
    import asyncio
    info = None
    for _ in range(6):
        await asyncio.sleep(3)
        info = await verify_ton_payment_by_hash(tx_hash)
        if info:
            break

    if not info:
        # Транзакция могла ещё не подтвердиться — сохраняем как pending
        with closing(db()) as c:
            try:
                c.execute(
                    "INSERT INTO payments(tx_hash, tg_id, ton, coins, source, ts) VALUES (?,?,?,?,?,?)",
                    (tx_hash, data.tg_id, data.expected_ton,
                     int(data.expected_ton * COINS_PER_TON), "pending", int(time.time()))
                )
                c.commit()
            except sqlite3.IntegrityError:
                pass
        return {"ok": True, "pending": True, "tx_hash": tx_hash,
                "message": "Транзакция отправлена, подтверждение ожидается"}

    # 3. Проверяем получателя
    if info["to"].upper() != TON_RECEIVER.upper():
        log.warning("Wrong receiver: %s != %s", info["to"], TON_RECEIVER)
        raise HTTPException(400, "Неверный адрес получателя")

    ton = info["ton"]
    if ton < data.expected_ton * 0.98:
        raise HTTPException(400, f"Сумма меньше ожидаемой: {ton} < {data.expected_ton}")

    coins = int(ton * COINS_PER_TON)

    # 4. Идемпотентно начисляем
    with closing(db()) as c:
        try:
            c.execute(
                "INSERT INTO payments(tx_hash, tg_id, ton, coins, source, ts) VALUES (?,?,?,?,?,?)",
                (tx_hash, data.tg_id, ton, coins, "ton", int(time.time()))
            )
        except sqlite3.IntegrityError:
            user = get_or_create_user(data.tg_id)
            return {"ok": True, "duplicate": True, "coins": user["coins"]}

        get_or_create_user(data.tg_id)
        c.execute("UPDATE users SET coins = coins + ?, ton_deposited = ton_deposited + ? WHERE tg_id=?",
                  (coins, ton, data.tg_id))
        c.commit()
        user = dict(c.execute("SELECT * FROM users WHERE tg_id=?", (data.tg_id,)).fetchone())

    log.info("TON paid tg_id=%s ton=%.4f coins=%s", data.tg_id, ton, coins)
    return {"ok": True, "ton": ton, "coins": coins, "balance": user["coins"]}

@app.post("/api/stars-invoice")
async def stars_invoice(data: StarsInvoiceIn):
    """Создаёт invoice link для Telegram Stars через Bot API."""
    if not BOT_TOKEN:
        raise HTTPException(500, "BOT_TOKEN not configured")
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/createInvoiceLink"
    payload = {
        "title": f"Дурак TON — {data.ton_reward} TON",
        "description": f"Пополнение на {data.ton_reward} TON ({data.stars} ⭐)",
        "payload": json.dumps({"tg_id": data.tg_id, "ton": data.ton_reward}),
        "currency": "XTR",
        "prices": [{"label": "Telegram Stars", "amount": data.stars}]
    }
    async with aiohttp.ClientSession() as s:
        async with s.post(url, json=payload, timeout=20) as r:
            resp = await r.json()
    if not resp.get("ok"):
        raise HTTPException(400, resp.get("description", "Telegram error"))
    return {"ok": True, "invoice_link": resp["result"]}

@app.post("/api/telegram-webhook")
async def telegram_webhook(request: Request):
    """Вебхук от Telegram: сюда приходит pre_checkout_query и successful_payment (Stars)."""
    update = await request.json()

    if "pre_checkout_query" in update:
        q = update["pre_checkout_query"]
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/answerPreCheckoutQuery"
        await aiohttp.ClientSession().post(url, json={"pre_checkout_query_id": q["id"], "ok": True})
        return {"ok": True}

    if "message" in update and "successful_payment" in update["message"]:
        msg = update["message"]
        sp = msg["successful_payment"]
        tg_id = msg["from"]["id"]
        try:
            payload = json.loads(sp.get("invoice_payload", "{}"))
        except Exception:
            payload = {}
        ton_reward = float(payload.get("ton", 0))
        stars = sp.get("total_amount", 0)
        coins = int(ton_reward * COINS_PER_TON)

        tx_hash = f"stars_{sp.get('telegram_payment_charge_id','')}"
        with closing(db()) as c:
            try:
                c.execute(
                    "INSERT INTO payments(tx_hash, tg_id, ton, coins, source, ts) VALUES (?,?,?,?,?,?)",
                    (tx_hash, tg_id, ton_reward, coins, "stars", int(time.time()))
                )
            except sqlite3.IntegrityError:
                return {"ok": True}
            get_or_create_user(tg_id)
            c.execute("UPDATE users SET coins = coins + ?, ton_deposited = ton_deposited + ? WHERE tg_id=?",
                      (coins, ton_reward, tg_id))
            c.commit()

        # Уведомление пользователю
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
        await aiohttp.ClientSession().post(url, json={
            "chat_id": tg_id,
            "text": f"✅ Оплачено {stars} ⭐\nЗачислено {ton_reward} TON = {coins} монет."
        })
    return {"ok": True}

@app.post("/api/match-result")
def match_result(data: MatchResultIn):
    """Клиент сообщает о результате. Сервер списывает/начисляет монеты."""
    coins_delta = 0
    if data.result == "win":
        coins_delta = int(data.bet * COINS_PER_TON * 0.85)
    elif data.result == "lose":
        coins_delta = -int(data.bet * COINS_PER_TON)
    with closing(db()) as c:
        user = get_or_create_user(data.tg_id)
        new_coins = max(0, user["coins"] + coins_delta)
        c.execute("UPDATE users SET coins=? WHERE tg_id=?", (new_coins, data.tg_id))
        c.execute(
            "INSERT INTO matches(tg_id, bet, mode, opponent, result, ts) VALUES (?,?,?,?,?,?)",
            (data.tg_id, data.bet, data.mode, data.opponent, data.result, int(time.time()))
        )
        c.commit()
    return {"ok": True, "coins": new_bal(user)["coins"]}

def new_bal(tg_id: int) -> dict:
    with closing(db()) as c:
        return dict(c.execute("SELECT * FROM users WHERE tg_id=?", (tg_id,)).fetchone())

# ---------- Static ----------
@app.get("/")
def root():
    return FileResponse("static/index.html")

@app.get("/manifest.json")
def manifest():
    return JSONResponse({
        "url": WEBAPP_URL,
        "name": "Дурак TON",
        "iconUrl": f"{WEBAPP_URL}/icon-192.png"
    })

app.mount("/static", StaticFiles(directory="static"), name="static")
app.mount("/", StaticFiles(directory="static", html=True), name="root")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("server:app", host="0.0.0.0", port=8000, reload=False)