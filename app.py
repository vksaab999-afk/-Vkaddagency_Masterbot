import asyncio
import base64
import hashlib
import os
import re
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from cryptography.fernet import Fernet
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel
from pymongo import ASCENDING, DESCENDING, MongoClient

MASTER_BOT_TOKEN = os.getenv("MASTER_BOT_TOKEN", "").strip()
MASTER_ADMIN_IDS = {
    int(x.strip())
    for x in os.getenv("MASTER_ADMIN_IDS", "").split(",")
    if x.strip().lstrip("-").isdigit()
}
MONGO_URI = os.getenv("MONGO_URI", "").strip()
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "").strip().rstrip("/")
SECRET_KEY_RAW = os.getenv("SAAS_SECRET_KEY", "change-this-saas-secret-key").strip()
DEFAULT_AVATAR_URL = os.getenv(
    "DEFAULT_AVATAR_URL",
    "https://d1yei2z3i6k35z.cloudfront.net/10628079/6b0e400d66a311.93000637_WhatsAppImage2026-12-01at9.00.14AM.jpeg",
).strip()

MAX_AVATAR_LEN = 750_000

fernet_key = base64.urlsafe_b64encode(hashlib.sha256(SECRET_KEY_RAW.encode()).digest())
cipher = Fernet(fernet_key)

IST = timezone(timedelta(hours=5, minutes=30))
BASE_DIR = Path(__file__).resolve().parent
MINIAPP_FILE = BASE_DIR / "miniapp.html"

mongo_client = (
    MongoClient(
        MONGO_URI,
        maxPoolSize=100,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        socketTimeoutMS=10000,
    )
    if MONGO_URI
    else None
)
db = mongo_client["multi_client_saas"] if mongo_client is not None else None
meta_col = db["saas_meta"] if db is not None else None
clients_col = db["clients"] if db is not None else None
clicks_col = db["clicks"] if db is not None else None
events_col = db["events"] if db is not None else None

http_client: httpx.AsyncClient | None = None

NO_CACHE_HEADERS = {
    "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0, s-maxage=0",
    "Pragma": "no-cache",
    "Expires": "0",
    "Surrogate-Control": "no-store",
}


def sanitize_avatar(val: str | None) -> str:
    clean = (val or "").strip()
    if not clean:
        return DEFAULT_AVATAR_URL
    if len(clean) > MAX_AVATAR_LEN:
        return DEFAULT_AVATAR_URL
    return clean


def encrypt_val(val: str) -> str:
    if not val:
        return ""
    return cipher.encrypt(val.encode("utf-8")).decode("utf-8")


def decrypt_val(val: str) -> str:
    if not val:
        return ""
    try:
        return cipher.decrypt(val.encode("utf-8")).decode("utf-8")
    except Exception:
        return val


def ensure_indexes():
    if clicks_col is None or clients_col is None:
        return
    try:
        clients_col.create_index([("client_id", ASCENDING)], unique=True)
        clicks_col.create_index([("client_id", ASCENDING), ("click_id", ASCENDING)], unique=True)
        clicks_col.create_index([("client_id", ASCENDING), ("created_at", DESCENDING)])
        clicks_col.create_index([("client_id", ASCENDING), ("joined", ASCENDING), ("joined_at", DESCENDING)])
        clicks_col.create_index([("client_id", ASCENDING), ("tg_user_id", ASCENDING)])
        clicks_col.create_index([("created_at", ASCENDING)], expireAfterSeconds=60 * 60 * 24 * 30)
    except Exception:
        pass


def get_master_profile() -> dict:
    default_doc = {
        "key": "master_profile",
        "name": "MASTER SAAS CONTROL",
        "avatar_url": DEFAULT_AVATAR_URL,
    }
    if meta_col is None:
        return default_doc
    doc = meta_col.find_one({"key": "master_profile"}) or {}
    return {
        "key": "master_profile",
        "name": (doc.get("name") or "").strip() or "MASTER SAAS CONTROL",
        "avatar_url": sanitize_avatar(doc.get("avatar_url")),
    }


async def tg_api(bot_token: str, method: str, payload: dict) -> dict:
    if not bot_token or http_client is None:
        return {"ok": False}
    url = f"https://api.telegram.org/bot{bot_token}/{method}"
    try:
        resp = await http_client.post(url, json=payload)
        return resp.json()
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


async def set_bot_webhook(bot_token: str, webhook_path: str):
    if not PUBLIC_BASE_URL or not bot_token:
        return {"ok": False, "reason": "missing_public_base_url_or_token"}
    full_url = f"{PUBLIC_BASE_URL}{webhook_path}"
    return await tg_api(
        bot_token,
        "setWebhook",
        {
            "url": full_url,
            "allowed_updates": ["message", "chat_member", "chat_join_request", "callback_query"],
            "drop_pending_updates": False,
        },
    )


async def delete_bot_webhook(bot_token: str):
    if not bot_token:
        return {"ok": False}
    return await tg_api(bot_token, "deleteWebhook", {"drop_pending_updates": False})


def is_client_expired(c_doc: dict) -> bool:
    exp = c_doc.get("expires_at")
    if not isinstance(exp, datetime):
        return False
    if exp.tzinfo is None:
        exp = exp.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc) >= exp


def is_client_live(c_doc: dict | None) -> bool:
    if not c_doc:
        return False
    if c_doc.get("paused") or c_doc.get("active") is False:
        return False
    if is_client_expired(c_doc):
        return False
    return True


def purge_old_client_data(client_id: str, days: int = 30) -> int:
    if clicks_col is None or not client_id:
        return 0
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    res = clicks_col.delete_many({"client_id": client_id, "created_at": {"$lt": cutoff}})
    if events_col is not None:
        try:
            events_col.delete_many({"client_id": client_id, "created_at": {"$lt": cutoff}})
        except Exception:
            pass
    return int(res.deleted_count or 0)


async def enforce_expiry_lifecycle(c_doc: dict) -> dict:
    if not c_doc or clients_col is None:
        return c_doc
    if is_client_expired(c_doc) and not c_doc.get("paused"):
        now = datetime.now(timezone.utc)
        tok = decrypt_val(c_doc.get("bot_token_enc") or "")
        if tok:
            await delete_bot_webhook(tok)
        deleted_cnt = purge_old_client_data(c_doc["client_id"], days=30)
        clients_col.update_one(
            {"client_id": c_doc["client_id"]},
            {
                "$set": {
                    "paused": True,
                    "expired_handled_at": now,
                    "last_purged_count": deleted_cnt,
                    "updated_at": now,
                }
            },
        )
        c_doc["paused"] = True
        c_doc["last_purged_count"] = deleted_cnt
    return c_doc


def get_client(client_id: str) -> dict | None:
    if clients_col is None or not client_id:
        return None
    return clients_col.find_one({"client_id": client_id})


def miniapp_url_for(client_id: str, mode: str = "client") -> str:
    base = PUBLIC_BASE_URL or ""
    if mode == "master":
        return f"{base}/miniapp?mode=master&client_id=master"
    return f"{base}/miniapp?mode=client&client_id={client_id}"


def sha256_norm(val: str | None) -> str | None:
    if not val:
        return None
    clean = val.strip().lower()
    return hashlib.sha256(clean.encode("utf-8")).hexdigest() if clean else None


def inject_tracking_into_code(raw_code: str, client_id: str, pixel_id: str = "") -> str:
    track_url = f"{PUBLIC_BASE_URL}/api/track-click" if PUBLIC_BASE_URL else "/api/track-click"
    code = raw_code

    code = re.sub(
        r'(const\s+TRACK_API_URL\s*=\s*["\'])[^"\']*(["\'])',
        rf"\g<1>{track_url}\g<2>",
        code,
    )
    code = re.sub(
        r'(const\s+CLIENT_ID\s*=\s*["\'])[^"\']*(["\'])',
        rf"\g<1>{client_id}\g<2>",
        code,
    )
    code = re.sub(
        r'https?://[^"\'\s)]+/api/track-click',
        track_url,
        code,
    )

    if "/api/track-click" not in code:
        pixel_block = ""
        if pixel_id:
            pixel_block = f"""
  if (typeof window.fbq === "function") {{
    try {{ fbq("init", "{pixel_id}"); fbq("track", "PageView"); }} catch (e) {{}}
  }}"""

        snippet = f"""
<!-- SaaS Client Tracking ({client_id}) -->
<script>
(function() {{
  const TRACK_API_URL = "{track_url}";
  const CLIENT_ID = "{client_id}";{pixel_block}
  function getCookie(name) {{
    const m = document.cookie.match(new RegExp("(^| )" + name + "=([^;]+)"));
    return m ? decodeURIComponent(m[2]) : "";
  }}
  function sendTrack(evType) {{
    try {{
      const sp = new URLSearchParams(window.location.search);
      const fbclid = sp.get("fbclid") || "";
      const fbc = getCookie("_fbc") || (fbclid ? ("fb.1." + Date.now() + "." + fbclid) : "");
      const fbp = getCookie("_fbp") || "";
      let cid = sessionStorage.getItem("saas_cid_" + CLIENT_ID);
      if (!cid) {{
        cid = "trk_" + Date.now().toString(36) + "_" + Math.random().toString(36).slice(2, 7);
        sessionStorage.setItem("saas_cid_" + CLIENT_ID, cid);
      }}
      const body = JSON.stringify({{
        client_id: CLIENT_ID,
        event_type: evType,
        click_id: cid,
        fbclid: fbclid,
        fbc: fbc,
        fbp: fbp,
        source_url: window.location.href,
        user_agent: navigator.userAgent || ""
      }});
      if (navigator.sendBeacon) {{
        navigator.sendBeacon(TRACK_API_URL, new Blob([body], {{ type: "application/json" }}));
      }} else {{
        fetch(TRACK_API_URL, {{
          method: "POST",
          headers: {{ "Content-Type": "application/json" }},
          body: body,
          keepalive: true
        }}).catch(function() {{}});
      }}
    }} catch (e) {{}}
  }}
  window.addEventListener("DOMContentLoaded", function() {{ sendTrack("page_view"); }});
  document.addEventListener("click", function(e) {{
    const el = e.target && e.target.closest ? e.target.closest("a, button, [role='button']") : null;
    if (el) sendTrack("cta_click");
  }}, true);
}})();
</script>
"""
        if "</body>" in code:
            code = re.sub(r"</body>", snippet + "\n</body>", code, count=1, flags=re.IGNORECASE)
        else:
            code = code + "\n" + snippet

    return code


async def send_meta_capi_bg(client_doc: dict, click_doc: dict, tg_user_id: int | None, username: str | None):
    if clicks_col is None:
        return
    pixel_id = (client_doc.get("pixel_id") or "").strip()
    capi_token = decrypt_val(client_doc.get("capi_token_enc") or "").strip()
    test_code = (client_doc.get("test_event_code") or "").strip()
    if not pixel_id or not capi_token or http_client is None:
        return
    if click_doc.get("capi_sent"):
        return

    user_data: dict = {
        "client_ip_address": click_doc.get("ip_address") or "",
        "client_user_agent": click_doc.get("user_agent") or "",
    }
    if click_doc.get("fbc"):
        user_data["fbc"] = click_doc["fbc"]
    if click_doc.get("fbp"):
        user_data["fbp"] = click_doc["fbp"]
    if tg_user_id:
        h_uid = sha256_norm(str(tg_user_id))
        if h_uid:
            user_data["external_id"] = [h_uid]
    if username:
        h_un = sha256_norm(username)
        if h_un:
            user_data["fn"] = [h_un]

    payload: dict = {
        "data": [
            {
                "event_name": "Subscribe",
                "event_time": int(time.time()),
                "event_id": click_doc.get("event_id") or f"sub_{click_doc.get('click_id')}",
                "action_source": "website",
                "event_source_url": click_doc.get("source_url") or client_doc.get("landing_url") or PUBLIC_BASE_URL,
                "user_data": user_data,
                "custom_data": {
                    "currency": "INR",
                    "value": 0,
                    "client_id": client_doc["client_id"],
                    "click_id": click_doc.get("click_id", ""),
                    "channel_id": str(client_doc.get("channel_id") or ""),
                },
            }
        ]
    }
    if test_code:
        payload["test_event_code"] = test_code

    url = f"https://graph.facebook.com/v21.0/{pixel_id}/events"
    success = False
    data: dict = {}
    try:
        resp = await http_client.post(url, params={"access_token": capi_token}, json=payload)
        data = resp.json()
        success = resp.status_code == 200 and data.get("events_received", 0) >= 1
    except Exception as exc:
        data = {"error": str(exc)}

    now = datetime.now(timezone.utc)
    clicks_col.update_one(
        {"_id": click_doc["_id"]},
        {
            "$set": {
                "capi_sent": success,
                "capi_status": "sent" if success else "failed",
                "updated_at": now,
            }
        },
    )
    if events_col is not None:
        try:
            events_col.insert_one(
                {
                    "client_id": client_doc["client_id"],
                    "click_id": click_doc.get("click_id"),
                    "tg_user_id": tg_user_id,
                    "success": success,
                    "response": data,
                    "created_at": now,
                }
            )
        except Exception:
            pass


async def mark_joined_and_fire_capi(client_doc: dict, tg_user: dict, invite_url: str):
    if clicks_col is None or not is_client_live(client_doc):
        return
    client_id = client_doc["client_id"]
    now = datetime.now(timezone.utc)
    uid = int(tg_user.get("id") or 0) or None
    username = tg_user.get("username") or ""
    first_name = tg_user.get("first_name") or ""

    doc = None
    if invite_url:
        doc = clicks_col.find_one({"client_id": client_id, "invite_link": invite_url})
    if not doc and uid:
        doc = clicks_col.find_one({"client_id": client_id, "tg_user_id": uid}, sort=[("updated_at", -1)])
    if not doc:
        cutoff = now - timedelta(minutes=20)
        doc = clicks_col.find_one(
            {"client_id": client_id, "joined": False, "updated_at": {"$gte": cutoff}},
            sort=[("updated_at", -1)],
        )

    if not doc:
        cid = f"join_{uid or uuid.uuid4().hex[:8]}_{int(time.time())}"
        doc = {
            "client_id": client_id,
            "click_id": cid,
            "event_id": f"sub_{cid}",
            "created_at": now,
            "joined": False,
            "capi_sent": False,
        }
        res = clicks_col.insert_one(doc)
        doc["_id"] = res.inserted_id

    clicks_col.update_one(
        {"_id": doc["_id"]},
        {
            "$set": {
                "joined": True,
                "joined_at": doc.get("joined_at") or now,
                "tg_user_id": uid,
                "tg_username": username,
                "tg_first_name": first_name,
                "updated_at": now,
            }
        },
    )
    doc["joined"] = True
    doc["joined_at"] = doc.get("joined_at") or now

    asyncio.create_task(send_meta_capi_bg(client_doc, doc, uid, username or None))


async def handle_master_update(update: dict):
    msg = update.get("message")
    if not msg or not msg.get("text"):
        return
    text = msg["text"].strip()
    user = msg.get("from") or {}
    uid = int(user.get("id") or 0)
    chat_id = (msg.get("chat") or {}).get("id")

    if text.startswith("/start") or text.startswith("/panel") or text.startswith("/admin"):
        if MASTER_ADMIN_IDS and uid not in MASTER_ADMIN_IDS:
            return
        if PUBLIC_BASE_URL:
            prof = get_master_profile()
            await tg_api(
                MASTER_BOT_TOKEN,
                "sendMessage",
                {
                    "chat_id": chat_id,
                    "text": f"⚡ *{prof['name']}*\n\nManage clients, update landing page code, and handle 30-day renewals.",
                    "parse_mode": "Markdown",
                    "reply_markup": {
                        "inline_keyboard": [
                            [{"text": "🛠 Open Master SaaS Panel", "web_app": {"url": miniapp_url_for("master", "master")}}]
                        ]
                    },
                },
            )


async def handle_client_update(client_doc: dict, update: dict):
    client_doc = await enforce_expiry_lifecycle(client_doc)
    if not is_client_live(client_doc):
        return

    client_id = client_doc["client_id"]
    bot_token = decrypt_val(client_doc.get("bot_token_enc") or "")
    if not bot_token:
        return

    channel_id = int(client_doc.get("channel_id") or 0)
    admin_ids = set(client_doc.get("admin_ids") or []) | MASTER_ADMIN_IDS
    app_link = miniapp_url_for(client_id, "client")
    brand_name = client_doc.get("name") or client_id

    msg = update.get("message")
    if msg and msg.get("text"):
        text = msg["text"].strip()
        user = msg.get("from") or {}
        uid = int(user.get("id") or 0)
        chat_id = (msg.get("chat") or {}).get("id")

        if text.startswith("/start") or text.startswith("/stats"):
            if uid in admin_ids and PUBLIC_BASE_URL:
                await tg_api(
                    bot_token,
                    "sendMessage",
                    {
                        "chat_id": chat_id,
                        "text": f"📊 *{brand_name}* — Live Funnel Dashboard",
                        "parse_mode": "Markdown",
                        "reply_markup": {
                            "inline_keyboard": [
                                [{"text": "🚀 Open Client Dashboard", "web_app": {"url": app_link}}]
                            ]
                        },
                    },
                )
            else:
                parts = text.split(maxsplit=1)
                click_id = parts[1].strip() if len(parts) > 1 else f"bot_{uid}_{int(time.time())}"
                now = datetime.now(timezone.utc)
                invite_link = ""
                if channel_id:
                    inv = await tg_api(
                        bot_token,
                        "createChatInviteLink",
                        {"chat_id": channel_id, "name": f"trk:{click_id}"[:32], "member_limit": 1},
                    )
                    invite_link = (inv.get("result") or {}).get("invite_link", "")

                if clicks_col is not None:
                    clicks_col.update_one(
                        {"client_id": client_id, "click_id": click_id},
                        {
                            "$setOnInsert": {
                                "client_id": client_id,
                                "click_id": click_id,
                                "event_id": f"sub_{click_id}",
                                "created_at": now,
                                "joined": False,
                                "capi_sent": False,
                            },
                            "$set": {
                                "bot_started": True,
                                "tg_user_id": uid,
                                "tg_username": user.get("username") or "",
                                "tg_first_name": user.get("first_name") or "",
                                "invite_link": invite_link,
                                "updated_at": now,
                            },
                        },
                        upsert=True,
                    )

                if invite_link:
                    await tg_api(
                        bot_token,
                        "sendMessage",
                        {
                            "chat_id": chat_id,
                            "text": f"Welcome *{user.get('first_name') or 'Member'}*!\n\nTap below to join *{brand_name}*.",
                            "parse_mode": "Markdown",
                            "reply_markup": {
                                "inline_keyboard": [[{"text": "🔥 Join Channel", "url": invite_link}]]
                            },
                        },
                    )

    join_req = update.get("chat_join_request")
    if join_req and int((join_req.get("chat") or {}).get("id") or 0) == channel_id:
        tg_user = join_req.get("from") or {}
        uid = int(tg_user.get("id") or 0)
        if client_doc.get("auto_approve") and uid:
            await tg_api(bot_token, "approveChatJoinRequest", {"chat_id": channel_id, "user_id": uid})

        invite_url = ((join_req.get("invite_link") or {}).get("invite_link")) or ""
        await mark_joined_and_fire_capi(client_doc, tg_user, invite_url)

    cmu = update.get("chat_member")
    if cmu and int((cmu.get("chat") or {}).get("id") or 0) == channel_id:
        old_s = (cmu.get("old_chat_member") or {}).get("status")
        new_s = (cmu.get("new_chat_member") or {}).get("status")
        if old_s in ("left", "kicked", "restricted") and new_s in ("member", "administrator", "creator"):
            tg_user = (cmu.get("new_chat_member") or {}).get("user") or {}
            invite_url = ((cmu.get("invite_link") or {}).get("invite_link")) or ""
            await mark_joined_and_fire_capi(client_doc, tg_user, invite_url)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    http_client = httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=5.0))
    ensure_indexes()

    if MASTER_BOT_TOKEN and PUBLIC_BASE_URL:
        await set_bot_webhook(MASTER_BOT_TOKEN, "/tg-webhook/master")

    if clients_col is not None and PUBLIC_BASE_URL:
        for c in clients_col.find({}):
            c = await enforce_expiry_lifecycle(c)
            if is_client_live(c):
                tok = decrypt_val(c.get("bot_token_enc") or "")
                if tok:
                    await set_bot_webhook(tok, f"/tg-webhook/{c['client_id']}")

    yield

    if http_client:
        await http_client.aclose()


app = FastAPI(lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


class CreateClientPayload(BaseModel):
    name: str
    avatar_url: str = ""
    bot_token: str
    channel_id: int
    pixel_id: str = ""
    capi_token: str = ""
    test_event_code: str = ""
    admin_ids: list[int] = []
    landing_url: str = ""
    validity_days: int = 30
    auto_approve: bool = False


class UpdateClientPayload(BaseModel):
    client_id: str
    name: str | None = None
    avatar_url: str | None = None
    bot_token: str | None = None
    channel_id: int | None = None
    pixel_id: str | None = None
    capi_token: str | None = None
    test_event_code: str | None = None
    admin_ids: list[int] | None = None
    landing_url: str | None = None
    auto_approve: bool | None = None
    paused: bool | None = None


class ClientActionPayload(BaseModel):
    client_id: str
    days: int = 30


class UpdateCodePayload(BaseModel):
    client_id: str
    raw_code: str
    pixel_id: str | None = None


class ClickPayload(BaseModel):
    client_id: str
    event_type: str = "cta_click"
    click_id: str | None = None
    fbclid: str | None = ""
    fbc: str | None = ""
    fbp: str | None = ""
    source_url: str | None = ""
    user_agent: str | None = ""


class AutoApprovePayload(BaseModel):
    client_id: str
    enabled: bool


def serialize_client(c: dict) -> dict:
    now = datetime.now(timezone.utc)
    exp = c.get("expires_at")
    rem_sec = 0
    if isinstance(exp, datetime):
        if exp.tzinfo is None:
            exp = exp.replace(tzinfo=timezone.utc)
        rem_sec = max(0, int((exp - now).total_seconds()))
    return {
        "client_id": c["client_id"],
        "name": c.get("name") or c["client_id"],
        "avatar_url": sanitize_avatar(c.get("avatar_url")),
        "channel_id": c.get("channel_id") or 0,
        "pixel_id": c.get("pixel_id") or "",
        "test_event_code": c.get("test_event_code") or "",
        "admin_ids": c.get("admin_ids") or [],
        "landing_url": c.get("landing_url") or "",
        "auto_approve": bool(c.get("auto_approve")),
        "paused": bool(c.get("paused")),
        "is_live": is_client_live(c),
        "remaining_seconds": rem_sec,
        "expires_at": exp.isoformat() if isinstance(exp, datetime) else "",
        "miniapp_url": miniapp_url_for(c["client_id"], "client"),
    }


@app.post("/api/clients")
async def create_client(payload: CreateClientPayload):
    if clients_col is None:
        raise HTTPException(status_code=500, detail="Database not configured")

    slug_base = "".join(ch.lower() if ch.isalnum() else "_" for ch in payload.name.strip()).strip("_") or "client"
    client_id = f"{slug_base}_{uuid.uuid4().hex[:6]}"
    now = datetime.now(timezone.utc)
    days = max(1, int(payload.validity_days or 30))
    expires_at = now + timedelta(days=days)

    doc = {
        "client_id": client_id,
        "name": payload.name.strip(),
        "avatar_url": sanitize_avatar(payload.avatar_url),
        "bot_token_enc": encrypt_val(payload.bot_token.strip()),
        "channel_id": int(payload.channel_id),
        "pixel_id": payload.pixel_id.strip(),
        "capi_token_enc": encrypt_val(payload.capi_token.strip()),
        "test_event_code": payload.test_event_code.strip(),
        "admin_ids": [int(x) for x in payload.admin_ids],
        "landing_url": payload.landing_url.strip(),
        "auto_approve": bool(payload.auto_approve),
        "paused": False,
        "active": True,
        "created_at": now,
        "updated_at": now,
        "expires_at": expires_at,
    }
    clients_col.insert_one(doc)
    wh_res = await set_bot_webhook(payload.bot_token.strip(), f"/tg-webhook/{client_id}")

    return JSONResponse(
        content={
            "ok": True,
            "client_id": client_id,
            "miniapp_url": miniapp_url_for(client_id, "client"),
            "webhook_url": f"{PUBLIC_BASE_URL}/tg-webhook/{client_id}" if PUBLIC_BASE_URL else "",
            "webhook_set": bool(wh_res.get("ok")),
            "client": serialize_client(doc),
        },
        headers=NO_CACHE_HEADERS,
    )


@app.post("/api/clients/update")
async def update_client(payload: UpdateClientPayload):
    now = datetime.now(timezone.utc)
    if payload.client_id == "master":
        if meta_col is None:
            raise HTTPException(status_code=500, detail="Database not configured")
        cur = get_master_profile()
        new_name = payload.name.strip() if (payload.name is not None and payload.name.strip()) else cur["name"]
        new_avatar = sanitize_avatar(payload.avatar_url) if payload.avatar_url is not None else cur["avatar_url"]
        meta_col.update_one(
            {"key": "master_profile"},
            {"$set": {"key": "master_profile", "name": new_name, "avatar_url": new_avatar, "updated_at": now}},
            upsert=True,
        )
        return JSONResponse(
            content={"ok": True, "webhook_synced": False, "master_profile": get_master_profile()},
            headers=NO_CACHE_HEADERS,
        )

    if clients_col is None:
        raise HTTPException(status_code=500, detail="Database not configured")
    c_doc = clients_col.find_one({"client_id": payload.client_id})
    if not c_doc:
        raise HTTPException(status_code=404, detail="Client not found")

    old_token = decrypt_val(c_doc.get("bot_token_enc") or "")
    updates: dict = {"updated_at": now}
    token_changed = False
    new_token_plain = old_token

    if payload.name is not None and payload.name.strip():
        updates["name"] = payload.name.strip()
    if payload.avatar_url is not None:
        updates["avatar_url"] = sanitize_avatar(payload.avatar_url)
    if payload.channel_id is not None:
        updates["channel_id"] = int(payload.channel_id)
    if payload.pixel_id is not None:
        updates["pixel_id"] = payload.pixel_id.strip()
    if payload.capi_token is not None and payload.capi_token.strip():
        updates["capi_token_enc"] = encrypt_val(payload.capi_token.strip())
    if payload.test_event_code is not None:
        updates["test_event_code"] = payload.test_event_code.strip()
    if payload.admin_ids is not None:
        updates["admin_ids"] = [int(x) for x in payload.admin_ids]
    if payload.landing_url is not None:
        updates["landing_url"] = payload.landing_url.strip()
    if payload.auto_approve is not None:
        updates["auto_approve"] = bool(payload.auto_approve)
    if payload.paused is not None:
        updates["paused"] = bool(payload.paused)

    if payload.bot_token is not None and payload.bot_token.strip():
        clean_tok = payload.bot_token.strip()
        if clean_tok != old_token:
            updates["bot_token_enc"] = encrypt_val(clean_tok)
            token_changed = True
            new_token_plain = clean_tok

    clients_col.update_one({"client_id": payload.client_id}, {"$set": updates})
    updated_doc = clients_col.find_one({"client_id": payload.client_id}) or c_doc

    wh_synced = False
    if payload.paused is True:
        if new_token_plain:
            await delete_bot_webhook(new_token_plain)
    elif is_client_live(updated_doc) and (token_changed or payload.paused is False):
        if token_changed and old_token:
            await delete_bot_webhook(old_token)
        if new_token_plain:
            wh = await set_bot_webhook(new_token_plain, f"/tg-webhook/{payload.client_id}")
            wh_synced = bool(wh.get("ok"))

    return JSONResponse(
        content={"ok": True, "webhook_synced": wh_synced, "client": serialize_client(updated_doc)},
        headers=NO_CACHE_HEADERS,
    )


@app.post("/api/clients/renew")
async def renew_and_redeploy_client(payload: ClientActionPayload):
    if clients_col is None:
        raise HTTPException(status_code=500, detail="Database not configured")
    c_doc = clients_col.find_one({"client_id": payload.client_id})
    if not c_doc:
        raise HTTPException(status_code=404, detail="Client not found")

    now = datetime.now(timezone.utc)
    days = max(1, int(payload.days or 30))
    new_exp = now + timedelta(days=days)

    clients_col.update_one(
        {"client_id": payload.client_id},
        {"$set": {"paused": False, "active": True, "expires_at": new_exp, "renewed_at": now, "updated_at": now}},
    )
    updated_doc = clients_col.find_one({"client_id": payload.client_id}) or c_doc
    tok = decrypt_val(updated_doc.get("bot_token_enc") or "")
    wh_res = await set_bot_webhook(tok, f"/tg-webhook/{payload.client_id}") if tok else {"ok": False}

    return JSONResponse(
        content={
            "ok": True,
            "webhook_set": bool(wh_res.get("ok")),
            "client": serialize_client(updated_doc),
        },
        headers=NO_CACHE_HEADERS,
    )


@app.post("/api/clients/clean-old-data")
async def clean_old_data_endpoint(payload: ClientActionPayload):
    deleted = purge_old_client_data(payload.client_id, days=max(1, int(payload.days or 30)))
    return JSONResponse(
        content={"ok": True, "deleted_count": deleted, "client_id": payload.client_id},
        headers=NO_CACHE_HEADERS,
    )


@app.post("/api/update-landing-code")
async def update_landing_code(payload: UpdateCodePayload):
    c_doc = clients_col.find_one({"client_id": payload.client_id}) if clients_col is not None else None
    px = (payload.pixel_id or (c_doc.get("pixel_id") if c_doc else "") or "").strip()
    updated_code = inject_tracking_into_code(payload.raw_code, payload.client_id, px)
    return JSONResponse(
        content={
            "ok": True,
            "client_id": payload.client_id,
            "track_url": f"{PUBLIC_BASE_URL}/api/track-click" if PUBLIC_BASE_URL else "/api/track-click",
            "updated_code": updated_code,
        },
        headers=NO_CACHE_HEADERS,
    )


@app.get("/api/clients")
async def list_clients(tg_user_id: int | None = None):
    master_prof = get_master_profile()
    if clients_col is None:
        return JSONResponse(
            content={"clients": [], "is_master_admin": True, "master_profile": master_prof},
            headers=NO_CACHE_HEADERS,
        )

    is_master_admin = (not MASTER_ADMIN_IDS) or (tg_user_id in MASTER_ADMIN_IDS if tg_user_id is not None else True)
    query: dict = {}
    if not is_master_admin and tg_user_id is not None:
        query["admin_ids"] = tg_user_id

    rows = []
    for c in clients_col.find(query).sort("created_at", -1):
        c = await enforce_expiry_lifecycle(c)
        rows.append(serialize_client(c))

    return JSONResponse(
        content={"clients": rows, "is_master_admin": is_master_admin, "master_profile": master_prof},
        headers=NO_CACHE_HEADERS,
    )


@app.post("/tg-webhook/master")
async def master_webhook(request: Request):
    update = await request.json()
    asyncio.create_task(handle_master_update(update))
    return JSONResponse(content={"ok": True}, headers=NO_CACHE_HEADERS)


@app.post("/tg-webhook/{client_id}")
async def client_webhook(client_id: str, request: Request):
    c_doc = get_client(client_id)
    if not c_doc:
        raise HTTPException(status_code=404, detail="Client not found")
    update = await request.json()
    asyncio.create_task(handle_client_update(c_doc, update))
    return JSONResponse(content={"ok": True}, headers=NO_CACHE_HEADERS)


@app.post("/api/track-click")
async def track_click(payload: ClickPayload, request: Request):
    if payload.client_id == "master" or clicks_col is None:
        return JSONResponse(content={"ok": True, "ignored": True}, headers=NO_CACHE_HEADERS)

    c_doc = get_client(payload.client_id)
    if not c_doc:
        return JSONResponse(content={"ok": False, "error": "client_not_found"}, status_code=404, headers=NO_CACHE_HEADERS)

    c_doc = await enforce_expiry_lifecycle(c_doc)
    if not is_client_live(c_doc):
        return JSONResponse(content={"ok": False, "error": "client_inactive_or_expired"}, status_code=403, headers=NO_CACHE_HEADERS)

    ua = (payload.user_agent or request.headers.get("user-agent") or "").lower()
    if any(b in ua for b in ("facebookexternalhit", "facebot", "bot", "crawler", "spider", "headless")):
        return JSONResponse(content={"ok": True, "filtered": True}, headers=NO_CACHE_HEADERS)

    ip_addr = request.headers.get("x-forwarded-for", "").split(",")[0].strip() or (
        request.client.host if request.client else ""
    )
    click_id = payload.click_id or f"trk_{uuid.uuid4().hex[:12]}"
    now = datetime.now(timezone.utc)

    clicks_col.update_one(
        {"client_id": payload.client_id, "click_id": click_id},
        {
            "$setOnInsert": {
                "client_id": payload.client_id,
                "click_id": click_id,
                "event_id": f"sub_{click_id}",
                "created_at": now,
                "joined": False,
                "capi_sent": False,
            },
            "$set": {
                "last_event": payload.event_type,
                "fbclid": payload.fbclid or "",
                "fbc": payload.fbc or "",
                "fbp": payload.fbp or "",
                "source_url": payload.source_url or "",
                "user_agent": payload.user_agent or "",
                "ip_address": ip_addr,
                "updated_at": now,
            },
        },
        upsert=True,
    )
    return JSONResponse(content={"ok": True, "click_id": click_id}, headers=NO_CACHE_HEADERS)


@app.get("/api/stats")
async def api_stats(client_id: str, date: str | None = None):
    if client_id == "master":
        return JSONResponse(content={"ok": False, "error": "master_has_no_funnel_stats"}, headers=NO_CACHE_HEADERS)

    c_doc = clients_col.find_one({"client_id": client_id}) if clients_col is not None else None
    if not c_doc:
        raise HTTPException(status_code=404, detail="Client not found")

    c_doc = await enforce_expiry_lifecycle(c_doc)
    info = serialize_client(c_doc)

    click_filter: dict = {"client_id": client_id}
    join_filter: dict = {"client_id": client_id, "joined": True}
    capi_filter: dict = {"client_id": client_id, "capi_sent": True}

    if date:
        try:
            day = datetime.strptime(date.strip(), "%Y-%m-%d").date()
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD.")
        start_utc = datetime(day.year, day.month, day.day, 0, 0, 0, tzinfo=IST).astimezone(timezone.utc)
        end_utc = start_utc + timedelta(days=1)
        click_filter["created_at"] = {"$gte": start_utc, "$lt": end_utc}
        join_filter = {
            "client_id": client_id,
            "joined": True,
            "$or": [
                {"joined_at": {"$gte": start_utc, "$lt": end_utc}},
                {"joined_at": {"$exists": False}, "created_at": {"$gte": start_utc, "$lt": end_utc}},
                {"joined_at": None, "created_at": {"$gte": start_utc, "$lt": end_utc}},
            ],
        }
        capi_filter = {
            "client_id": client_id,
            "capi_sent": True,
            "$or": [
                {"joined_at": {"$gte": start_utc, "$lt": end_utc}},
                {"joined_at": {"$exists": False}, "created_at": {"$gte": start_utc, "$lt": end_utc}},
                {"joined_at": None, "created_at": {"$gte": start_utc, "$lt": end_utc}},
            ],
        }

    total_clicks = clicks_col.count_documents(click_filter) if clicks_col is not None else 0
    bot_starts = clicks_col.count_documents({**click_filter, "bot_started": True}) if clicks_col is not None else 0
    real_joins = clicks_col.count_documents(join_filter) if clicks_col is not None else 0
    capi_sent = clicks_col.count_documents(capi_filter) if clicks_col is not None else 0
    rate = round((real_joins / total_clicks) * 100, 1) if total_clicks > 0 else 0.0

    recent = []
    if clicks_col is not None:
        cursor = (
            clicks_col.find(
                {"client_id": client_id},
                {
                    "_id": 0,
                    "click_id": 1,
                    "tg_username": 1,
                    "tg_first_name": 1,
                    "bot_started": 1,
                    "joined": 1,
                    "capi_sent": 1,
                    "joined_at": 1,
                    "created_at": 1,
                    "updated_at": 1,
                },
            )
            .sort("updated_at", -1)
            .limit(20)
        )
        for r in cursor:
            dt = r.get("joined_at") or r.get("created_at") or r.get("updated_at")
            if isinstance(dt, datetime):
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                r["time_label"] = dt.astimezone(IST).strftime("%d %b • %I:%M %p")
            else:
                r["time_label"] = ""
            for k in ("joined_at", "created_at", "updated_at"):
                r.pop(k, None)
            recent.append(r)

    return JSONResponse(
        content={
            **info,
            "total_clicks": total_clicks,
            "bot_starts": bot_starts,
            "real_joins": real_joins,
            "capi_sent": capi_sent,
            "join_rate": rate,
            "server_ts": int(time.time() * 1000),
            "recent": recent,
        },
        headers=NO_CACHE_HEADERS,
    )


@app.post("/api/auto-approve")
async def api_auto_approve(payload: AutoApprovePayload):
    if clients_col is not None and payload.client_id != "master":
        clients_col.update_one(
            {"client_id": payload.client_id},
            {"$set": {"auto_approve": bool(payload.enabled), "updated_at": datetime.now(timezone.utc)}},
        )
    return JSONResponse(content={"ok": True, "auto_approve": bool(payload.enabled)}, headers=NO_CACHE_HEADERS)


@app.get("/miniapp", response_class=HTMLResponse)
async def serve_miniapp():
    if not MINIAPP_FILE.exists():
        return HTMLResponse("<h3>miniapp.html not found</h3>", status_code=404, headers=NO_CACHE_HEADERS)
    return HTMLResponse(MINIAPP_FILE.read_text(encoding="utf-8"), headers=NO_CACHE_HEADERS)


@app.get("/")
@app.head("/")
async def root_keepalive():
    return JSONResponse(content={"status": "alive", "ts": int(time.time() * 1000)}, headers=NO_CACHE_HEADERS)


@app.get("/health")
@app.head("/health")
async def health():
    return Response(status_code=200, content="OK", media_type="text/plain", headers=NO_CACHE_HEADERS)
