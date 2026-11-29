"""
telegram_notifier.py - pp <-> Telegram link. Fire-and-forget: a Telegram
outage can never slow or break trading.

Token source: the file named in config telegram.token_file (default
telegram_token.txt), falling back to config telegram.token.
Chat id: auto-discovered via getUpdates (any message you have sent the
bot) and cached in telegram.chat_file. If not found yet, the worker
waits and tells the console what to do.
"""

import asyncio
import json
import os
import urllib.parse
import urllib.request

_cfg = {}
_queue = None
_worker_task = None
_chat_id = None
_ready = False


def configure(cfg):
    _cfg.update(cfg or {})


def enabled():
    return bool(_cfg.get("enabled", True))


def _load_token():
    tf = _cfg.get("token_file", "telegram_token.txt")
    if tf and os.path.exists(tf):
        t = open(tf, "r", encoding="utf-8").read().strip()
        if t:
            return t
    return (_cfg.get("token", "") or "").strip()


def _api(method, params=None):
    token = _load_token()
    if not token:
        return None
    url = f"https://api.telegram.org/bot{token}/{method}"
    data = None
    if params:
        data = urllib.parse.urlencode(params).encode()
    req = urllib.request.Request(url, data=data)
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read().decode("utf-8", "ignore"))
    except Exception:
        return None


def _chat_file():
    return _cfg.get("chat_file", "telegram_chat.txt")


def _discover_chat():
    global _chat_id
    if _chat_id:
        return True
    cf = _chat_file()
    if os.path.exists(cf):
        try:
            _chat_id = int(open(cf, "r", encoding="utf-8").read().strip())
            if _chat_id:
                return True
        except Exception:
            pass
    res = _api("getUpdates")
    if res and res.get("ok"):
        for u in res.get("result", []):
            msg = u.get("message") or u.get("edited_message") or {}
            chat = msg.get("chat") or {}
            if chat.get("id") is not None:
                _chat_id = chat["id"]
                try:
                    open(cf, "w", encoding="utf-8").write(str(_chat_id))
                except Exception:
                    pass
                return True
    return False


def _send(text):
    return _api("sendMessage", {"chat_id": _chat_id, "text": text})


async def _worker():
    global _ready
    while True:
        text = await _queue.get()
        try:
            if not _ready:
                while enabled() and not _discover_chat():
                    print("[telegram] chat not found yet - open your bot "
                          "(@irungugeorgepocketoptionbot), send any message",
                          flush=True)
                    await asyncio.sleep(20)
                _ready = True
                await asyncio.to_thread(
                    _send, "pp engine: telegram link established")
                await asyncio.sleep(1.1)
            await asyncio.to_thread(_send, text)
            await asyncio.sleep(1.1)          # rate courtesy
        except Exception:
            pass
        finally:
            _queue.task_done()


_poll_task = None
_cmd_handlers = {}
_pending_question = None


def register_command(cmd, fn):
    _cmd_handlers[cmd.lower()] = fn


async def _poller():
    """getUpdates loop: answers the owner's commands and pending
    questions (e.g. the QX email-code relay). Ignores everyone else."""
    global _pending_question
    offset = None
    while True:
        await asyncio.sleep(4)
        try:
            params = {"timeout": 0}
            if offset:
                params["offset"] = offset
            res = await asyncio.to_thread(_api, "getUpdates", params)
        except Exception:
            continue
        if not res or not res.get("ok"):
            continue
        for u in res.get("result", []):
            try:
                offset = u["update_id"] + 1
                msg = u.get("message") or {}
                chat = msg.get("chat") or {}
                text = (msg.get("text") or "").strip()
                if _chat_id and chat.get("id") != _chat_id:
                    continue
                if not text:
                    continue
                if _pending_question is not None:
                    pq = _pending_question
                    if pq["validator"](text):
                        _pending_question = None
                        if not pq["future"].done():
                            pq["future"].set_result(text)
                    else:
                        await asyncio.to_thread(
                            _send, f"That doesn't look right ({pq['hint']}). "
                                   "Try again.")
                    continue
                if text.startswith("/"):
                    fn = _cmd_handlers.get(text[1:].split()[0].lower())
                    if fn:
                        try:
                            out = fn()
                            if out:
                                await asyncio.to_thread(_send, out)
                        except Exception:
                            pass
            except Exception:
                continue


def start_commands():
    global _poll_task
    if _poll_task is None:
        _poll_task = asyncio.create_task(_poller())
        print("[telegram] commands armed: /stop /start /status /report",
              flush=True)


def ask_owner(prompt, validator=lambda t: True, hint=""):
    """Ask the owner a question on Telegram; returns a Future with the
    first valid reply. Used by the QX email-code relay."""
    global _pending_question
    fut = asyncio.get_event_loop().create_future()
    _pending_question = {"validator": validator, "hint": hint,
                         "future": fut}
    notify(prompt)
    return fut


def start():
    global _queue, _worker_task
    if not enabled():
        print("[telegram] disabled in config", flush=True)
        return
    if _load_token() is None or _load_token() == "":
        print("[telegram] NO TOKEN - put it in telegram_token.txt or "
              "config telegram.token; running silent", flush=True)
        return
    if _queue is None:
        _queue = asyncio.Queue(maxsize=100)
        _worker_task = asyncio.create_task(_worker())
        start_commands()


def notify(text):
    if _queue is None:
        return
    try:
        _queue.put_nowait(text)
    except asyncio.QueueFull:
        pass


def send_test():
    """Blocking helper for test_telegram.py."""
    if not _discover_chat():
        return False, ("chat not found - open your bot in Telegram, send "
                       "any message, run again")
    res = _send("pp test: telegram link OK")
    if res and res.get("ok"):
        return True, "sent"
    return False, f"telegram error: {res}"
