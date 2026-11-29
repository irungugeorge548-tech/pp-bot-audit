"""guards.py - shared protection helpers for both engines."""

import json
import os
from datetime import datetime, timedelta


def load_news(path="news_calendar.json"):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return []


def news_block_reason(events, asset, now=None):
    """Return a reason string if the asset's currency is inside a news
    window right now, else None. Times are LOCAL (laptop) time; edit
    news_calendar.json for exact dates of irregular events."""
    if not events:
        return None
    now = now or datetime.now()
    base = asset.replace("_otc", "").replace("_OTC", "")
    cur = base[:3].upper()
    wd = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][now.weekday()]
    for ev in events:
        try:
            days = ev.get("days") or []
            if days and wd not in days:
                continue
            hh, mm = [int(x) for x in str(ev.get("time", "0:0")).split(":")[:2]]
            t = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            before = int(ev.get("before", 10))
            after = int(ev.get("after", 5))
            if t - timedelta(minutes=before) <= now <= t + timedelta(after):
                curs = [c.upper() for c in (ev.get("currencies") or [])]
                if not curs or cur in curs:
                    return f"{ev.get('name', 'news')} ({cur})"
        except Exception:
            continue
    return None
