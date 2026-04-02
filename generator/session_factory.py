from __future__ import annotations

import random
import uuid
from datetime import datetime, timezone
from typing import Iterator

import numpy as np
from faker import Faker

from schemas import ClickEvent

fake = Faker()

PAGES_BY_CATEGORY: dict[str, list[str]] = {
    "electronics":  ["/category/electronics/laptop", "/category/electronics/phone",
                     "/category/electronics/tablet", "/category/electronics/headphones"],
    "clothing":     ["/category/clothing/shirts", "/category/clothing/pants",
                     "/category/clothing/shoes", "/category/clothing/jackets"],
    "home":         ["/category/home/furniture", "/category/home/kitchen",
                     "/category/home/decor", "/category/home/lighting"],
    "sports":       ["/category/sports/fitness", "/category/sports/outdoor",
                     "/category/sports/cycling", "/category/sports/running"],
    "books":        ["/category/books/fiction", "/category/books/nonfiction",
                     "/category/books/tech", "/category/books/science"],
}

ALL_CATEGORIES = list(PAGES_BY_CATEGORY.keys())

DEVICES = ["mobile", "desktop", "tablet"]
DEVICE_WEIGHTS = [0.55, 0.35, 0.10]

EVENT_TYPE_SEQUENCE = {
    "pageview":    ["pageview", "click", "search"],
    "click":       ["pageview", "click", "add_to_cart"],
    "search":      ["pageview", "search"],
    "add_to_cart": ["pageview", "add_to_cart"],
}


def _sample_time_on_page_ms() -> int:
    """Lognormal distribution centered around ~5s, capped at 5 minutes."""
    ms = int(np.random.lognormal(mean=8.0, sigma=1.2))
    return max(500, min(ms, 300_000))


def _sample_scroll_depth() -> float:
    """Beta distribution — most users scroll partially, few reach the bottom."""
    return float(np.random.beta(a=2.0, b=3.0))


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class SessionFactory:
    """Simulates the lifecycle of a single user session."""

    def __init__(self, session_id: str | None = None, is_bot: bool = False):
        self.session_id = session_id or str(uuid.uuid4())
        self.user_id = str(uuid.uuid4()) if random.random() > 0.3 else None  # 30% anon
        self.device: str = random.choices(DEVICES, weights=DEVICE_WEIGHTS)[0]
        self.user_agent: str = fake.user_agent()
        self.is_bot = is_bot

        # Bot sessions: fixed category, machine-like behavior
        self.primary_category = random.choice(ALL_CATEGORIES)
        self._event_count = 0

    def _next_event_type(self) -> str:
        if self._event_count == 0:
            return "pageview"  # sessions always start with a pageview
        prev = self._last_event_type
        candidates = EVENT_TYPE_SEQUENCE.get(prev, ["pageview"])
        return random.choice(candidates)

    def generate_events(self, n: int) -> Iterator[ClickEvent]:
        """Yield n events for this session."""
        self._last_event_type = "pageview"
        referrer = "/home"

        for _ in range(n):
            event_type = self._next_event_type()
            category = self.primary_category if random.random() > 0.25 else random.choice(ALL_CATEGORIES)
            page = random.choice(PAGES_BY_CATEGORY[category])

            if self.is_bot:
                # Bots: very short time on page, no scroll, high event rate
                time_ms = random.randint(50, 300)
                scroll = round(random.uniform(0.0, 0.05), 3)
            else:
                time_ms = _sample_time_on_page_ms()
                scroll = round(_sample_scroll_depth(), 3)

            event = ClickEvent(
                session_id=self.session_id,
                user_id=self.user_id,
                timestamp=_now_iso(),
                page=page,
                page_category=category,
                referrer=referrer,
                device=self.device,
                user_agent=self.user_agent,
                time_on_page_ms=time_ms,
                scroll_depth_pct=scroll,
                event_type=event_type,
            )

            referrer = page
            self._last_event_type = event_type
            self._event_count += 1
            yield event
