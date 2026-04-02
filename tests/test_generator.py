"""Tests for event schema validation and session lifecycle."""

import json
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "generator"))

from pydantic import ValidationError
from schemas import ClickEvent
from session_factory import SessionFactory


# ---------------------------------------------------------------------------
# Schema validation tests
# ---------------------------------------------------------------------------

class TestClickEventSchema:
    def _valid_payload(self, **overrides) -> dict:
        base = {
            "session_id": str(uuid.uuid4()),
            "user_id": str(uuid.uuid4()),
            "timestamp": "2024-01-15T10:30:00+00:00",
            "page": "/category/electronics/laptop",
            "page_category": "electronics",
            "referrer": "/home",
            "device": "desktop",
            "user_agent": "Mozilla/5.0",
            "time_on_page_ms": 3200,
            "scroll_depth_pct": 0.72,
            "event_type": "pageview",
        }
        base.update(overrides)
        return base

    def test_valid_event_accepted(self):
        event = ClickEvent(**self._valid_payload())
        assert event.session_id is not None
        assert event.event_id is not None  # auto-generated

    def test_anonymous_user_accepted(self):
        event = ClickEvent(**self._valid_payload(user_id=None))
        assert event.user_id is None

    def test_invalid_device_rejected(self):
        with pytest.raises(ValidationError):
            ClickEvent(**self._valid_payload(device="smartwatch"))

    def test_invalid_event_type_rejected(self):
        with pytest.raises(ValidationError):
            ClickEvent(**self._valid_payload(event_type="hover"))

    def test_negative_time_on_page_rejected(self):
        with pytest.raises(ValidationError):
            ClickEvent(**self._valid_payload(time_on_page_ms=-1))

    def test_scroll_depth_out_of_range_rejected(self):
        with pytest.raises(ValidationError):
            ClickEvent(**self._valid_payload(scroll_depth_pct=1.5))

    def test_invalid_timestamp_rejected(self):
        with pytest.raises(ValidationError):
            ClickEvent(**self._valid_payload(timestamp="not-a-date"))

    def test_invalid_uuid_session_id_rejected(self):
        with pytest.raises(ValidationError):
            ClickEvent(**self._valid_payload(session_id="not-a-uuid"))

    def test_to_json_roundtrip(self):
        payload = self._valid_payload()
        event = ClickEvent(**payload)
        serialized = event.to_json()
        data = json.loads(serialized)
        assert data["session_id"] == payload["session_id"]
        assert data["event_type"] == "pageview"

    @pytest.mark.parametrize("event_type", ["pageview", "click", "add_to_cart", "search"])
    def test_all_valid_event_types(self, event_type):
        event = ClickEvent(**self._valid_payload(event_type=event_type))
        assert event.event_type == event_type

    @pytest.mark.parametrize("device", ["mobile", "desktop", "tablet"])
    def test_all_valid_devices(self, device):
        event = ClickEvent(**self._valid_payload(device=device))
        assert event.device == device


# ---------------------------------------------------------------------------
# Session lifecycle tests
# ---------------------------------------------------------------------------

class TestSessionFactory:
    def test_session_first_event_is_pageview(self):
        factory = SessionFactory()
        events = list(factory.generate_events(1))
        assert events[0].event_type == "pageview"

    def test_session_id_consistent_across_events(self):
        factory = SessionFactory()
        events = list(factory.generate_events(5))
        session_ids = {e.session_id for e in events}
        assert len(session_ids) == 1

    def test_custom_session_id_used(self):
        sid = str(uuid.uuid4())
        factory = SessionFactory(session_id=sid)
        events = list(factory.generate_events(3))
        assert all(e.session_id == sid for e in events)

    def test_generates_requested_count(self):
        factory = SessionFactory()
        events = list(factory.generate_events(10))
        assert len(events) == 10

    def test_bot_session_low_time_on_page(self):
        factory = SessionFactory(is_bot=True)
        events = list(factory.generate_events(20))
        avg_time = sum(e.time_on_page_ms for e in events) / len(events)
        assert avg_time < 500  # bots spend very little time on page

    def test_bot_session_low_scroll_depth(self):
        factory = SessionFactory(is_bot=True)
        events = list(factory.generate_events(20))
        avg_scroll = sum(e.scroll_depth_pct for e in events) / len(events)
        assert avg_scroll < 0.1

    def test_human_session_realistic_time_on_page(self):
        factory = SessionFactory(is_bot=False)
        events = list(factory.generate_events(30))
        avg_time = sum(e.time_on_page_ms for e in events) / len(events)
        assert avg_time > 500  # humans spend meaningful time on page

    def test_all_events_have_valid_schema(self):
        factory = SessionFactory()
        for event in factory.generate_events(15):
            # Pydantic already validated on construction; just check key fields
            assert event.event_type in ("pageview", "click", "add_to_cart", "search")
            assert event.device in ("mobile", "desktop", "tablet")
            assert 0.0 <= event.scroll_depth_pct <= 1.0
            assert event.time_on_page_ms >= 0
