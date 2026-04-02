from __future__ import annotations

import uuid
from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator


class ClickEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    session_id: str
    user_id: Optional[str] = None  # nullable — anonymous sessions
    timestamp: str  # ISO8601
    page: str
    page_category: str
    referrer: str
    device: Literal["mobile", "desktop", "tablet"]
    user_agent: str
    time_on_page_ms: int = Field(ge=0)
    scroll_depth_pct: float = Field(ge=0.0, le=1.0)
    event_type: Literal["pageview", "click", "add_to_cart", "search"]

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, v: str) -> str:
        datetime.fromisoformat(v)  # raises ValueError if invalid
        return v

    @field_validator("session_id", "event_id")
    @classmethod
    def validate_uuid(cls, v: str) -> str:
        uuid.UUID(v)  # raises ValueError if not a valid UUID
        return v

    def to_json(self) -> str:
        return self.model_dump_json()
