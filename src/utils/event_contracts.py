from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


EventType = Literal["user_click", "cart_event", "order", "payment", "inventory_event"]


@dataclass(frozen=True)
class TopicConfig:
    event_type: EventType
    topic: str


TOPICS: dict[EventType, str] = {
    "user_click": "user_clicks",
    "cart_event": "cart_events",
    "order": "orders",
    "payment": "payments",
    "inventory_event": "inventory_events",
}


CATEGORIES = [
    "electronics",
    "fashion",
    "home",
    "grocery",
    "beauty",
    "sports",
]


CITIES = [
    "Bengaluru",
    "Hyderabad",
    "Chennai",
    "Mumbai",
    "Pune",
    "Delhi",
    "Kolkata",
]


CUSTOMER_SEGMENTS = ["new", "returning", "premium"]
