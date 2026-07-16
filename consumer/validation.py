"""Business-rule validation on top of Avro schema validation.

Avro/Schema Registry guarantees *structural* correctness (right fields,
right types) — it does not guarantee the message makes business sense
(e.g. a `skin_analysis` event with no skin_type at all). This module
enforces those rules, so the consumer can reject a structurally valid but
semantically invalid message.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, ValidationError, field_validator

EVENT_TYPES = {"skin_analysis", "product_view", "recommendation_feedback"}
SKIN_TYPES = {"oily", "dry", "combination", "normal", "sensitive"}
CONCERNS = {"acne", "wrinkles", "dark_spots", "redness", "dryness", "large_pores"}
PRODUCT_CATEGORIES = {"moisturizer", "cleanser", "serum", "sunscreen", "toner", "mask"}


class BeautyEventModel(BaseModel):
    event_id: str
    user_id: str
    event_type: Literal["skin_analysis", "product_view", "recommendation_feedback"]
    skin_type: Optional[str] = None
    concern: Optional[str] = None
    product_category: Optional[str] = None
    product_id: Optional[str] = None
    feedback_rating: Optional[int] = None
    timestamp: str

    @field_validator("timestamp")
    @classmethod
    def timestamp_must_be_iso8601(cls, value: str) -> str:
        try:
            datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"timestamp is not valid ISO-8601: {value!r}") from exc
        return value

    @field_validator("feedback_rating")
    @classmethod
    def rating_in_range(cls, value: Optional[int]) -> Optional[int]:
        if value is not None and not (1 <= value <= 5):
            raise ValueError(f"feedback_rating must be between 1 and 5, got {value}")
        return value


def validate_business_rules(event: dict) -> list[str]:
    """Returns a list of human-readable rule violations; empty list = valid."""
    errors: list[str] = []

    try:
        BeautyEventModel(**event)
    except ValidationError as exc:
        errors.extend(f"{e['loc']}: {e['msg']}" for e in exc.errors())
        return errors

    event_type = event.get("event_type")
    if event_type == "skin_analysis" and not (event.get("skin_type") and event.get("concern")):
        errors.append("skin_analysis events require both skin_type and concern")
    if event_type == "product_view" and not (event.get("product_category") and event.get("product_id")):
        errors.append("product_view events require both product_category and product_id")
    if event_type == "recommendation_feedback" and not (
        event.get("product_id") and event.get("feedback_rating") is not None
    ):
        errors.append("recommendation_feedback events require product_id and feedback_rating")

    return errors
