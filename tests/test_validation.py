"""Unit tests for the consumer's business-rule validation (Deliverable 1)."""

import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))

from consumer.validation import validate_business_rules  # noqa: E402


def _base_event(**overrides) -> dict:
    event = {
        "event_id": "evt-1",
        "user_id": "user_0001",
        "event_type": "skin_analysis",
        "skin_type": "dry",
        "concern": "acne",
        "product_category": None,
        "product_id": None,
        "feedback_rating": None,
        "timestamp": "2026-01-01T00:00:00+00:00",
    }
    event.update(overrides)
    return event


def test_valid_skin_analysis_event_passes():
    errors = validate_business_rules(_base_event())
    assert errors == []


def test_skin_analysis_missing_concern_is_rejected():
    event = _base_event(concern=None)
    errors = validate_business_rules(event)
    assert any("skin_analysis" in e for e in errors)


def test_product_view_requires_category_and_id():
    event = _base_event(
        event_type="product_view",
        skin_type=None,
        concern=None,
        product_category=None,
        product_id=None,
    )
    errors = validate_business_rules(event)
    assert any("product_view" in e for e in errors)


def test_recommendation_feedback_rating_out_of_range_is_rejected():
    event = _base_event(
        event_type="recommendation_feedback",
        skin_type=None,
        concern=None,
        product_id="prod_0001",
        feedback_rating=9,
    )
    errors = validate_business_rules(event)
    assert len(errors) > 0


def test_invalid_timestamp_is_rejected():
    event = _base_event(timestamp="not-a-timestamp")
    errors = validate_business_rules(event)
    assert len(errors) > 0


def test_valid_recommendation_feedback_passes():
    event = _base_event(
        event_type="recommendation_feedback",
        skin_type=None,
        concern=None,
        product_id="prod_0001",
        feedback_rating=4,
    )
    errors = validate_business_rules(event)
    assert errors == []
