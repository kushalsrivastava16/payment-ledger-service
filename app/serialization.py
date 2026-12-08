"""Convert DB values (UUID, datetime, Decimal) into JSON-friendly values."""
from datetime import datetime
from decimal import Decimal
from uuid import UUID


def to_json(value):
    if isinstance(value, dict):
        return {key: to_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [to_json(item) for item in value]
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value)
    return value
