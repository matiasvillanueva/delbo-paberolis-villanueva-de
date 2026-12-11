"""Identificador de la corrida. Lo usan Bronze, Silver y Gold."""

from datetime import datetime, timezone


def resolve_batch_id(value: str) -> str:
    """Lote de la corrida: el que llega por parámetro o, si viene vacío, el timestamp UTC actual."""
    return value.strip() or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
