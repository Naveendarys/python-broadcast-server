"""Wire protocol: every frame is one JSON object with a "type" field."""
import json
import re

MAX_TEXT = 2000
NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


class ProtocolError(ValueError):
    pass


def encode(type_: str, **fields) -> str:
    return json.dumps({"type": type_, **fields}, separators=(",", ":"))


def _name(data: dict, key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not NAME_RE.match(value):
        raise ProtocolError(f"'{key}' must be 1-32 letters, digits, _ or -")
    return value


def _text(data: dict) -> str:
    value = data.get("text")
    if not isinstance(value, str) or not value.strip():
        raise ProtocolError("'text' must be a non empty string")
    if len(value) > MAX_TEXT:
        raise ProtocolError(f"'text' is longer than {MAX_TEXT} characters")
    return value


def parse_client_frame(raw) -> dict:
    """Validates an incoming frame and returns only the known fields."""
    if not isinstance(raw, str):
        raise ProtocolError("binary frames are not supported")
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, RecursionError):
        raise ProtocolError("frame is not valid JSON") from None
    if not isinstance(data, dict):
        raise ProtocolError("frame must be a JSON object")
    kind = data.get("type")
    if kind == "msg":
        return {"type": kind, "text": _text(data)}
    if kind == "dm":
        return {"type": kind, "to": _name(data, "to"), "text": _text(data)}
    if kind == "join":
        return {"type": kind, "room": _name(data, "room")}
    if kind == "who":
        return {"type": kind}
    raise ProtocolError("unknown frame type")
