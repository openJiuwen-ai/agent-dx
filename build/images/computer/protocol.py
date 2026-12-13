"""Bounded, display-independent desktop v1 request validation."""

import hashlib
import json
import re
from collections import OrderedDict

SCREEN = (1280, 800)
MAX_AGE = 30
BUTTONS = {"left": 1, "middle": 2, "right": 3}
KEY = re.compile(r"(?:(?:ctrl|alt|shift|super)\+){0,4}[a-zA-Z0-9_]{1,24}")


class Invalid(ValueError):
    """Stable error code, never raw user content."""


def require(condition, code="invalid_request"):
    if not condition:
        raise Invalid(code)


def number(value, low, high):
    require(isinstance(value, int) and not isinstance(value, bool))
    require(low <= value <= high, "out_of_range")
    return value


def identifier(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,80}", value))
    return value


class Geometry:
    def __init__(self, request):
        rect = request.get("region", [0, 0, *SCREEN])
        require(isinstance(rect, list) and len(rect) == 4)
        self.x = number(rect[0], 0, SCREEN[0] - 1)
        self.y = number(rect[1], 0, SCREEN[1] - 1)
        self.width = number(rect[2], 1, SCREEN[0] - self.x)
        self.height = number(rect[3], 1, SCREEN[1] - self.y)
        limit = number(request.get("maxSide", 1280), 1, 65535)
        ratio = min(1.0, min(limit, 1280) / max(self.width, self.height))
        self.size = tuple(max(1, round(dim * ratio)) for dim in (self.width, self.height))
        self.region = rect

    def point(self, x, y):
        width, height = self.size
        return (
            self.x + number(x, 0, width - 1) * self.width // width,
            self.y + number(y, 0, height - 1) * self.height // height,
        )


def check_action(geometry, action):
    require(isinstance(action, dict))
    kind = action.get("type")
    allowed = {"type"}
    if kind in ("click", "move", "drag", "scroll"):
        geometry.point(action.get("x"), action.get("y"))
        allowed.update(("x", "y"))
    if kind == "click":
        allowed.update(("count", "button"))
        require(action.get("button", "left") in tuple(BUTTONS))
        number(action.get("count", 1), 1, 2)
    elif kind == "scroll":
        allowed.add("delta")
        require(number(action.get("delta"), -20, 20))
    elif kind == "drag":
        allowed.update(("toX", "toY", "ms"))
        geometry.point(action.get("toX"), action.get("toY"))
        number(action.get("ms", 200), 10, 3000)
    elif kind == "wait":
        allowed.add("ms")
        number(action.get("ms"), 0, 3000)
    elif kind == "type":
        allowed.add("text")
        text = action.get("text")
        require(isinstance(text, str) and 0 < len(text) <= 4096 and "\x00" not in text)
        try:
            text.encode("utf-8")
        except UnicodeError as exc:
            raise Invalid("invalid_text") from exc
    elif kind == "key":
        allowed.add("key")
        key = action.get("key")
        require(isinstance(key, str) and KEY.fullmatch(key))
    elif kind == "activate":
        allowed.add("ref")
        identifier(action.get("ref"))
    else:
        require(kind == "move", "unsupported_action")
    require(action.keys() <= allowed)


class Journal:
    """Never retain input bodies. Expired receipts require a new observation."""

    def __init__(self):
        self.items = OrderedDict()

    @staticmethod
    def digest(request):
        return hashlib.sha256(json.dumps(request, sort_keys=True).encode()).digest()

    def lookup(self, request):
        item = self.items.get(identifier(request.get("id")))
        if not item:
            return None
        if request.get("type") != "receipt":
            require(item[0] == self.digest(request), "id_conflict")
        return item[1]

    def record(self, request, result):
        self.items[request["id"]] = (self.digest(request), result)
        if len(self.items) > 256:
            self.items.popitem(last=False)
