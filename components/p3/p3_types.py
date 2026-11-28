"""Shared JSON and scalar validation for the local P3 reference protocol."""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any

ID_RE = re.compile(r"^[a-zA-Z0-9_-]{1,100}$")


class Refusal(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def require(condition: bool, code: str) -> None:
    if not condition:
        raise Refusal(code)


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode("ascii")).hexdigest()


def strict_loads(raw: bytes | str) -> Any:
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise Refusal("DUPLICATE_JSON_KEY")
            result[key] = value
        return result
    def constant(_):
        raise Refusal("NONFINITE_JSON")
    try:
        return json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise Refusal("INVALID_JSON") from exc


def fields(obj: Any, required: set[str], optional: set[str] | None = None) -> dict:
    require(type(obj) is dict, "EXPECTED_OBJECT")
    require(required <= set(obj) <= required | (optional or set()), "INVALID_FIELDS")
    return obj


def integer(value: Any, minimum: int = 0, maximum: int = 10000) -> int:
    require(type(value) is int and minimum <= value <= maximum, "INVALID_INTEGER")
    return value


def ident(value: Any) -> str:
    require(type(value) is str and ID_RE.fullmatch(value) is not None, "INVALID_IDENTIFIER")
    return value
