"""Strict input contracts shared by the command handlers."""
import json
import re


class Refused(Exception):
    def __init__(self, code, **facts):
        self.code = code
        self.facts = facts
        super().__init__(code)


def require(condition, code, **facts):
    if not condition:
        raise Refused(code, **facts)


def fields(value, *names):
    require(isinstance(value, dict) and set(value) == set(names),
            "invalid_fields", expected=sorted(names))
    return value


def name(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}", value),
            "invalid_identifier")
    return value


def integer(value, low=0, high=2**40):
    require(type(value) is int and low <= value <= high, "invalid_integer", low=low, high=high)
    return value


def items(value, low=1, high=128):
    require(isinstance(value, list) and low <= len(value) <= high,
            "invalid_list", low=low, high=high)
    return value


def unique(values, code="duplicate_value"):
    require(len(set(values)) == len(values), code)
    return values


def choice(value, *allowed):
    require(value in allowed, "invalid_choice", allowed=list(allowed))
    return value


def one(connection, sql, params, code, **facts):
    row = connection.execute(sql, params).fetchone()
    require(row is not None, code, **facts)
    return row


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _constant(value):
    raise ValueError(f"non-finite JSON number: {value}")


def decode(text):
    return json.loads(text, object_pairs_hook=_object, parse_constant=_constant)
