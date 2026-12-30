from collections.abc import Mapping
from datetime import date, datetime
from enum import Enum
from typing import Any
from uuid import UUID

escape_chars_map = {
    "\b": "\\b",
    "\f": "\\f",
    "\r": "\\r",
    "\n": "\\n",
    "\t": "\\t",
    "\0": "\\0",
    "\a": "\\a",
    "\v": "\\v",
    "\\": "\\\\",
    "'": "\\'",
}


def _escape_param(item: Any, *, top_level: bool) -> str:
    if item is None:
        return "NULL"

    elif isinstance(item, datetime):
        return "'{}'".format(item.strftime("%Y-%m-%d %H:%M:%S"))

    elif isinstance(item, date):
        return "'{}'".format(item.strftime("%Y-%m-%d"))

    elif isinstance(item, str):
        return "'{}'".format("".join(escape_chars_map.get(c, c) for c in item))

    elif isinstance(item, list):
        return "[{}]".format(", ".join(_escape_param(x, top_level=False) for x in item))

    elif isinstance(item, tuple):
        return "({})".format(", ".join(_escape_param(x, top_level=False) for x in item))

    elif isinstance(item, Enum):
        return _escape_param(item.value, top_level=top_level)

    elif isinstance(item, UUID):
        return f"'{str(item)}'"

    else:
        value = str(item)
        # Prefix a leading space before a leading '-' so substituting a
        # negative numeric parameter immediately after '-' (e.g. `10-%(p)s`
        # or `-%(p)s`) yields `- -1` instead of `--1`, which ClickHouse
        # would otherwise lex as a single-line SQL comment. A leading space
        # is used instead of parentheses `(-1)` because ClickHouse's `::`
        # cast operator parses `(-1)::Int64` as `CAST('(-1)', 'Int64')`
        # (failing or silently yielding NULL / '(-1)') and `SETTINGS k = (-1)`
        # is a syntax error.
        if top_level and value.startswith("-"):
            return f" {value}"
        return value


def escape_param(item: Any) -> str:
    return _escape_param(item, top_level=True)


def escape_params(params: Mapping[str, Any]) -> dict[str, str]:
    return {key: escape_param(value) for key, value in params.items()}
