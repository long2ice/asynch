from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from typing import Any
from uuid import UUID

import pytest

from asynch.proto.connection import Connection as ProtoConnection
from asynch.proto.utils.escape import escape_param, escape_params


class _SampleIntEnum(IntEnum):
    NEG = -1
    POS = 1


class _SampleStrEnum(StrEnum):
    NEG = "-1"


class _SampleEnum(Enum):
    NEG_DECIMAL = Decimal("-2.5")
    NESTED_LIST = [-1, -2]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "NULL"),
        (True, "True"),
        (False, "False"),
        (0, "0"),
        (42, "42"),
        (-1, " -1"),
        (-9223372036854775808, " -9223372036854775808"),
        (1.5, "1.5"),
        (-1.5, " -1.5"),
        (-0.0, " -0.0"),
        (float("-inf"), " -inf"),
        (Decimal("0"), "0"),
        (Decimal("-0"), " -0"),
        (Decimal("-1.25"), " -1.25"),
        (_SampleIntEnum.POS, "1"),
        (_SampleIntEnum.NEG, " -1"),
        (_SampleStrEnum.NEG, "'-1'"),
        (_SampleEnum.NEG_DECIMAL, " -2.5"),
        (_SampleEnum.NESTED_LIST, "[-1, -2]"),
        ("-1", "'-1'"),
        ("a'b\\c\nd", "'a\\'b\\\\c\\nd'"),
        (date(2026, 1, 2), "'2026-01-02'"),
        (datetime(2026, 1, 2, 3, 4, 5), "'2026-01-02 03:04:05'"),
        (
            UUID("59e182c4-545d-4f30-8b32-cefea2d0d5ba"),
            "'59e182c4-545d-4f30-8b32-cefea2d0d5ba'",
        ),
        ([-1, 0, -2], "[-1, 0, -2]"),
        ((-1, 0, -2), "(-1, 0, -2)"),
        ((-1,), "(-1)"),
        ([(-1, -2), _SampleIntEnum.NEG], "[(-1, -2), -1]"),
    ],
)
def test_escape_param(value: Any, expected: str) -> None:
    assert escape_param(value) == expected


def test_substitute_params_prevents_double_dash_comment() -> None:
    sql = "SELECT x FROM t WHERE x > 10-%(p1)s AND grp = %(p2)s"
    rendered = ProtoConnection.substitute_params(sql, {"p1": -1, "p2": "team_a"})
    assert "--" not in rendered
    assert rendered == "SELECT x FROM t WHERE x > 10- -1 AND grp = 'team_a'"


def test_substitute_params_unary_minus_and_cast() -> None:
    assert (
        ProtoConnection.substitute_params("SELECT -%(p)s AND 1", {"p": -1}) == "SELECT - -1 AND 1"
    )
    assert (
        ProtoConnection.substitute_params("SELECT %(p)s::Int64", {"p": -1}) == "SELECT  -1::Int64"
    )
    assert (
        ProtoConnection.substitute_params("SELECT 10-%(p)s::Int64", {"p": -1})
        == "SELECT 10- -1::Int64"
    )
    assert (
        ProtoConnection.substitute_params("SELECT %(a)s-%(b)s", {"a": -1, "b": -2})
        == "SELECT  -1- -2"
    )


def test_escape_params_mapping() -> None:
    escaped = escape_params({"a": -1, "b": "x", "c": [-1, -2]})
    assert escaped == {"a": " -1", "b": "'x'", "c": "[-1, -2]"}
