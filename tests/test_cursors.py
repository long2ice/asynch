import asyncio
from contextlib import suppress
from typing import Any

import pytest

from asynch.connection import Connection
from asynch.cursors import DictCursor
from asynch.errors import ServerException
from asynch.proto import constants


@pytest.mark.asyncio
async def test_dict_cursor_repr(conn):
    repstr = "<DictCursor(connection={conn}, echo={echo}) object at 0x{cid:x};"

    echo = True
    async with conn.cursor(cursor=DictCursor, echo=echo) as cursor:
        repstr = repstr.format(conn=conn, echo=echo, cid=id(cursor))
        repstr = repstr + " status: {status}>"

        assert repr(cursor) == repstr.format(status="ready")

        await cursor.execute("SELECT 1")
        assert repr(cursor) == repstr.format(status="finished")

        ret = await cursor.fetchone()
        assert ret == {"1": 1}

    assert repr(cursor) == repstr.format(status="closed")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stmt", "answer"),
    [
        ("SELECT 42", [{"42": 42}]),
        ("SELECT -21 WHERE 1 != 1", []),
    ],
)
async def test_cursor_async_for(
    stmt: str,
    answer: list[dict[str, Any]],
    conn: Connection,
):
    result: list[dict[str, Any]] = []

    async with conn:
        async with conn.cursor(cursor=DictCursor) as cursor:
            cursor.set_stream_results(stream_results=True, max_row_buffer=1000)
            await cursor.execute(stmt)
            result = [row async for row in cursor]

    assert result == answer


@pytest.mark.asyncio
async def test_fetchone_propagates_stream_errors(conn: Connection):
    """A server error arriving mid-stream must propagate, not read as end-of-stream."""
    async with conn.cursor() as cursor:
        cursor.set_stream_results(stream_results=True, max_row_buffer=1)
        await cursor.execute("SELECT throwIf(number = 3) FROM system.numbers LIMIT 10")
        with pytest.raises(ServerException):
            while await cursor.fetchone() is not None:
                pass


@pytest.mark.asyncio
async def test_fetchone(conn: Connection):
    async with conn.cursor() as cursor:
        await cursor.execute("SELECT 1")
        ret = await cursor.fetchone()
        assert ret == (1,)

        await cursor.execute("SELECT %(val)s", args={"val": 2})
        ret = await cursor.fetchone()
        assert ret == (2,)

        await cursor.execute("SELECT * FROM system.tables")
        ret = await cursor.fetchall()
        assert isinstance(ret, list)


@pytest.mark.asyncio
async def test_fetchall(conn: Connection):
    async with conn.cursor() as cursor:
        await cursor.execute("SELECT 1")
        ret = await cursor.fetchall()
        assert ret == [(1,)]

        await cursor.execute("SELECT %(val)s", args={"val": 2})
        ret = await cursor.fetchall()
        assert ret == [(2,)]


@pytest.mark.asyncio
async def test_dict_cursor(conn: Connection):
    async with conn.cursor(cursor=DictCursor) as cursor:
        await cursor.execute("SELECT 1")
        ret = await cursor.fetchall()
        assert ret == [{"1": 1}]

        await cursor.execute("SELECT %(val)s", args={"val": 2})
        ret = await cursor.fetchall()
        assert ret == [{"2": 2}]

        await cursor.execute("SELECT %(val)s", args={"val": -1})
        ret = await cursor.fetchall()
        assert ret == [{"-1": -1}]


@pytest.mark.asyncio
async def test_execute_negative_param_after_minus(conn: Connection):
    sql = (
        "SELECT x FROM ("
        "SELECT 20 AS x, 'team_a' AS grp UNION ALL SELECT 30 AS x, 'team_b' AS grp"
        ") WHERE x > 10-%(p1)s AND grp = %(p2)s"
    )
    async with conn.cursor() as cursor:
        await cursor.execute(sql, {"p1": 1, "p2": "team_a"})
        assert await cursor.fetchall() == [(20,)]

        await cursor.execute(sql, {"p1": -1, "p2": "team_a"})
        assert await cursor.fetchall() == [(20,)]


@pytest.mark.asyncio
async def test_insert_dict(conn: Connection):
    async with conn.cursor(cursor=DictCursor) as cursor:
        rows = await cursor.execute(
            "INSERT INTO test.asynch"
            "(id,decimal,date,datetime,float,uuid,string,ipv4,ipv6,bool) VALUES",
            [
                {
                    "id": 1,
                    "decimal": 1,
                    "date": "2020-08-08",
                    "datetime": "2020-08-08 00:00:00",
                    "float": 1,
                    "uuid": "59e182c4-545d-4f30-8b32-cefea2d0d5ba",
                    "string": "1",
                    "ipv4": "0.0.0.0",
                    "ipv6": "::",
                    "bool": True,
                }
            ],
        )
        assert rows == 1


@pytest.mark.asyncio
async def test_insert_tuple(conn: Connection):
    async with conn.cursor(cursor=DictCursor) as cursor:
        rows = await cursor.execute(
            "INSERT INTO test.asynch"
            "(id,decimal,date,datetime,float,uuid,string,ipv4,ipv6,bool) VALUES",
            [
                (
                    1,
                    1,
                    "2020-08-08",
                    "2020-08-08 00:00:00",
                    1,
                    "59e182c4-545d-4f30-8b32-cefea2d0d5ba",
                    "1",
                    "0.0.0.0",
                    "::",
                    True,
                )
            ],
        )
        assert rows == 1


@pytest.mark.asyncio
async def test_executemany(conn: Connection):
    async with conn.cursor(cursor=DictCursor) as cursor:
        rows = await cursor.executemany(
            "INSERT INTO test.asynch"
            "(id,decimal,date,datetime,float,uuid,string,ipv4,ipv6,bool) VALUES",
            [
                (
                    1,
                    1,
                    "2020-08-08",
                    "2020-08-08 00:00:00",
                    1,
                    "59e182c4-545d-4f30-8b32-cefea2d0d5ba",
                    "1",
                    "0.0.0.0",
                    "::",
                    True,
                ),
                (
                    1,
                    1,
                    "2020-08-08",
                    "2020-08-08 00:00:00",
                    1,
                    "59e182c4-545d-4f30-8b32-cefea2d0d5ba",
                    "1",
                    "0.0.0.0",
                    "::",
                    True,
                ),
            ],
        )
        assert rows == 2


@pytest.mark.asyncio
async def test_table_ddl(conn: Connection):
    async with conn.cursor() as cursor:
        await cursor.execute("drop table if exists test.alter_table")
        create_table_sql = """
            CREATE TABLE test.alter_table
(
    `id` Int32
)
ENGINE = MergeTree
            ORDER BY id
            """
        await cursor.execute(create_table_sql)
        add_column_sql = """alter table test.alter_table add column c String"""
        await cursor.execute(add_column_sql)
        show_table_sql = """show create table test.alter_table"""
        await cursor.execute(show_table_sql)
        assert await cursor.fetchone() == (
            (
                "CREATE TABLE test.alter_table\n(\n    `id` Int32,\n    `c` String\n)\n"
                "ENGINE = MergeTree\nORDER BY id\nSETTINGS index_granularity = 8192"
            ),
        )
        await cursor.execute("drop table test.alter_table")


@pytest.mark.asyncio
async def test_insert_buffer_overflow(conn: Connection):
    old_buffer_size = constants.BUFFER_SIZE
    constants.BUFFER_SIZE = 2**6 + 1

    async with conn.cursor() as cursor:
        await cursor.execute("DROP TABLE if exists test.test")

        create_table_sql = """CREATE TABLE test.test
(
    `i` Int32,
    `c1` String,
    `c2` String,
    `c3` String,
    `c4` String
) ENGINE = MergeTree ORDER BY i"""
        await cursor.execute(create_table_sql)
        await cursor.execute("INSERT INTO test.test VALUES", [(1, "t", "t", "t", "t")])
        await cursor.execute("DROP TABLE if exists test.test")

    constants.BUFFER_SIZE = old_buffer_size


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "size, expected_size, with_select",
    [
        [0, 0, True],
        [10, 10, True],
        [100, 0, False],
    ],
    ids=[
        "empty",
        "10 elements",
        "without select",
    ],
)
async def test_cursror_iter(conn, size, expected_size, with_select):
    async with conn.cursor() as cursor:
        await cursor.execute("DROP TABLE IF EXISTS test.test")
        await cursor.execute("CREATE TABLE test.test (a UInt8) ENGINE=Memory")

        data = [(v,) for v in range(size)]
        await cursor.execute("INSERT INTO test.test (a) VALUES", data)
        if with_select:
            await cursor.execute("SELECT * FROM test.test")

        index = 0
        async for one in cursor:
            assert one == data[index]
            index += 1

        assert expected_size == index


@pytest.mark.asyncio
@pytest.mark.parametrize("column", ["string", "date", "uuid", "id"])
async def test_none_in_non_nullable_column_reports_clearly(conn: Connection, column):
    """A None in a non-Nullable column must name the column and the type.

    Serializers otherwise fail with whatever their own primitives raise
    (bare TypeError from bytes(), AttributeError from .year, ...).
    """
    from asynch.errors import TypeMismatchError

    row = {
        "id": 1,
        "decimal": 1,
        "date": "2020-08-08",
        "datetime": "2020-08-08 00:00:00",
        "float": 1,
        "uuid": "59e182c4-545d-4f30-8b32-cefea2d0d5ba",
        "string": "1",
        "ipv4": "0.0.0.0",
        "ipv6": "::",
        "bool": True,
    }
    row[column] = None

    async with conn.cursor(cursor=DictCursor) as cursor:
        with pytest.raises(TypeMismatchError, match="Type mismatch in VALUES section"):
            await cursor.execute(
                "INSERT INTO test.asynch"
                "(id,decimal,date,datetime,float,uuid,string,ipv4,ipv6,bool) VALUES",
                [row],
            )


@pytest.mark.asyncio
async def test_null_as_default_still_accepts_none(config):
    """`input_format_null_as_default` must keep converting None to the default."""
    conn = Connection(dsn=config.dsn, settings={"input_format_null_as_default": True})
    await conn.connect()
    try:
        async with conn.cursor() as cursor:
            await cursor.execute("DROP TABLE IF EXISTS test.null_as_default")
            await cursor.execute(
                "CREATE TABLE test.null_as_default (s String, i Int32) ENGINE = Memory"
            )
            await cursor.execute("INSERT INTO test.null_as_default (s, i) VALUES", [(None, None)])
            await cursor.execute("SELECT s, i FROM test.null_as_default")
            assert await cursor.fetchone() == ("", 0)
            await cursor.execute("DROP TABLE IF EXISTS test.null_as_default")
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_cancel_running_query(conn: Connection):
    """Cancelling ends the query early and leaves the connection usable."""
    async with conn.cursor() as cursor:
        task = asyncio.create_task(cursor.execute("SELECT count() FROM numbers(20000000000)"))
        await asyncio.sleep(0.3)
        assert await conn.cancel() is True
        with suppress(Exception):
            await task

    async with conn.cursor() as cursor:
        await cursor.execute("SELECT 42")
        assert await cursor.fetchone() == (42,)


@pytest.mark.asyncio
async def test_cancel_without_running_query(conn: Connection):
    """Cancelling when nothing is running is a no-op, not an error."""
    assert await conn.cancel() is False
    async with conn.cursor() as cursor:
        await cursor.execute("SELECT 1")
        assert await cursor.fetchone() == (1,)
    assert await conn.cancel() is False


@pytest.mark.asyncio
async def test_cancel_from_cursor(conn: Connection):
    async with conn.cursor() as cursor:
        task = asyncio.create_task(cursor.execute("SELECT count() FROM numbers(20000000000)"))
        await asyncio.sleep(0.3)
        assert await cursor.cancel() is True
        with suppress(Exception):
            await task

    async with conn.cursor() as cursor:
        await cursor.execute("SELECT 7")
        assert await cursor.fetchone() == (7,)


@pytest.mark.asyncio
async def test_cancel_in_pool_returns_usable_connection(config):
    """A cancelled query must not poison the pooled connection."""
    from asynch import Pool

    async with Pool(dsn=config.dsn, minsize=1, maxsize=1) as pool:
        async with pool.connection() as conn:
            async with conn.cursor() as cursor:
                task = asyncio.create_task(
                    cursor.execute("SELECT count() FROM numbers(20000000000)")
                )
                await asyncio.sleep(0.3)
                await conn.cancel()
                with suppress(Exception):
                    await task

        async with pool.connection() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute("SELECT 99")
                assert await cursor.fetchone() == (99,)
