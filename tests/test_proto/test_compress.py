import struct

import pytest

from asynch.connection import Connection
from asynch.proto.compression import get_compressor_cls, get_decompressor_cls
from asynch.proto.context import Context
from asynch.proto.streams.buffered import BufferedWriter

# Compression requires the optional clickhouse-cityhash extra, which does not
# build on free-threaded CPython yet.
pytest.importorskip("clickhouse_cityhash")


@pytest.mark.asyncio
async def test_compress_lz4(config):
    async with Connection(dsn=config.dsn, compression=True) as conn_lz4:
        async with conn_lz4.cursor() as cursor:
            ret = await cursor.execute("SELECT 1")
            assert ret == 1


@pytest.mark.asyncio
async def test_compress_lz4hc(config):
    async with Connection(dsn=config.dsn, compression="lz4hc") as conn_lz4hc:
        async with conn_lz4hc.cursor() as cursor:
            ret = await cursor.execute("SELECT 1")
            assert ret == 1


@pytest.mark.asyncio
async def test_compress_zstd(config):
    async with Connection(dsn=config.dsn, compression="zstd") as conn_zstd:
        async with conn_zstd.cursor() as cursor:
            ret = await cursor.execute("SELECT 1")
            assert ret == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("compression", [True, "lz4hc", "zstd"])
async def test_compressed_insert_roundtrip(config, compression):
    """A compressed INSERT must not corrupt the stream.

    The block writer is a connection-level singleton that flushes once per
    block, so an insert already sends several blocks through it; a flush that
    kept its buffer re-sent every earlier byte and the server dropped the
    connection.
    """
    rows = [(i, f"name-{i}", [f"tag{i % 3}", "common"]) for i in range(20_000)]
    async with Connection(dsn=config.dsn, compression=compression) as conn:
        async with conn.cursor() as cursor:
            await cursor.execute("DROP TABLE IF EXISTS test.compressed_insert")
            await cursor.execute(
                "CREATE TABLE test.compressed_insert "
                "(id UInt32, name String, tags Array(String)) "
                "ENGINE = MergeTree ORDER BY id"
            )
            try:
                await cursor.execute(
                    "INSERT INTO test.compressed_insert (id, name, tags) VALUES", rows
                )
                await cursor.execute(
                    "SELECT count(), sum(id), sum(length(name)), sum(length(tags)) "
                    "FROM test.compressed_insert"
                )
                assert await cursor.fetchone() == (
                    len(rows),
                    sum(r[0] for r in rows),
                    sum(len(r[1]) for r in rows),
                    sum(len(r[2]) for r in rows),
                )
            finally:
                await cursor.execute("DROP TABLE IF EXISTS test.compressed_insert")


@pytest.mark.asyncio
@pytest.mark.parametrize("compression", ["lz4", "lz4hc", "zstd"])
async def test_compressed_block_size(compression):
    """Each compressed block holds at most compress_block_size bytes of data.

    The server rejects a compressed block above 256 MiB of data.
    """
    from asynch.proto.streams.compressed import CompressedBlockWriter

    raw_writer = BufferedWriter()
    compressor = get_compressor_cls(compression)(BufferedWriter())
    block_writer = CompressedBlockWriter(None, raw_writer, Context(), compressor, 1024)
    data = bytes(range(256)) * 10 + b"x"
    await block_writer.writer.write_bytes(data)
    await block_writer.finalize()

    # Checksum (16 bytes), method (1 byte), compressed size with the method
    # and both sizes (4 bytes), data size (4 bytes), compressed data.
    value = bytes(raw_writer.buffer)
    sizes = []
    decompressed = b""
    pos = 0
    while pos < len(value):
        compressed_size, size = struct.unpack_from("<II", value, pos + 17)
        decompressor = get_decompressor_cls(value[pos + 16])(None, None)
        payload = value[pos + 25 : pos + 16 + compressed_size]
        decompressed += decompressor.decompress_data(payload, size)
        sizes.append(size)
        pos += 16 + compressed_size
    assert pos == len(value)
    assert sizes == [1024, 1024, 513]
    assert decompressed == data


def test_zstd_decompress_bytearray():
    """ZSTD decompressor must accept bytearray payloads from BufferedReader."""
    compressor = get_compressor_cls("zstd")(BufferedWriter())
    decompressor = get_decompressor_cls(compressor.method_byte)(None, None)
    payload = b"asynch zstd bytearray roundtrip" * 16
    compressed = bytearray(compressor.compress_data(bytearray(payload)))
    assert decompressor.decompress_data(compressed, len(payload)) == payload
