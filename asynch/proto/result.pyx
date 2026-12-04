# cython: freethreading_compatible=True
#
# Module-level state in this module is built at import time and treated as
# read-only afterwards, which is what makes the module safe to import and use
# from multiple threads under free-threaded CPython. This does NOT make a
# single result/progress object safe to share between threads.

import logging

from asynch.proto.block import BlockStreamProfileInfo
from asynch.proto.progress import Progress

logger = logging.getLogger(__name__)


class QueryResult:
    """
    Stores query result from multiple blocks.
    """

    def __init__(
        self,
        reader,
        packet_generator,
        with_column_types=False,
        columnar=False,
    ):
        self.reader = reader
        self.packet_generator = packet_generator
        self.with_column_types = with_column_types

        self.data = []
        self.columns_with_types = []
        self.columnar = columnar

    def store(self, packet):
        block = getattr(packet, "block", None)
        if block is None:
            return

        # Header block contains no rows. Pick columns from it.
        if block.num_rows:
            if self.columnar:
                columns = block.get_columns()
                if self.data:
                    # Extend corresponding column.
                    for i, column in enumerate(columns):
                        self.data[i].extend(column)
                else:
                    # Cast tuples to lists for further extending.
                    # Concatenating tuples produce new tuple. It's slow.
                    self.data = [list(c) for c in columns]
            else:
                self.data.extend(block.get_rows())

        elif not self.columns_with_types:
            self.columns_with_types = block.columns_with_types

    async def get_result(self):
        """
        :return: stored query result.
        """

        async for packet in self.packet_generator:
            self.store(packet)

        data = self.data
        if self.columnar:
            data = [tuple(c) for c in self.data]

        if self.with_column_types:
            return data, self.columns_with_types
        else:
            return data


class ProgressQueryResult(QueryResult):
    """
    Stores query result and progress information from multiple blocks.
    Provides iteration over query progress.
    """

    def __init__(
        self, reader, packet_generator, with_column_types=False, columnar=False
    ):
        super().__init__(reader, packet_generator, with_column_types, columnar)
        self.progress_totals = Progress(self.reader)

    def __iter__(self):
        return self

    def __next__(self):
        while True:
            packet = next(self.packet_generator)
            progress_packet = getattr(packet, "progress", None)
            if progress_packet:
                self.progress_totals.increment(progress_packet)
                return self.progress_totals.rows, self.progress_totals.total_rows
            else:
                self.store(packet)

    async def get_result(self):
        # Read all progress packets.
        for _ in self:
            pass

        return await super().get_result()


class IterQueryResult:
    """
    Provides iteration over returned data by chunks (streaming by chunks).
    """

    def __init__(self, packet_generator, with_column_types=False):
        self.packet_generator = packet_generator
        self.with_column_types = with_column_types
        self._columns_with_types = []

        self.data = []
        self.first_block = True
        self.EOF = False

    def __iter__(self):
        return self

    def __aiter__(self):
        return self

    async def _get_next_(self):
        packet = await self.packet_generator.__anext__()
        block = getattr(packet, "block", None)
        if block is None:
            return None

        if self.first_block and self.with_column_types:
            self.first_block = False
            self._columns_with_types = block.columns_with_types
            rv = []
            rv.extend(block.get_rows())
            return rv
        else:
            return block.get_rows()

    async def next(self, default=[]):
        if self.EOF:
            raise StopAsyncIteration

        if not self.data:
            rows = await self._get_next_()
            if rows is None:
                # The end of stream
                self.EOF = True
            elif rows:
                self.data += rows

            return await self.next()

        else:
            return self.data.pop(0)

    async def get_columns_with_types(self):
        if self._columns_with_types:
            return self._columns_with_types

        if self.first_block and self.with_column_types:
            self.data += await self._get_next_()
            return self._columns_with_types
        else:
            return []

    # For Python 3.
    __next__ = next
    __anext__ = next


class QueryInfo:
    def __init__(self, reader):
        self.profile_info = BlockStreamProfileInfo(reader)
        self.progress = Progress(reader)
        self.elapsed = 0
        self.profile_events = {}

    def store_profile(self, profile_info):
        self.profile_info = profile_info

    def store_progress(self, progress):
        if self.progress:
            self.progress.increment(progress)
        else:
            self.progress = progress

    def store_elapsed(self, elapsed):
        self.elapsed = elapsed

    def store_profile_events(self, block):
        """Add one ProfileEvents packet to the query's per-event totals"""
        if self.profile_events is None or not block.columns_with_types:
            return
        try:
            names = [name for name, _ in block.columns_with_types]
            thread_col, type_col, name_col, value_col = (
                names.index(column) for column in ("thread_id", "type", "name", "value")
            )
            totals = dict(self.profile_events)
            for row in block.get_rows():
                # Each row is one counter for one server thread, except rows with thread_id 0, which
                # hold the total for the whole query. Only the total rows are counted, so that if the
                # server also sends the per-thread rows, the same work isn't counted twice.
                if row[thread_col]:
                    continue
                kind, name, value = row[type_col], row[name_col], row[value_col]
                if isinstance(name, bytes):
                    name = name.decode()
                if kind == "increment":
                    totals[name] = totals.get(name, 0) + value
                elif kind == "gauge":
                    totals[name] = max(value, totals.get(name, value))
                # A kind of counter this code doesn't know is skipped, so it can't be added up the wrong way
        except Exception:
            # These counters are only diagnostics, so a packet this code can't read must never fail
            # the query. Totals that are missing a packet would be wrong, so the query reports none.
            logger.warning(
                "Couldn't read a ProfileEvents packet; this query reports no profile events",
                exc_info=True,
            )
            self.profile_events = None
            return
        self.profile_events = totals
