from types import SimpleNamespace

from asynch.proto.result import QueryInfo

COLUMNS = [
    ("host_name", "String"),
    ("current_time", "DateTime"),
    ("thread_id", "UInt64"),
    ("type", "Enum8('increment' = 1, 'gauge' = 2)"),
    ("name", "String"),
    ("value", "Int64"),
]


def _packet(rows, columns=COLUMNS):
    return SimpleNamespace(columns_with_types=columns, get_rows=lambda: rows)


def test_profile_events_sum_counters_and_keep_the_highest_gauge():
    info = QueryInfo(None)
    info.store_profile_events(
        _packet(
            [
                ("h", 0, 0, "increment", "SelectedRows", 10),
                ("h", 0, 0, "gauge", "MemoryTrackerPeakUsage", 9),
            ]
        )
    )
    info.store_profile_events(
        _packet(
            [
                ("h", 0, 0, "increment", "SelectedRows", 5),
                ("h", 0, 0, "gauge", "MemoryTrackerPeakUsage", 4),
            ]
        )
    )

    assert info.profile_events == {"SelectedRows": 15, "MemoryTrackerPeakUsage": 9}


def test_profile_events_skip_per_thread_rows_and_unknown_kinds():
    info = QueryInfo(None)
    info.store_profile_events(
        _packet(
            [
                ("h", 0, 0, "increment", "SelectedRows", 10),
                ("h", 0, 42, "increment", "SelectedRows", 10),
                ("h", 0, 0, "histogram", "SelectedRows", 99),
            ]
        )
    )

    assert info.profile_events == {"SelectedRows": 10}


def test_an_unreadable_packet_drops_the_querys_profile_events_without_raising():
    info = QueryInfo(None)
    info.store_profile_events(_packet([("h", 0, 0, "increment", "SelectedRows", 10)]))
    columns_without_thread_id = [column for column in COLUMNS if column[0] != "thread_id"]

    info.store_profile_events(
        _packet([("h", 0, "increment", "SelectedRows", 5)], columns_without_thread_id)
    )
    info.store_profile_events(_packet([("h", 0, 0, "increment", "SelectedRows", 5)]))

    assert info.profile_events is None


def test_profile_events_decode_bytes_names_and_ignore_empty_blocks():
    info = QueryInfo(None)
    info.store_profile_events(
        _packet(
            [
                (b"h", 0, 0, "increment", b"SelectedRows", 10),
                (b"h", 0, 0, "gauge", b"MemoryTrackerPeakUsage", 64),
            ]
        )
    )
    info.store_profile_events(_packet([], []))

    assert info.profile_events == {"SelectedRows": 10, "MemoryTrackerPeakUsage": 64}
