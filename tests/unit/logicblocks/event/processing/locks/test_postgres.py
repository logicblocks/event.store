from datetime import timedelta

import pytest

from logicblocks.event.processing.locks.postgres import (
    lock_timeout_milliseconds,
)


class TestLockTimeoutMilliseconds:
    @pytest.mark.parametrize(
        "timeout, expected",
        [
            (None, 0),
            (timedelta(0), 0),
            (timedelta(microseconds=1), 1),
            (timedelta(microseconds=1001), 2),
            (timedelta(milliseconds=20), 20),
            (timedelta(seconds=5), 5000),
            (timedelta(milliseconds=2007), 2007),
        ],
    )
    def test_converts_timeout_to_whole_milliseconds_rounding_up(
        self, timeout, expected
    ):
        assert lock_timeout_milliseconds(timeout) == expected
