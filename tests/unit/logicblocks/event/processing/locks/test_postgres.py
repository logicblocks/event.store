from datetime import timedelta

import pytest

from logicblocks.event.processing.locks.postgres import (
    lock_timeout_milliseconds,
)


class TestLockTimeoutMilliseconds:
    @pytest.mark.parametrize(
        ("timeout", "expected"),
        [
            (None, 0),
            (timedelta(milliseconds=20), 20),
            (timedelta(seconds=1), 1000),
            (timedelta(seconds=1, milliseconds=20), 1020),
            (timedelta(seconds=30), 30000),
            (timedelta(milliseconds=2007), 2007),
        ],
    )
    def test_converts_full_timeout_duration_to_milliseconds(
        self, timeout, expected
    ):
        assert lock_timeout_milliseconds(timeout) == expected
