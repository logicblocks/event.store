### Fixed

- `PostgresLockManager.wait_for_lock` now uses the full timeout duration when
  setting PostgreSQL `lock_timeout`. Whole-second timeouts previously became
  `0ms` and waited forever, and mixed values such as 1.02s waited only for the
  millisecond part.
