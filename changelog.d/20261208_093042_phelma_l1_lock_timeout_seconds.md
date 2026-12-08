### Fixed

- `PostgresLockManager.wait_for_lock` now honours timeouts of a second or
  more, and positive timeouts under a millisecond. Previously, whole seconds
  were dropped, so a whole-second timeout waited forever and a mixed one, such
  as 1.5s, gave up after the millisecond part alone
