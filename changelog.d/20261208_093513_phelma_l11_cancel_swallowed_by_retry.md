### Changed

- `ErrorHandlingService` (and `ErrorHandlingServiceMixin`) no longer consults its error handler for an `Exception` raised after the running task was asked to cancel during the call. It raises `asyncio.CancelledError` chained from that exception instead, so exit, raise and continue decisions, exception and value factories, and type-mapping callbacks don't run for it. One visible effect: if the service raises while an outer `asyncio.timeout` is expiring, the caller now gets `TimeoutError` even with a `RaiseErrorHandler`. `CancelledError`, `KeyboardInterrupt` and `SystemExit` still reach the handler unchanged.

### Fixed

- Stopping a service wrapped in `ErrorHandlingService` with a `RetryErrorHandler`, including both brokers by default, no longer hangs when the service raises an ordinary exception while being cancelled, such as an `ExceptionGroup` from a `TaskGroup` whose child fails during clean-up.
