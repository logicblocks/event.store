### Fixed

- `ErrorHandlingService` no longer swallows cancellation when the wrapped service raises an ordinary exception (such as an `ExceptionGroup` from a `TaskGroup`) while being cancelled. It now raises `asyncio.CancelledError` without consulting the error handler, so stopping a broker with the default `RetryErrorHandler` no longer hangs.
