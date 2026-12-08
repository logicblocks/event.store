### Fixed

- A `SystemExit` raised on a `ServiceManager` service's
  `IsolationMode.SHARED_THREAD` or `IsolationMode.DEDICATED_THREAD` event
  loop now exits the process with its exit code. That covers an exit from
  the service itself (for example by `ExitErrorHandler`), or from a task or
  callback it started. Previously the exit silently killed the thread's
  event loop, so the process either exited 0 or hung forever in `stop()`.
- A `MAIN_THREAD` service's `SystemExit` no longer hangs the process at
  shutdown when `stop()` hasn't run, because the shared thread no longer
  keeps the process alive (see below).

### Changed

- **BREAKING:** `ServiceManager`'s `SHARED_THREAD` and `DEDICATED_THREAD`
  threads are now daemon threads, so they no longer keep the process alive
  once the caller's event loop exits. For example,
  `asyncio.run(manager.start())` with only isolated `BACKGROUND` services
  used to keep running those services, and now exits as soon as `start()`
  returns. If the loop exits without `stop()`, isolated services aren't
  cancelled and their `finally` blocks don't run. To keep services running,
  keep the caller's loop alive and shut down cleanly with `async with` or
  `stop()`, for example
  `async with manager: await shutdown_requested.wait()`.
