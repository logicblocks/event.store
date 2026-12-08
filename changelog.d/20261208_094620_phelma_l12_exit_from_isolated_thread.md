### Fixed

- A `SystemExit` raised by a service running under `ServiceManager` with
  `IsolationMode.SHARED_THREAD` or `IsolationMode.DEDICATED_THREAD`, for
  example by `ExitErrorHandler`, now exits the process with the service's
  exit code. Previously it silently killed the service's thread and event
  loop, so the process either exited 0 or hung forever in `stop()`.
- `ServiceManager`'s isolated threads are now daemon threads, so they no
  longer keep the process alive when the caller's event loop exits without
  calling `stop()`. This also stops a `MAIN_THREAD` service's `SystemExit`
  from hanging the process at shutdown.
