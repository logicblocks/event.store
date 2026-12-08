### Fixed

- `ServiceManager` now logs every service that fails, in any execution or
  isolation mode, as `event.processing.service-manager.service-failed` at
  error level with the service name, its execution and isolation modes, and
  the traceback. Cancelled services aren't logged. Previously a failed
  `FOREGROUND` service was swallowed by `start()` and a failed `BACKGROUND`
  service was never observed, so neither left a log line. `ServiceManager`
  accepts an optional keyword-only `logger` argument, defaulting to the
  `logicblocks.event.processing.services` logger. `start()` still neither
  raises nor returns anything different when a service fails.
