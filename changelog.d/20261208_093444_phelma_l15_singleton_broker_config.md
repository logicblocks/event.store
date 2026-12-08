### Changed

- `SingletonEventBroker`'s default `distribution_interval` is now 60 seconds
  rather than 30, matching `SingletonEventBrokerSettings`. This only affects
  brokers constructed directly without a `distribution_interval`; brokers
  built through `make_event_broker` or the singleton factories already used
  60 seconds. To keep the previous behaviour, pass
  `distribution_interval=timedelta(seconds=30)`.
- `connection_settings` is now optional for the Postgres singleton event
  broker, in `make_postgres_singleton_event_broker` and in
  `make_event_broker` with `EventBrokerType.Singleton` and
  `EventBrokerStorageType.Postgres`. In `make_postgres_singleton_event_broker`
  it is now a keyword-only parameter; the previous positional form still
  works at runtime but no longer type checks.
- The internal `PostgresSingletonEventBrokerBuilder.prepare` no longer takes
  `connection_settings`.

### Deprecated

- Passing `connection_settings` to the Postgres singleton event broker is
  deprecated and emits a `DeprecationWarning`, as the singleton broker never
  used it. Omit it instead.
