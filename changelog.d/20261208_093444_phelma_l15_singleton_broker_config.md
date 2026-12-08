### Changed

- `SingletonEventBroker`'s default `distribution_interval` is now 60 seconds
  rather than 30, matching `SingletonEventBrokerSettings`. This only affects
  brokers constructed directly without a `distribution_interval`; brokers
  built through `make_event_broker` or the singleton factories already used
  60 seconds.
- `connection_settings` is now optional for the Postgres singleton event
  broker, in `make_postgres_singleton_event_broker` and in
  `make_event_broker` with `EventBrokerType.Singleton` and
  `EventBrokerStorageType.Postgres`.

### Deprecated

- Passing `connection_settings` to the Postgres singleton event broker is
  deprecated and emits a `DeprecationWarning`, as the singleton broker never
  used it. Omit it instead.
