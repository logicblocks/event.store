### Changed

- **BREAKING:** `ConnectionSettings.to_connection_string` now percent-encodes
  the user and password. If you percent-encoded them yourself to work around
  the bug below, pass the raw values instead; otherwise they are encoded twice
  and authentication fails. The host and database name are still not encoded.

### Fixed

- `ConnectionSettings.to_connection_string` now percent-encodes the user and
  password, so credentials containing characters such as `@`, `/`, `:` or `%`
  no longer produce a broken or misread connection URI
