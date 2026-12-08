### Fixed

- `ConnectionSettings.to_connection_string` now percent-encodes the user and
  password, so credentials containing characters such as `@`, `/`, `:` or `%`
  no longer produce a broken or misread connection URI
