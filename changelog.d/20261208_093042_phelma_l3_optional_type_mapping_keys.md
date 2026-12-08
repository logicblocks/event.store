### Fixed

- `error_handler_type_mappings` no longer raises `KeyError` when a type mapping
  dict omits an optional key (`callback`, `exit_code_factory` or
  `exception_factory`), and no longer fails on a `None` callback; the defaults
  are used instead
