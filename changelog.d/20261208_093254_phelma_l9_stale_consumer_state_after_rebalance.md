### Fixed

- Subscribers made with `make_subscriber` now resume from the latest saved
  state when a source is withdrawn and later accepted again, rather than from
  stale in-memory state. Previously they reprocessed events handled by other
  nodes, then failed every save with `UnmetWriteConditionError` or moved the
  saved checkpoint backwards
