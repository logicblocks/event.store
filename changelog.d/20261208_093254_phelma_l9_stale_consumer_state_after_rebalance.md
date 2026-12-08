### Fixed

- Subscribers made with `make_subscriber` now resume from the latest saved
  state when a source is withdrawn and later accepted again, rather than from
  stale in-memory state. Previously they could reprocess events handled by
  other nodes and then either fail every later save with
  `UnmetWriteConditionError` until restarted, or silently move the saved
  checkpoint backwards
