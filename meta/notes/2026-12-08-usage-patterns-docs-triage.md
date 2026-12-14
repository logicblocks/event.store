---
type: note
id: "2026-12-08-usage-patterns-docs-triage"
title: "Docs triage of patterns from the usage survey"
date: "2026-12-08T11:52:51+00:00"
author: "Phil Helm"
producer: create-note
status: captured
topic: "Which patterns from the survey of services using the library go into the docs"
tags: [docs, patterns, anti-patterns, usage-survey]
revision: "3aafcc14691bd70929af4614cb4f9db2640c91b0"
repository: "event.store"
last_updated: "2026-12-08T11:52:51+00:00"
last_updated_by: "Phil Helm"
schema_version: 1
---

# Docs triage of patterns from the usage survey

A survey of 52 services that use the library listed the patterns they share
and the anti-patterns they fall into. This note records which of them go into
the docs and where. Row numbers follow the survey's recommended patterns in
order; anti-pattern IDs (W1, C3, R1, ...) follow its anti-pattern tables.

## New Patterns guide

| Row | Pattern | Counters |
| --- | --- | --- |
| 1 | Name events as past-tense kebab-case facts; one stream per aggregate | |
| 6 | Idempotency from deterministic stream ids (`uuid5` of an idempotency key or source id) plus `stream_is_empty()` | |
| 8 | Reservation streams to enforce uniqueness, released if the main write fails | |
| 11 | `StreamProjector` recipe: id from `source.stream`, metadata holding `position` and `sequence_number` | |
| 13 | Fold the stream on read for commands; stored projections for queries | |
| 16 | Snapshot, then catch up with `sequence_number_after` | R6 |
| 18 | Version the projection name or subscriber group when the shape changes | R6 |
| 23 | Idempotent reactions: check for an outcome event, write conditionally, or use deterministic outbound ids | |
| 24 | Publishing to another system: record a `-requested` event first, do the effect in a processor, hold the checkpoint on failure | W3 |

## Edits to existing guides

| Row | Change | Guide | Counters |
| --- | --- | --- | --- |
| 4 | Don't compute the write condition outside the retried function | concurrency | W2 |
| 10 | Take `occurred_at` from the source, in UTC | streams-categories-and-logs | W4 |
| 15 | Always filter `search` on `Path("name")` | projection-store | R1 |
| 17 | Lookup projections keyed by a natural key leave a stale row when the key changes | projection-store | |
| 20 | One subscriber group per reaction; `uuid4` node id per process; update examples that use `node_id="node-1"` | event-processing | C6 |
| 21 | Start `ServiceManager` in the web app's lifespan; stop it before closing pools | event-processing | |
| 22 | Default `RetryErrorHandler()` retries immediately and forever; recipe for bounded retry (stateful strategy with a failure window that overrides to raise) inside `StatusTrackingService` | services-and-error-handling | C3, C5 |
| 25 | Catching every exception in `process_event` turns at-least-once into at-most-once | postgres-in-production | C1 |
| 26 | Gate features where the consumer is registered, not in `process_event` | event-processing | C2 |
| 27 | One pool per app, passed to adapters and broker | postgres | S4 |
| C4 | Stronger warning about `SHARED_THREAD` with loop-bound resources created on the main loop | services-and-error-handling | C4 |

## Documented now, revisited when the library changes

Rows 11 and 22 document the current workaround. Each gets a `:::note` saying a
future release is expected to improve it, with no version or date, ideally
linking to a tracking issue. Update the docs when the change ships:

- 11: ship a `StreamProjector` base class.
- 22: ship a bounded retry strategy or handler, possibly a backoff strategy,
  and a safer broker default than immediate, unbounded retry.

## Skipped

Rows 2, 3, 5, 7, 9, 12, 14, 19 and 28 to 32: already covered by the docs,
specific to one team's conventions, or self-evident.

## Out of scope for the docs

- The survey's library bugs (lock timeout dropping whole seconds, connection
  string not URL-encoding credentials) and library gaps: raise as issues.
- Feedback to individual teams.
- Service names from the survey stay out of the public docs.
