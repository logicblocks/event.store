# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

Two audiences of equal weight, both Python developers:

- **Event-sourcing practitioners** who already know the pattern and are evaluating or adopting this library. They want to see how it maps the ideas they know onto Python, then look things up quickly while building.
- **Developers new to event sourcing** who need the pattern explained before the library makes sense. They arrive through the "Introduction to event sourcing" page and move on to the overview and getting started.

Both read the documentation site at desk and occasionally on a phone, switching between conceptual pages, guides and the generated API reference.

## Product Purpose

`logicblocks.event.store` (PyPI: `logicblocks-event-store`) is eventing infrastructure for event-sourced architectures in Python. You publish events to streams, fold them into state with projectors, store and query those projections, and, when needed, keep state up to date in the background as events arrive.

The documentation site (Starlight on Astro, published at https://logicblocks.github.io/event.store/) is the product's main public surface. Success means a reader can decide whether the library suits them, get it installed, follow the core publish-and-project workflow end to end, and find any public API without leaving the site.

## Positioning

- **Building blocks, not a framework.** The event store, projector, projection store and event broker are separate pieces adopted incrementally; nothing forces a whole architecture on the user.
- **PostgreSQL-native, no extra infrastructure.** Production runs on PostgreSQL alone, including the distributed event broker. No separate event database or message bus.
- **asyncio-first and typed.** Built on asyncio for Python 3.13+, with strong typing throughout.
- **Projections as a first-class store.** Projections are saved, loaded and searched with a rich query language, not just derived on the fly.

## Operating Context

- Developers install with `pip install logicblocks-event-store`, use the in-memory adapters in tests and experiments, and the PostgreSQL adapters in production.
- The docs site is built from this repository (`docs/`) by GitHub Actions through the mise toolchain and deployed to GitHub Pages. `mise run docs:serve` previews locally.
- The API reference is generated at build time from the source, covering every package's `__all__`; it is never hand-written or committed.
- The changelog and contributing pages are rendered from the root `CHANGELOG.md` and `CONTRIBUTING.md`.
- Conceptual pages share one running example: the shopping cart `cart-42`.

## Capabilities and Constraints

- Core capabilities: streams, categories and the log (append-only, bi-temporal, arbitrary payloads and metadata); optimistic concurrency via composable write conditions; projectors and the projection store with its query language; asynchronous processing via an event broker, subscribers and consumer state on one node or distributed; in-memory and PostgreSQL storage behind adapter interfaces users can implement; testing utilities (builders, random data generators, static clocks).
- Terminology to keep: stream, category, log, event source, projector, projection, write condition, event broker, subscriber, storage adapter.
- Packages under `logicblocks.event`: `store`, `types`, `projection`, `processing`, `persistence`, `query`, `sources`, `testing`, `utils`.
- The library is pre-1.0 (currently `0.1.12a14`, alpha).
- Docs must work in light and dark modes and on a phone; "Edit this page" appears on hand-written pages only.

## Brand Commitments

No brand commitments are binding yet. Current facts on hand, recorded without making them binding:

- Product name `logicblocks.event.store`, published under the `logicblocks` GitHub organisation; logo at `docs/src/assets/logicblocks-icon.png`.
- The home page and footer credit "Built by Atomic Innovation" (https://go-atomic.io/), with an Atomic icon at `docs/src/assets/atomic-icon.png`.
- Documentation voice in practice: plain, direct, second person, British English.

## Evidence on Hand

- Working code examples in `README.md` and across the guides.
- Interactive explanatory components on the event sourcing and overview pages (`docs/src/components/event-sourcing/`, `docs/src/components/overview/`).
- Social image at `docs/public/event-sourcing-social.png`.
- No testimonials, named production users, benchmarks or case studies exist. Do not invent them.

## Product Principles

1. **Serve both audiences without making either wait.** The newcomer gets a gentle on-ramp; the practitioner gets a fast path to how the library works and to the reference.
2. **Show the mechanism, honestly.** Explain what the library actually does, including its limits and in-memory versus PostgreSQL differences, rather than selling it.
3. **Adopt incrementally.** Present the library as pieces you take on as you need them, mirroring its building-block design.
4. **The reference is generated truth.** Documentation of the public API comes from the code so it can never drift.
