<p align="center">
  <a href="https://logicblocks.github.io/event.store/">
    <img src="https://raw.githubusercontent.com/logicblocks/event.store/main/docs/src/assets/logicblocks-icon.png" alt="" width="96">
  </a>
</p>

<h1 align="center">logicblocks.event.store</h1>

<p align="center">
  Event sourcing for Python: an asyncio event store, projections and
  background event processing, with in-memory and PostgreSQL storage.
</p>

<p align="center">
  <a href="https://pypi.org/project/logicblocks.event.store/"><img src="https://img.shields.io/pypi/v/logicblocks.event.store?label=PyPI&color=595fc8" alt="PyPI version"></a>
  <a href="https://github.com/logicblocks/event.store/blob/main/pyproject.toml"><img src="https://img.shields.io/python/required-version-toml?tomlFilePath=https%3A%2F%2Fraw.githubusercontent.com%2Flogicblocks%2Fevent.store%2Fmain%2Fpyproject.toml&label=Python&color=595fc8" alt="Python version"></a>
  <a href="https://github.com/logicblocks/event.store/blob/main/LICENSE.md"><img src="https://img.shields.io/pypi/l/logicblocks.event.store?label=Licence&color=595fc8" alt="Licence"></a>
</p>

<p align="center">
  <a href="https://logicblocks.github.io/event.store/"><strong>Documentation</strong></a>
  ·
  <a href="https://logicblocks.github.io/event.store/getting-started/">Getting started</a>
  ·
  <a href="https://logicblocks.github.io/event.store/event-sourcing/">New to event sourcing?</a>
  ·
  <a href="https://logicblocks.github.io/event.store/overview/">Library overview</a>
  ·
  <a href="https://logicblocks.github.io/event.store/reference/store/">API reference</a>
</p>

<p align="center">
  Built and maintained by <a href="https://go-atomic.io/">Atomic Innovation</a>.
</p>

---

Publish events to streams, fold them into state with projectors and, when you
need to, keep that state up to date in the background as events arrive. The
library runs on asyncio throughout, and gives you building blocks rather than
a framework: there's no aggregate or application model to adopt.

Installation
------------

```shell
pip install logicblocks-event-store
```

Requires Python 3.13 or later. The library depends on
[uvloop](https://github.com/MagicStack/uvloop), so it doesn't run on Windows.

Quick example
-------------

```python
import asyncio

from logicblocks.event.projection import Projector
from logicblocks.event.store import EventStore, adapters
from logicblocks.event.types import JsonValue, NewEvent, StreamIdentifier


class ProfileProjector(Projector[StreamIdentifier, dict[str, str]]):
    def initial_state_factory(self) -> dict[str, str]:
        return {}

    def initial_metadata_factory(self) -> JsonValue:
        return {}

    def id_factory(self, state, source: StreamIdentifier) -> str:
        return source.stream

    def profile_created(self, state, event):
        return {**state, "name": event.payload["name"]}

    def date_of_birth_set(self, state, event):
        return {**state, "dob": event.payload["dob"]}


async def main():
    store = EventStore(adapters.InMemoryEventStorageAdapter())
    stream = store.stream(category="profiles", stream="joe.bloggs")

    await stream.publish(
        events=[
            NewEvent(
                name="profile-created",
                payload={"name": "Joe Bloggs"},
                metadata=None,
            ),
            NewEvent(
                name="date-of-birth-set",
                payload={"dob": "1992-07-10"},
                metadata={"actor": "user-123"},
            ),
        ]
    )

    projection = await ProfileProjector().project(source=stream)
    print(projection.state)
    # {'name': 'Joe Bloggs', 'dob': '1992-07-10'}


asyncio.run(main())
```

The library logs through [structlog](https://www.structlog.org/), so you'll
also see a log line for each publish and read; the
[Logging](https://logicblocks.github.io/event.store/guides/logging/) guide shows
how to quieten it. The
[Getting started](https://logicblocks.github.io/event.store/getting-started/)
guide walks through a fuller version of this example.

Features
--------

- **[Streams, categories and the log](https://logicblocks.github.io/event.store/guides/streams-categories-and-logs/)**:
  an append-only log of immutable events, grouped into categories of streams,
  with bi-temporal timestamps and arbitrary payloads and metadata.
- **[Concurrency and write conditions](https://logicblocks.github.io/event.store/guides/concurrency/)**:
  optimistic concurrency through composable write conditions, and configurable
  write serialisation for consistent ordering.
- **[Projections](https://logicblocks.github.io/event.store/guides/projection-store/)**:
  fold events into state with a projector, then save, load and search
  projections with a query language.
- **[Asynchronous processing](https://logicblocks.github.io/event.store/guides/event-processing/)**:
  consume events in the background with an event broker and subscribers, on
  one node or distributed across many.
- **[In-memory and PostgreSQL storage](https://logicblocks.github.io/event.store/guides/postgres/)**:
  in-memory adapters for tests, PostgreSQL adapters for production, and an
  [adapter interface](https://logicblocks.github.io/event.store/guides/custom-storage-adapters/)
  you can implement yourself.
- **[Testing utilities](https://logicblocks.github.io/event.store/guides/testing/)**:
  builders and random data generators for events and projections, and static
  clocks for deterministic timestamps.

How it compares
---------------

- **[eventsourcing](https://github.com/pyeventsourcing/eventsourcing)** is the
  most established event sourcing library for Python. It's built around
  domain-driven design aggregates: you call methods on an aggregate, and the
  library records the events those calls produce. logicblocks.event.store
  treats events as first class instead. You publish them to streams yourself,
  read them back from a stream, a category or the whole log, and fold or
  process them however your domain needs.
- **[KurrentDB](https://www.kurrent.io/)** (formerly EventStoreDB) is a
  dedicated event database that you run as its own server.
  logicblocks.event.store is a library that keeps events in a database you
  already run, with PostgreSQL in production. It isn't affiliated with
  KurrentDB or EventStoreDB.

Built by Atomic
---------------

<a href="https://go-atomic.io/">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/logicblocks/event.store/main/docs/src/assets/atomic-logo-dark.png">
    <img src="https://raw.githubusercontent.com/logicblocks/event.store/main/docs/src/assets/atomic-logo-light.png" alt="Atomic Innovation" width="200">
  </picture>
</a>

[Atomic Innovation](https://go-atomic.io/) builds and maintains
logicblocks.event.store. We help teams design and build event-sourced
systems, working alongside them until they can carry the work on alone. If
you're adopting event sourcing and want a hand,
[get in touch](https://go-atomic.io/contact/).

Contributing
------------

Bug reports and pull requests are welcome on
[GitHub](https://github.com/logicblocks/event.store). See
[CONTRIBUTING.md](https://github.com/logicblocks/event.store/blob/main/CONTRIBUTING.md)
for how to set up a development environment, run the tests and submit changes.
Contributors are expected to follow the
[code of conduct](https://github.com/logicblocks/event.store/blob/main/CODE_OF_CONDUCT.md).

Licence
-------

Copyright &copy; 2025 LogicBlocks Maintainers

Distributed under the terms of the
[MIT Licence](https://github.com/logicblocks/event.store/blob/main/LICENSE.md).
