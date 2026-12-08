import functools
import warnings
from collections.abc import Callable
from pathlib import Path
from types import NoneType
from typing import Any, cast

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from logicblocks.event.persistence.postgres import ConnectionSettings
from logicblocks.event.store import (
    EventStorageAdapter,
    EventStoreEventSourceFactory,
    PostgresEventStorageAdapter,
)
from logicblocks.event.types import StoredEvent

from ....services import ErrorHandler, RetryErrorHandler
from ... import base as broker_base
from ...base import EventBroker
from .builder import (
    SingletonEventBrokerBuilder,
    SingletonEventBrokerDependencies,
    SingletonEventBrokerSettings,
)


class InMemorySingletonEventBrokerBuilder(
    SingletonEventBrokerBuilder[(EventStorageAdapter,)]
):
    """Builder for singleton event brokers reading from a given adapter."""

    def dependencies(
        self, adapter: EventStorageAdapter
    ) -> SingletonEventBrokerDependencies:
        return SingletonEventBrokerDependencies(
            event_source_factory=EventStoreEventSourceFactory(adapter=adapter)
        )


class PostgresSingletonEventBrokerBuilder(
    SingletonEventBrokerBuilder[
        (
            AsyncConnectionPool[AsyncConnection],
            EventStorageAdapter | None,
        )
    ]
):
    """Builder for singleton event brokers backed by Postgres.

    Event sources are read from the given adapter, or from a
    `PostgresEventStorageAdapter` on the connection pool if none is given.
    """

    def dependencies(
        self,
        connection_pool: AsyncConnectionPool[AsyncConnection],
        adapter: EventStorageAdapter | None = None,
    ) -> SingletonEventBrokerDependencies:
        event_storage_adapter = adapter or PostgresEventStorageAdapter(
            connection_source=connection_pool
        )
        return SingletonEventBrokerDependencies(
            event_source_factory=EventStoreEventSourceFactory(
                adapter=event_storage_adapter
            )
        )


def make_in_memory_singleton_event_broker(
    node_id: str,
    settings: SingletonEventBrokerSettings,
    adapter: EventStorageAdapter,
    error_handler: ErrorHandler[NoneType] = RetryErrorHandler(),
) -> EventBroker[StoredEvent]:
    """Construct a singleton event broker reading from the given adapter.

    Args:
        node_id: The ID of the node on which the broker runs.
        settings: The settings for the broker.
        adapter: The storage adapter from which event sources are read.
        error_handler: The handler for errors raised during execution.

    Returns:
        the constructed event broker.
    """
    return (
        InMemorySingletonEventBrokerBuilder(node_id)
        .prepare(adapter)
        .build(settings, error_handler)
    )


_CONNECTION_SETTINGS_DEPRECATION_MESSAGE = (
    "'connection_settings' is unused by the singleton event broker; omit it"
)

_BROKER_PACKAGE_PATH = str(Path(broker_base.__file__).parent)


def _is_legacy_connection_settings(value: object) -> bool:
    return value is None or isinstance(value, ConnectionSettings)


def _accepts_deprecated_connection_settings[**P, R](
    factory: Callable[P, R],
) -> Callable[P, R]:
    """Warn when `connection_settings` is passed, by keyword or in its
    legacy second positional slot, dropping it from the positional
    arguments so the rest bind as they did before it became optional."""

    @functools.wraps(factory)
    def wrapper(*args: Any, **kwargs: Any) -> R:
        passed_positionally = len(args) > 1 and _is_legacy_connection_settings(
            args[1]
        )
        if passed_positionally:
            args = (args[0], *args[2:])
        if passed_positionally or "connection_settings" in kwargs:
            warnings.warn(
                _CONNECTION_SETTINGS_DEPRECATION_MESSAGE,
                DeprecationWarning,
                skip_file_prefixes=(_BROKER_PACKAGE_PATH,),
            )
        return cast(Callable[..., R], factory)(*args, **kwargs)

    return cast(Callable[P, R], wrapper)


@_accepts_deprecated_connection_settings
def make_postgres_singleton_event_broker(
    node_id: str,
    connection_pool: AsyncConnectionPool[AsyncConnection],
    settings: SingletonEventBrokerSettings,
    adapter: EventStorageAdapter | None = None,
    error_handler: ErrorHandler[NoneType] = RetryErrorHandler(),
    *,
    connection_settings: ConnectionSettings | None = None,
) -> EventBroker[StoredEvent]:
    """Construct a singleton event broker backed by Postgres.

    Args:
        node_id: The ID of the node on which the broker runs.
        connection_pool: The pool used to construct the default adapter.
        settings: The settings for the broker.
        adapter: The storage adapter from which event sources are read.
            Defaults to a `PostgresEventStorageAdapter` on
            `connection_pool`.
        error_handler: The handler for errors raised during execution.
        connection_settings: Deprecated and unused; omit it. Passing it,
            by keyword or as the second positional argument as before it
            became optional, emits a `DeprecationWarning`.

    Returns:
        the constructed event broker.
    """
    return (
        PostgresSingletonEventBrokerBuilder(node_id)
        .prepare(connection_pool, adapter)
        .build(settings, error_handler)
    )
