import warnings
from collections.abc import Callable
from datetime import timedelta
from typing import cast

import pytest
from logicblocks.event.testsupport.broker_factories import (
    SINGLETON_CONNECTION_SETTINGS_DEPRECATION_MESSAGE,
    fake_connection_settings,
    summarise_warnings,
    unopened_connection_pool,
)
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from logicblocks.event.processing import EventBroker, RetryErrorHandler
from logicblocks.event.processing.broker.strategies.singleton import (
    SingletonEventBroker,
    SingletonEventBrokerSettings,
    make_postgres_singleton_event_broker,
)
from logicblocks.event.processing.broker.strategies.singleton.factories import (
    PostgresSingletonEventBrokerBuilder,
)
from logicblocks.event.store import PostgresEventStorageAdapter
from logicblocks.event.store.adapters import InMemoryEventStorageAdapter
from logicblocks.event.testing import data
from logicblocks.event.types import StoredEvent

untyped_make_postgres_singleton_event_broker = cast(
    Callable[..., EventBroker[StoredEvent]],
    make_postgres_singleton_event_broker,
)

type LegacyCall = Callable[
    [AsyncConnectionPool[AsyncConnection], SingletonEventBrokerSettings],
    EventBroker[StoredEvent],
]

legacy_calls: dict[str, LegacyCall] = {
    "keyword": lambda pool, settings: make_postgres_singleton_event_broker(
        node_id=data.random_node_id(),
        connection_settings=fake_connection_settings,
        connection_pool=pool,
        settings=settings,
    ),
    "positional": lambda pool, settings: (
        untyped_make_postgres_singleton_event_broker(
            data.random_node_id(), fake_connection_settings, pool, settings
        )
    ),
    "positional_with_every_argument": lambda pool, settings: (
        untyped_make_postgres_singleton_event_broker(
            data.random_node_id(),
            fake_connection_settings,
            pool,
            settings,
            None,
            RetryErrorHandler(),
        )
    ),
    "positional_then_keywords": lambda pool, settings: (
        untyped_make_postgres_singleton_event_broker(
            data.random_node_id(),
            fake_connection_settings,
            connection_pool=pool,
            settings=settings,
        )
    ),
    "positional_pool_then_keyword_settings": lambda pool, settings: (
        untyped_make_postgres_singleton_event_broker(
            data.random_node_id(),
            fake_connection_settings,
            pool,
            settings=settings,
        )
    ),
    "positional_none": lambda pool, settings: (
        untyped_make_postgres_singleton_event_broker(
            data.random_node_id(), None, pool, settings
        )
    ),
}


class TestSingletonEventBrokerSettings:
    def test_defaults_distribution_interval_to_sixty_seconds(self):
        settings = SingletonEventBrokerSettings()

        assert settings.distribution_interval == timedelta(seconds=60)


class TestPostgresSingletonEventBrokerBuilder:
    def test_prepares_postgres_adapter_on_pool_without_connection_settings(
        self,
    ):
        connection_pool = unopened_connection_pool()

        builder = PostgresSingletonEventBrokerBuilder(
            data.random_node_id()
        ).prepare(connection_pool, None)

        storage_adapter = builder.event_source_factory.storage_adapter

        assert (
            isinstance(storage_adapter, PostgresEventStorageAdapter)
            and storage_adapter.connection_pool is connection_pool
        )

    def test_prepares_supplied_adapter_without_connection_settings(self):
        adapter = InMemoryEventStorageAdapter()

        builder = PostgresSingletonEventBrokerBuilder(
            data.random_node_id()
        ).prepare(unopened_connection_pool(), adapter)

        assert builder.event_source_factory.storage_adapter is adapter


class TestMakePostgresSingletonEventBroker:
    def test_makes_singleton_broker_without_connection_settings(self):
        broker = make_postgres_singleton_event_broker(
            node_id=data.random_node_id(),
            connection_pool=unopened_connection_pool(),
            settings=SingletonEventBrokerSettings(),
        )

        assert isinstance(broker, SingletonEventBroker)

    def test_makes_singleton_broker_from_positional_args_without_connection_settings(
        self,
    ):
        broker = make_postgres_singleton_event_broker(
            data.random_node_id(),
            unopened_connection_pool(),
            SingletonEventBrokerSettings(),
        )

        assert isinstance(broker, SingletonEventBroker)

    def test_writes_no_warnings_when_connection_settings_omitted(self):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            make_postgres_singleton_event_broker(
                node_id=data.random_node_id(),
                connection_pool=unopened_connection_pool(),
                settings=SingletonEventBrokerSettings(),
            )

        assert summarise_warnings(caught) == []

    def test_names_itself_when_required_argument_missing(self):
        with pytest.raises(
            TypeError,
            match=(
                r"^make_postgres_singleton_event_broker\(\) missing 1 "
                r"required positional argument: 'settings'$"
            ),
        ):
            untyped_make_postgres_singleton_event_broker(
                data.random_node_id(), unopened_connection_pool()
            )

    @pytest.mark.parametrize(
        "legacy_call", legacy_calls.values(), ids=legacy_calls.keys()
    )
    def test_makes_singleton_broker_from_legacy_call_for_backwards_compatibility(
        self, legacy_call: LegacyCall
    ):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            broker = legacy_call(
                unopened_connection_pool(), SingletonEventBrokerSettings()
            )

        assert isinstance(broker, SingletonEventBroker)

    @pytest.mark.parametrize(
        "legacy_call", legacy_calls.values(), ids=legacy_calls.keys()
    )
    def test_writes_one_deprecation_warning_at_caller_for_legacy_call(
        self, legacy_call: LegacyCall
    ):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            legacy_call(
                unopened_connection_pool(), SingletonEventBrokerSettings()
            )

        assert summarise_warnings(caught) == [
            (
                DeprecationWarning,
                SINGLETON_CONNECTION_SETTINGS_DEPRECATION_MESSAGE,
                __file__,
            )
        ]
