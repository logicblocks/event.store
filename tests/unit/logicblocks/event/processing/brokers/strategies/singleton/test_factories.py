import warnings

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from logicblocks.event.persistence.postgres import ConnectionSettings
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

CONNECTION_SETTINGS_DEPRECATION_MESSAGE = (
    "'connection_settings' is unused by the singleton event broker; omit it"
)

connection_settings = ConnectionSettings(
    host="fake",
    port=1234,
    dbname="db",
    user="user",
    password="supersecret",
)


def make_connection_pool() -> AsyncConnectionPool[AsyncConnection]:
    return AsyncConnectionPool[AsyncConnection](
        connection_settings.to_connection_string(), open=False
    )


def summarise(
    caught: list[warnings.WarningMessage],
) -> list[tuple[type[Warning], str, str]]:
    return [
        (warning.category, str(warning.message), warning.filename)
        for warning in caught
    ]


class TestPostgresSingletonEventBrokerBuilder:
    def test_prepares_postgres_adapter_on_pool_without_connection_settings(
        self,
    ):
        connection_pool = make_connection_pool()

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
        ).prepare(make_connection_pool(), adapter)

        assert builder.event_source_factory.storage_adapter is adapter


class TestMakePostgresSingletonEventBroker:
    def test_makes_singleton_broker_without_connection_settings(self):
        broker = make_postgres_singleton_event_broker(
            node_id=data.random_node_id(),
            connection_pool=make_connection_pool(),
            settings=SingletonEventBrokerSettings(),
        )

        assert isinstance(broker, SingletonEventBroker)

    def test_makes_singleton_broker_from_positional_args_without_connection_settings(
        self,
    ):
        broker = make_postgres_singleton_event_broker(
            data.random_node_id(),
            make_connection_pool(),
            SingletonEventBrokerSettings(),
        )

        assert isinstance(broker, SingletonEventBroker)

    def test_writes_no_warnings_when_connection_settings_omitted(self):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            make_postgres_singleton_event_broker(
                node_id=data.random_node_id(),
                connection_pool=make_connection_pool(),
                settings=SingletonEventBrokerSettings(),
            )

        assert summarise(caught) == []

    def test_makes_singleton_broker_with_connection_settings_kwarg_for_backwards_compatibility(
        self,
    ):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            broker = make_postgres_singleton_event_broker(
                node_id=data.random_node_id(),
                connection_settings=connection_settings,
                connection_pool=make_connection_pool(),
                settings=SingletonEventBrokerSettings(),
            )

        assert isinstance(broker, SingletonEventBroker)

    def test_writes_deprecation_warning_when_connection_settings_kwarg_is_used(
        self,
    ):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            make_postgres_singleton_event_broker(
                node_id=data.random_node_id(),
                connection_settings=connection_settings,
                connection_pool=make_connection_pool(),
                settings=SingletonEventBrokerSettings(),
            )

        assert summarise(caught) == [
            (
                DeprecationWarning,
                CONNECTION_SETTINGS_DEPRECATION_MESSAGE,
                __file__,
            )
        ]

    def test_makes_singleton_broker_with_connection_settings_positional_arg_for_backwards_compatibility(
        self,
    ):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            broker = make_postgres_singleton_event_broker(
                data.random_node_id(),
                connection_settings,
                make_connection_pool(),
                SingletonEventBrokerSettings(),
            )

        assert isinstance(broker, SingletonEventBroker)

    def test_writes_deprecation_warning_when_connection_settings_positional_arg_is_used(
        self,
    ):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            make_postgres_singleton_event_broker(
                data.random_node_id(),
                connection_settings,
                make_connection_pool(),
                SingletonEventBrokerSettings(),
            )

        assert summarise(caught) == [
            (
                DeprecationWarning,
                CONNECTION_SETTINGS_DEPRECATION_MESSAGE,
                __file__,
            )
        ]
