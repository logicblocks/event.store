import warnings
from datetime import timedelta
from uuid import uuid4

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from logicblocks.event.persistence.postgres import ConnectionSettings
from logicblocks.event.processing import (
    EventBrokerStorageType,
    EventBrokerType,
    SingletonEventBroker,
    SingletonEventBrokerSettings,
    make_event_broker,
)
from logicblocks.event.processing.broker.factories import (
    SingletonEventBrokerTypeType,
)
from logicblocks.event.store.adapters import InMemoryEventStorageAdapter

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


def do_stuff(broker_type: SingletonEventBrokerTypeType):
    return make_event_broker(
        node_id=str(uuid4()),
        broker_type=broker_type,
        storage_type=EventBrokerStorageType.InMemory,
        settings=SingletonEventBrokerSettings(
            distribution_interval=timedelta(seconds=10)
        ),
        adapter=InMemoryEventStorageAdapter(),
    )


class TestEventBrokerFactories:
    def test_make_event_broker_makes_singleton_in_memory_broker(self):
        broker = do_stuff(EventBrokerType.Singleton)
        assert broker is not None
        assert isinstance(broker, SingletonEventBroker)

    def test_make_event_broker_makes_singleton_postgres_broker_without_connection_settings(
        self,
    ):
        broker = make_event_broker(
            node_id=str(uuid4()),
            broker_type=EventBrokerType.Singleton,
            storage_type=EventBrokerStorageType.Postgres,
            settings=SingletonEventBrokerSettings(),
            connection_pool=make_connection_pool(),
        )

        assert isinstance(broker, SingletonEventBroker)

    def test_make_event_broker_writes_no_warnings_for_singleton_postgres_broker_without_connection_settings(
        self,
    ):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            make_event_broker(
                node_id=str(uuid4()),
                broker_type=EventBrokerType.Singleton,
                storage_type=EventBrokerStorageType.Postgres,
                settings=SingletonEventBrokerSettings(),
                connection_pool=make_connection_pool(),
            )

        assert summarise(caught) == []

    def test_make_event_broker_makes_singleton_postgres_broker_with_connection_settings_for_backwards_compatibility(
        self,
    ):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            broker = make_event_broker(
                node_id=str(uuid4()),
                broker_type=EventBrokerType.Singleton,
                storage_type=EventBrokerStorageType.Postgres,
                settings=SingletonEventBrokerSettings(),
                connection_settings=connection_settings,
                connection_pool=make_connection_pool(),
            )

        assert isinstance(broker, SingletonEventBroker)

    def test_make_event_broker_writes_deprecation_warning_when_connection_settings_used_for_singleton_postgres_broker(
        self,
    ):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            make_event_broker(
                node_id=str(uuid4()),
                broker_type=EventBrokerType.Singleton,
                storage_type=EventBrokerStorageType.Postgres,
                settings=SingletonEventBrokerSettings(),
                connection_settings=connection_settings,
                connection_pool=make_connection_pool(),
            )

        assert summarise(caught) == [
            (
                DeprecationWarning,
                CONNECTION_SETTINGS_DEPRECATION_MESSAGE,
                __file__,
            )
        ]
