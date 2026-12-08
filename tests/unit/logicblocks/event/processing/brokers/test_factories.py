import warnings
from datetime import timedelta
from uuid import uuid4

from logicblocks.event.testsupport.broker_factories import (
    SINGLETON_CONNECTION_SETTINGS_DEPRECATION_MESSAGE,
    fake_connection_settings,
    summarise_warnings,
    unopened_connection_pool,
)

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
            connection_pool=unopened_connection_pool(),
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
                connection_pool=unopened_connection_pool(),
            )

        assert summarise_warnings(caught) == []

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
                connection_settings=fake_connection_settings,
                connection_pool=unopened_connection_pool(),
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
                connection_settings=fake_connection_settings,
                connection_pool=unopened_connection_pool(),
            )

        assert summarise_warnings(caught) == [
            (
                DeprecationWarning,
                SINGLETON_CONNECTION_SETTINGS_DEPRECATION_MESSAGE,
                __file__,
            )
        ]
