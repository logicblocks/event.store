import asyncio
from datetime import timedelta
from types import NoneType

from structlog.types import FilteringBoundLogger

from logicblocks.event.sources.factory.base import EventSourceFactory
from logicblocks.event.types import Event

from ....process import ProcessStatus
from ....services import (
    CallableService,
    ErrorHandler,
    ErrorHandlingService,
    RetryErrorHandler,
)
from ...base import EventBroker
from ...logger import default_logger
from ...subscribers import EventSubscriberStore
from ...types import EventSubscriber

DEFAULT_DISTRIBUTION_INTERVAL = timedelta(seconds=60)


def log_event_name(event: str) -> str:
    return f"event.processing.broker.{event}"


class SingletonEventBroker[E: Event](EventBroker[E]):
    """An event broker that allocates event sources on a single node.

    While running, the broker repeatedly passes every registered subscriber
    each of the event sources it requested, waiting for the distribution
    interval between rounds. No coordination takes place between nodes, so
    each subscriber receives all of its requested event sources, and
    receives them again on every round. Sources are never withdrawn.

    Args:
        node_id: The ID of the node on which the broker runs.
        event_subscriber_store: The store holding registered subscribers.
        event_source_factory: The factory used to construct event sources
            from the subscribers' requested identifiers.
        error_handler: The handler for errors raised during execution.
            Defaults to a `RetryErrorHandler`.
        logger: The logger to use.
        distribution_interval: The time to wait between distribution rounds.
            Defaults to 60 seconds.
    """

    def __init__(
        self,
        node_id: str,
        event_subscriber_store: EventSubscriberStore[E],
        event_source_factory: EventSourceFactory[E],
        error_handler: ErrorHandler[NoneType] = RetryErrorHandler(),
        logger: FilteringBoundLogger = default_logger,
        distribution_interval: timedelta = DEFAULT_DISTRIBUTION_INTERVAL,
    ):
        self._node_id = node_id
        self._event_subscriber_store = event_subscriber_store
        self._event_source_factory = event_source_factory
        self._logger = logger.bind(node=node_id)
        self._distribution_interval = distribution_interval
        self._status = ProcessStatus.INITIALISED
        self._error_handling_service = ErrorHandlingService(
            service=CallableService(self._do_execute),
            error_handler=error_handler,
        )

    @property
    def status(self) -> ProcessStatus:
        return self._status

    async def register(self, subscriber: EventSubscriber[E]) -> None:
        await self._event_subscriber_store.add(subscriber)

    async def execute(self) -> None:
        """Run the broker until cancelled, distributing event sources.

        Errors are handled by the configured error handler.
        """
        return await self._error_handling_service.execute()

    async def _do_execute(self) -> None:
        distribution_interval_seconds = (
            self._distribution_interval.total_seconds()
        )

        await self._logger.ainfo(
            log_event_name("starting"),
            distribution_interval_seconds=distribution_interval_seconds,
        )
        self._status = ProcessStatus.STARTING

        try:
            await self._logger.ainfo(log_event_name("running"))
            self._status = ProcessStatus.RUNNING
            while True:
                subscribers = await self._event_subscriber_store.list()
                for subscriber in subscribers:
                    for source in subscriber.subscription_requests:
                        await subscriber.accept(
                            self._event_source_factory.construct(source)
                        )

                await asyncio.sleep(distribution_interval_seconds)

        except asyncio.CancelledError:
            await self._logger.ainfo(log_event_name("stopped"))
            self._status = ProcessStatus.STOPPED
            raise
        except BaseException:
            await self._logger.aexception(log_event_name("failed"))
            self._status = ProcessStatus.ERRORED
            raise
