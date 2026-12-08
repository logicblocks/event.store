import asyncio
import threading
from abc import ABC, abstractmethod
from asyncio import Future, Task
from collections.abc import Mapping, Sequence
from contextlib import suppress
from types import TracebackType
from typing import Any, Self, override
from uuid import uuid4

import uvloop

from ..process import (
    HasProcessStatus,
    ProcessStatus,
)
from .deferred_future import DeferredFuture
from .types import (
    ExecutionMode,
    IsolationMode,
    ManagedServiceState,
    Service,
    ServiceDefinition,
)


class ExecutableManagedServiceState[T](
    ManagedServiceState[T], ServiceDefinition[T]
):
    """Registration of a service with a `ServiceManager`."""

    def __init__(
        self,
        service: Service[T],
        name: str,
        execution_mode: ExecutionMode,
        isolation_mode: IsolationMode,
    ):
        self._service = service
        self._name = name
        self._execution_mode = execution_mode
        self._isolation_mode = isolation_mode
        self._future: DeferredFuture[T] = DeferredFuture(name)

    @property
    def service(self) -> Service[T]:
        return self._service

    @property
    def name(self) -> str:
        return self._name

    @property
    def execution_mode(self) -> ExecutionMode:
        return self._execution_mode

    @property
    def isolation_mode(self) -> IsolationMode:
        return self._isolation_mode

    @property
    def service_status(self) -> ProcessStatus:
        return (
            self._service.status
            if isinstance(self._service, HasProcessStatus)
            else ProcessStatus.UNKNOWN
        )

    @property
    def future(self) -> DeferredFuture[T]:
        return self._future

    def coroutine(self):
        return self._service.execute()

    def register_future(self, fut: Future[T]):
        self._future._resolve(fut)

    def __repr__(self):
        return (
            f"{self.__class__.__name__}("
            f"name={self.name}, "
            f"service={self._service!r}, "
            f"execution_mode={self.execution_mode}, "
            f"isolation_mode={self.isolation_mode}"
            ")"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ManagedServiceState):
            return NotImplemented

        return (
            self.name == other.name
            and self._service == other.service
            and self.execution_mode == other.execution_mode
            and self.isolation_mode == other.isolation_mode
        )

    def __hash__(self) -> int:
        return hash((self.name, self.execution_mode, self.isolation_mode))


class ServiceExecutor(ABC):
    """Base class for executors that run services."""

    @abstractmethod
    async def start(self) -> Self:
        raise NotImplementedError

    @abstractmethod
    async def schedule[R = Any](
        self, definition: ServiceDefinition[R]
    ) -> Future[R]:
        raise NotImplementedError

    @abstractmethod
    async def stop(self) -> Self:
        raise NotImplementedError


class MainThreadServiceExecutor(ServiceExecutor):
    """Runs services as tasks on the current event loop."""

    def __init__(self):
        self.service_tasks: set[Task[Any]] = set()

    @override
    async def start(self) -> Self:
        return self

    @override
    async def schedule[R = Any](
        self, definition: ServiceDefinition[R]
    ) -> Future[R]:
        task = asyncio.create_task(definition.coroutine())

        self.service_tasks.add(task)

        task.add_done_callback(self.service_tasks.discard)

        return task

    @override
    async def stop(self) -> Self:
        for task in self.service_tasks:
            task.cancel()
        await asyncio.gather(*self.service_tasks, return_exceptions=True)
        return self


def _raise(exception: BaseException):
    raise exception


class IsolatedThreadServiceExecutor(ServiceExecutor):
    """Runs services on an event loop in a separate thread.

    A `SystemExit` raised on that loop is raised again on the caller's loop,
    as it would be for a service on the caller's loop.
    """

    def __init__(self):
        self._loop = uvloop.new_event_loop()
        self._caller_loop: asyncio.AbstractEventLoop | None = None
        self._stopping = threading.Event()
        # Daemon, so that a loop that was never stopped can't keep the
        # process alive after the caller's loop has exited.
        self._thread = threading.Thread(
            target=self._run_event_loop, daemon=True
        )

    @override
    async def start(self) -> Self:
        self._caller_loop = asyncio.get_running_loop()
        self._thread.start()
        return self

    @override
    async def schedule[R = Any](
        self, definition: ServiceDefinition[R]
    ) -> Future[R]:
        return asyncio.wrap_future(
            asyncio.run_coroutine_threadsafe(
                definition.coroutine(), self._loop
            )
        )

    @override
    async def stop(self) -> Self:
        await asyncio.wrap_future(
            asyncio.run_coroutine_threadsafe(
                self._shutdown_services(), self._loop
            )
        )
        self._stopping.set()
        self._loop.call_soon_threadsafe(self._loop.stop)
        await asyncio.to_thread(self._thread.join)
        self._loop.close()
        return self

    def _run_event_loop(self):
        asyncio.set_event_loop(self._loop)
        while True:
            try:
                self._loop.run_forever()
            except SystemExit as exception:
                # The exit escaped run_forever, possibly taking a pending
                # stop request with it, so stop only if one was made.
                self._forward_to_caller(exception)
                if self._stopping.is_set():
                    return
            else:
                return

    def _forward_to_caller(self, exception: SystemExit):
        if self._caller_loop is None:
            return
        # The caller's loop is already closed if the process is exiting.
        with suppress(RuntimeError):
            self._caller_loop.call_soon_threadsafe(_raise, exception)

    async def _shutdown_services(self):
        service_tasks = [
            task
            for task in asyncio.all_tasks(self._loop)
            if task is not asyncio.current_task()
        ]
        for task in service_tasks:
            task.cancel()
        await asyncio.gather(*service_tasks, return_exceptions=True)


class IsolationModeAwareServiceExecutor(ServiceExecutor):
    """Routes each service to an executor based on its isolation mode."""

    def __init__(self):
        self._main_executor = MainThreadServiceExecutor()
        self._shared_executor = IsolatedThreadServiceExecutor()
        self._all_executors: list[ServiceExecutor] = [
            self._main_executor,
            self._shared_executor,
        ]

    async def start(self) -> Self:
        await asyncio.gather(
            *[executor.start() for executor in self._all_executors]
        )
        return self

    async def schedule[R = Any](
        self, definition: ServiceDefinition[R]
    ) -> Future[R]:
        match definition.isolation_mode:
            case IsolationMode.MAIN_THREAD:
                return await self._main_executor.schedule(definition)
            case IsolationMode.SHARED_THREAD:
                return await self._shared_executor.schedule(definition)
            case IsolationMode.DEDICATED_THREAD:
                dedicated_executor = await self._prepare_dedicated_executor()
                return await dedicated_executor.schedule(definition)

    async def stop(self) -> Self:
        await asyncio.gather(
            *[executor.stop() for executor in self._all_executors]
        )
        return self

    async def _prepare_dedicated_executor(self):
        executor = IsolatedThreadServiceExecutor()
        await executor.start()

        self._all_executors.append(executor)

        return executor


class ServiceManager:
    """Registers, starts and stops a collection of services.

    Services are registered with an execution mode and an isolation mode,
    and are all scheduled when the manager starts. The manager can be used
    as an asynchronous context manager, starting on entry and stopping on
    exit.
    """

    def __init__(self):
        self._service_states: dict[
            str, ExecutableManagedServiceState[Any]
        ] = {}
        self._stop_on_signals: list[int] = []
        self._service_executor = IsolationModeAwareServiceExecutor()

    @property
    def services(self) -> Mapping[str, ManagedServiceState[Any]]:
        """The state of each registered service, keyed by name."""
        return dict(self._service_states)

    def service(self, name: str) -> ManagedServiceState[Any] | None:
        """Return the state of the named service, or `None` if not found.

        Args:
            name: The name of the service.
        """
        return self._service_states.get(name)

    def _generate_default_service_name(self, service: Service[Any]) -> str:
        return uuid4().hex

    def register[T](
        self,
        service: Service[T],
        *,
        name: str | None = None,
        execution_mode: ExecutionMode = ExecutionMode.BACKGROUND,
        isolation_mode: IsolationMode = IsolationMode.MAIN_THREAD,
    ) -> Self:
        """Register a service to be run when the manager starts.

        Args:
            service: The service to register.
            name: The unique name of the service. Defaults to a random
                identifier.
            execution_mode: Whether `start` waits for the service to
                finish.
            isolation_mode: Which thread and event loop to run the service
                on.

        Returns:
            this manager, for chaining.

        Raises:
            ValueError: If a service with the same name is already
                registered.
        """
        name = name or self._generate_default_service_name(service)

        if name in self._service_states:
            raise ValueError(
                f"Service with name '{name}' is already registered."
            )

        self._service_states[name] = ExecutableManagedServiceState[T](
            service=service,
            name=name,
            execution_mode=execution_mode,
            isolation_mode=isolation_mode,
        )

        return self

    def stop_on(self, signals: Sequence[int]) -> Self:
        """Stop the manager when any of the given signals is received.

        Signal handlers are installed on the event loop when the manager
        starts.

        Args:
            signals: The signal numbers to stop on.

        Returns:
            this manager, for chaining.
        """
        self._stop_on_signals = [*self._stop_on_signals, *signals]
        return self

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_value: BaseException | None = None,
        traceback: TracebackType | None = None,
    ) -> bool:
        await self.stop()
        return False

    async def _execute_service(
        self, state: ExecutableManagedServiceState[Any]
    ):
        fut = await self._service_executor.schedule(state)
        state.register_future(fut)
        return fut

    async def start(self) -> Self:
        """Start all registered services.

        Waits until all `FOREGROUND` services have finished; exceptions they
        raise are not propagated but are available via each service's
        future. `BACKGROUND` services continue running after this returns.

        Returns:
            this manager.
        """
        loop = asyncio.get_event_loop()
        for sig in self._stop_on_signals:
            loop.add_signal_handler(
                sig, lambda: asyncio.create_task(self.stop())
            )

        await self._service_executor.start()

        all_futures = {
            name: await self._execute_service(service_state)
            for name, service_state in self._service_states.items()
        }

        blocking_futures = (
            future
            for name, future in all_futures.items()
            if self._service_states[name].execution_mode
            == ExecutionMode.FOREGROUND
        )

        await asyncio.gather(*blocking_futures, return_exceptions=True)

        return self

    async def stop(self) -> Self:
        """Cancel all running services and shut down their threads.

        Returns:
            this manager.
        """
        await self._service_executor.stop()
        return self
