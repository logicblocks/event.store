import warnings

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from logicblocks.event.persistence.postgres import ConnectionSettings

SINGLETON_CONNECTION_SETTINGS_DEPRECATION_MESSAGE = (
    "'connection_settings' is unused by the singleton event broker; omit it"
)

fake_connection_settings = ConnectionSettings(
    host="fake",
    port=1234,
    dbname="db",
    user="user",
    password="supersecret",
)


def unopened_connection_pool() -> AsyncConnectionPool[AsyncConnection]:
    return AsyncConnectionPool[AsyncConnection](
        fake_connection_settings.to_connection_string(), open=False
    )


def summarise_warnings(
    caught: list[warnings.WarningMessage],
) -> list[tuple[type[Warning], str, str]]:
    return [
        (warning.category, str(warning.message), warning.filename)
        for warning in caught
    ]
