import os
from collections.abc import AsyncIterator

import pytest_asyncio
from logicblocks.event.testsupport import connection_pool
from psycopg import AsyncConnection, sql

from logicblocks.event.persistence.postgres import ConnectionSettings

admin_connection_settings = ConnectionSettings(
    user="admin",
    password="super-secret",
    host=os.getenv("DB_HOST", "localhost"),
    port=int(os.getenv("DB_PORT", "5432")),
    dbname="some-database",
)

special_user = "special@/:%#? user"
special_password = "special@/:%#? password"


@pytest_asyncio.fixture
async def role_with_special_credentials() -> AsyncIterator[None]:
    async with connection_pool(admin_connection_settings) as pool:
        async with pool.connection() as connection:
            await connection.execute(
                sql.SQL("CREATE ROLE {0} WITH LOGIN PASSWORD {1}").format(
                    sql.Identifier(special_user), sql.Literal(special_password)
                )
            )
        try:
            yield
        finally:
            async with pool.connection() as connection:
                await connection.execute(
                    sql.SQL("DROP ROLE IF EXISTS {0}").format(
                        sql.Identifier(special_user)
                    )
                )


class TestPostgresConnectionSettings:
    async def test_connects_with_special_characters_in_credentials(
        self, role_with_special_credentials: None
    ):
        settings = ConnectionSettings(
            user=special_user,
            password=special_password,
            host=admin_connection_settings.host,
            port=admin_connection_settings.port,
            dbname=admin_connection_settings.dbname,
        )

        async with await AsyncConnection.connect(
            settings.to_connection_string()
        ) as connection:
            cursor = await connection.execute("SELECT current_user")
            row = await cursor.fetchone()

        assert row == (special_user,)
