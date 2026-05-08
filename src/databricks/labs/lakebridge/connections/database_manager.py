import contextlib
import dataclasses
import logging
from abc import abstractmethod
from types import TracebackType
from typing import Any
from collections.abc import Sequence, Set

import pandas as pd

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine, URL
from sqlalchemy.engine.row import Row
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm.session import Session

from databricks.labs.blueprint.installation import JsonObject

logger = logging.getLogger(__name__)


@dataclasses.dataclass
class FetchResult:
    columns: Set[str]
    rows: Sequence[Row[Any]]

    def to_df(self) -> pd.DataFrame:
        """Create a pandas dataframe based on these results."""
        # Row emulates a named tuple, which Pandas understands natively. So the columns are safely inferred unless
        # we have an empty result-set.
        return pd.DataFrame(data=self.rows) if self.rows else pd.DataFrame(columns=list(self.columns))


class DatabaseConnector(contextlib.AbstractContextManager):
    @abstractmethod
    def _connect(self) -> Engine:
        pass

    @abstractmethod
    def fetch(self, query: str) -> FetchResult:
        pass

    @abstractmethod
    def close(self) -> None:
        pass


class _BaseConnector(DatabaseConnector):
    def __init__(self, config: JsonObject):
        self.config = config
        self.engine: Engine = self._connect()

    def _connect(self) -> Engine:
        raise NotImplementedError("Subclasses should implement this method")

    def close(self) -> None:
        self.engine.dispose()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def fetch(self, query: str) -> FetchResult:
        if not self.engine:
            raise ConnectionError("Not connected to the database.")

        with Session(self.engine) as session, session.begin():
            result = session.execute(text(query))
            return FetchResult(result.keys(), result.fetchall())


def _create_connector(db_type: str, config: JsonObject) -> DatabaseConnector:
    connectors = {
        "snowflake": SnowflakeConnector,
        "mssql": MSSQLConnector,
        "tsql": MSSQLConnector,
        "synapse": MSSQLConnector,  # Synapse uses MSSQL protocol
    }

    connector_class = connectors.get(db_type.lower())

    if connector_class is None:
        raise ValueError(f"Unsupported database type: {db_type}")

    return connector_class(config)


class SnowflakeConnector(_BaseConnector):
    def _connect(self) -> Engine:
        try:
            # Side-effect import: registers the 'snowflake://' SQLAlchemy dialect
            # so `create_engine("snowflake://...")` resolves below.
            import snowflake.sqlalchemy  # type: ignore[import-untyped]  # noqa: F401
            from sqlalchemy import create_engine
        except ImportError as e:
            raise ImportError(
                "Snowflake connector requires 'snowflake-connector-python' and 'snowflake-sqlalchemy'. "
                "Install with: pip install snowflake-connector-python snowflake-sqlalchemy"
            ) from e

        from databricks.labs.lakebridge.connections.snowflake_utils import parse_snowflake_account

        # Extract connection details from config. The SDK types JSON values loosely;
        # narrow to a plain dict so the dict-style accesses below typecheck.
        raw = self.config.get("connection", self.config)
        connection_config: dict[str, Any] = raw if isinstance(raw, dict) else dict(self.config)

        account = parse_snowflake_account(str(connection_config["account"]))
        user = str(connection_config["user"])
        warehouse = str(connection_config.get("warehouse", "COMPUTE_WH"))
        database = str(connection_config.get("database", "SNOWFLAKE"))
        schema = str(connection_config.get("schema", "ACCOUNT_USAGE"))
        role = str(connection_config.get("role", "ACCOUNTADMIN"))
        authenticator = str(connection_config.get("authenticator", "password"))

        # Build Snowflake SQLAlchemy URL based on authentication method
        if authenticator == "externalbrowser":
            # For external browser authentication, don't include password in URL
            snowflake_url = (
                f"snowflake://{user}@{account}/"
                f"{database}/{schema}?warehouse={warehouse}&role={role}&authenticator=externalbrowser"
            )
        else:
            # For password authentication
            password = str(connection_config["password"])
            snowflake_url = (
                f"snowflake://{user}:{password}@{account}/" f"{database}/{schema}?warehouse={warehouse}&role={role}"
            )

        engine = create_engine(snowflake_url)
        # Force a real connection now so PAT/network-policy failures surface with
        # actionable guidance instead of in the middle of pipeline execution.
        try:
            with engine.connect():
                pass
        except Exception as e:
            self._raise_friendly_connect_error(e)
        return engine

    @staticmethod
    def _raise_friendly_connect_error(error: Exception) -> None:
        msg = str(error)
        # TODO: switch back to https://databrickslabs.github.io/lakebridge/docs/assessment/profiler/snowflake
        # once the feature/snowflake-profiler PR merges and the docs site rebuilds.
        docs_url = (
            "https://github.com/databrickslabs/lakebridge/blob/feature/snowflake-profiler/"
            "docs/lakebridge/docs/assessment/profiler/snowflake.mdx"
        )
        if "Network policy is required" in msg or "IP not allowed" in msg or "390422" in msg:
            raise ConnectionError(
                "Snowflake rejected the connection because of a network policy.\n"
                "  - If no policy is attached to the account or user, Snowflake still requires the PAT to have one.\n"
                "  - Quick fix: in Snowsight, open the PAT's '...' menu and choose 'Bypass requirement for network policy' "
                "(max 24h). Full walkthrough: " + docs_url + "#part-3--bypass-the-network-policy-temporary\n"
                f"  - Original error: {msg}"
            ) from error
        if "Invalid OAuth access token" in msg or "Incorrect username or password" in msg:
            raise ConnectionError(
                "Snowflake rejected the credentials. The PAT may be expired, revoked, mistyped, or for a different user.\n"
                f"  - Regenerate a token: {docs_url}#part-2--create-a-personal-access-token\n"
                f"  - Original error: {msg}"
            ) from error
        raise


class MSSQLConnector(_BaseConnector):
    def _connect(self) -> Engine:
        auth_type = self.config.get('auth_type', 'sql_authentication')
        db_name = str(self.config.get('database'))

        query_params: dict[str, str] = {
            "driver": str(self.config['driver']),
            "loginTimeout": "30",
        }

        if auth_type == "ad_passwd_authentication":
            query_params = {
                **query_params,
                "authentication": "ActiveDirectoryPassword",
            }
        elif auth_type == "spn_authentication":
            raise NotImplementedError("SPN Authentication not implemented yet")

        connection_string = URL.create(
            drivername="mssql+pyodbc",
            username=str(self.config['user']),
            password=str(self.config['password']),
            host=str(self.config['server']),
            port=int(str(self.config.get('port', '1433'))),
            database=db_name,
            query=query_params,
        )
        return create_engine(connection_string)


class DatabaseManager:
    def __init__(self, db_type: str, config: JsonObject):
        self.connector = _create_connector(db_type, config)

    def __enter__(self) -> "DatabaseManager":
        """Support context manager protocol for resource management."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Clean up connector resources when exiting context."""
        self.connector.__exit__(exc_type, exc_val, exc_tb)

    def fetch(self, query: str) -> FetchResult:
        try:
            return self.connector.fetch(query)
        except OperationalError as e:
            error_msg = f"Error connecting to the database: {e}"
            logger.error(error_msg)
            raise ConnectionError(error_msg) from e

    def check_connection(self) -> bool:
        query = "SELECT 101 AS test_column"
        result = self.fetch(query)
        if result is None:
            return False
        return result.rows[0][0] == 101
