"""The read-only database connection that the readers share."""

import sqlite3
from enum import StrEnum
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import pandas as pd


class Component(StrEnum):
    """A component of the source model, with its name in the database."""

    crustal = "crustal"
    hikurangi = "hikurangi"
    puysegur = "puysegur"
    slab = "slab"


class Connection:
    """A read-only connection to an NSHM database.

    Parameters
    ----------
    db_path : Path or str
        The database file.
    """

    def __init__(self, db_path: Path | str) -> None:
        """Open the database.

        Parameters
        ----------
        db_path : Path or str
            The database file.
        """
        # mode=ro also stops sqlite from creating a missing file.
        self.connection = sqlite3.connect(
            f"{Path(db_path).resolve().as_uri()}?mode=ro", uri=True
        )
        self.connection.row_factory = sqlite3.Row

    def __enter__(self) -> Self:
        """Return the connection.

        Returns
        -------
        Connection
            This connection.
        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the connection.

        Parameters
        ----------
        exc_type : type[BaseException] or None
            The exception type.
        exc_value : BaseException or None
            The exception.
        traceback : TracebackType or None
            The traceback.
        """
        self.close()

    def close(self) -> None:
        """Close the connection."""
        self.connection.close()

    def _frame(self, sql: str, **parameters: Any) -> pd.DataFrame:
        """Run a query with named parameters and return the result as a DataFrame."""
        return pd.read_sql_query(sql, self.connection, params=parameters)
