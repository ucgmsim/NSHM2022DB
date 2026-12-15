"""The read-only database connection that the readers share."""

import sqlite3
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import pandas as pd

from .. import constants


class Connection:
    """A read-only connection to an NSHM database.

    Parameters
    ----------
    db_path : Path or str
        The database file.

    Raises
    ------
    ValueError
        If the file has no ``schema_version`` in its metadata, or the value
        differs from `nshmdb.constants.SCHEMA_VERSION`.
    """

    def __init__(self, db_path: Path | str) -> None:
        """Open the database.

        Parameters
        ----------
        db_path : Path or str
            The database file.

        Raises
        ------
        ValueError
            If the schema version of the file is missing or differs from the
            version of this package.
        """
        # mode=ro also stops sqlite from creating a missing file.
        self.connection = sqlite3.connect(
            f"{Path(db_path).resolve().as_uri()}?mode=ro", uri=True
        )
        self.connection.row_factory = sqlite3.Row
        try:
            row = self.connection.execute(
                "SELECT value FROM metadata WHERE key = 'schema_version'"
            ).fetchone()
        except sqlite3.OperationalError:  # no metadata table
            row = None
        found = None if row is None else row[0]
        if found != str(constants.SCHEMA_VERSION):
            self.connection.close()
            raise ValueError(
                f"{db_path} has schema version {found if found else 'none'}, but this "
                f"version of nshmdb reads schema version {constants.SCHEMA_VERSION}. "
                "Use a matching database or package version."
            )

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

    def _component_name(self, component: str | None, branch_id: int | None) -> str:
        """Return the component name from a component, a branch or both.

        Raises ValueError if neither is given or they disagree, and KeyError if the branch does not exist.
        """
        if component is None and branch_id is None:
            raise ValueError("Give a component or a branch_id.")
        if branch_id is None:
            return str(component)
        row = self.connection.execute(
            "SELECT component.name FROM branch JOIN component USING (component_id) WHERE branch_id = ?",
            (branch_id,),
        ).fetchone()
        if row is None:
            raise KeyError(f"No branch with branch_id {branch_id}.")
        if component is not None and str(component) != row[0]:
            raise ValueError(
                f"Branch {branch_id} is a {row[0]} branch, not a {component} branch."
            )
        return row[0]

    def _frame(self, sql: str, **parameters: Any) -> pd.DataFrame:
        """Run a query with named parameters and return the result as a DataFrame."""
        return pd.read_sql_query(sql, self.connection, params=parameters)
