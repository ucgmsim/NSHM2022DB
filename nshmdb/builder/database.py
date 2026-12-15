"""Build the database: the schema, the metadata and every component."""

import importlib.metadata
import importlib.resources
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .. import constants
from . import logic_tree, point_sources, weka


def build(
    api_key: str,
    version: str,
    db_path: Path,
    cache_dir: Path | None = None,
    branch_sets: list[dict[str, Any]] | None = None,
) -> None:
    """Build the database.

    Parameters
    ----------
    api_key : str
        Weka API key.
    version : str
        NSHM model version, e.g. ``1.0.4``.
    db_path : Path
        Output database. It must not exist.
    cache_dir : Path | None
        Directory to keep downloaded files in. No cache if None.
    branch_sets : list[dict[str, Any]] | None
        The Weka branch sets. Fetched from the API if None.

    Raises
    ------
    FileExistsError
        If `db_path` exists.
    """
    if db_path.exists():
        raise FileExistsError(db_path)
    if branch_sets is None:
        branch_sets = weka.graphql(
            api_key, weka.LOGIC_TREE_QUERY, version=f"NSHM_v{version}"
        )["get_model"]["source_logic_tree"]["branch_sets"]
    schema = (importlib.resources.files("nshmdb.schema") / "schema.sql").read_text()
    try:
        with closing(sqlite3.connect(db_path)) as db, db:
            db.executescript(schema)
            db.executemany(
                "INSERT INTO metadata VALUES (?, ?)",
                [
                    ("nshm_version", version),
                    ("schema_version", str(constants.SCHEMA_VERSION)),
                    ("nshmdb_version", importlib.metadata.version("nshmdb")),
                    ("built_at", datetime.now(UTC).isoformat(timespec="seconds")),
                    ("mfd_bin_width", str(point_sources.MFD_BIN_WIDTH)),
                ],
            )
            for branch_set in branch_sets:
                logic_tree.insert_component(
                    db,
                    branch_set,
                    lambda toshi_id: weka.download(api_key, toshi_id, cache_dir),
                )
            logic_tree.insert_coupled_branches(db)
            if db.execute("PRAGMA foreign_key_check").fetchall():
                raise ValueError("Foreign key check failed")
    except BaseException:
        db_path.unlink(missing_ok=True)
        raise
