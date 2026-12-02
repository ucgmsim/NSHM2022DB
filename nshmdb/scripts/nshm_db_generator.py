#!/usr/bin/env python3
"""Build the NSHM 2022 source model database from the GNS Weka API."""

from pathlib import Path
from typing import Annotated

import typer

from nshmdb.builder import build
from qcore import cli

app = typer.Typer()


def _must_not_exist(path: Path) -> Path:
    """Reject an existing output path before the build starts."""
    if path.exists():
        raise typer.BadParameter(
            f"{path} already exists; remove it or choose another path."
        )
    return path


@cli.from_docstring(app)
def main(
    version: Annotated[str, typer.Argument()],
    sqlite_db_path: Annotated[
        Path, typer.Argument(writable=True, dir_okay=False, callback=_must_not_exist)
    ],
    api_key: Annotated[str, typer.Option(envvar="NSHMDB_API_KEY")],
    cache_dir: Annotated[Path | None, typer.Option(file_okay=False)] = None,
) -> None:
    """
    Build the NSHM source model database: all logic tree branches, with their geometry and rates.

    Parameters
    ----------
    version : str
        NSHM model version, e.g. 1.0.4.
    sqlite_db_path : Path
        Output SQLite database. It must not exist.
    api_key : str
        Weka API key.
    cache_dir : Path | None
        Directory to keep the downloaded source files in, so that a rebuild does not download them again.
    """
    build(api_key, version, sqlite_db_path, cache_dir)
