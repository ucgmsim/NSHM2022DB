"""Derive the database ids from the NSHM numbers, so that a rebuild gives the same ids."""

import re

import pandas as pd

from .constants import OBJECT_BLOCK, RANK_BLOCK

DS_SOURCE_BLOCK = 100_000
"""Multiplier of ``ds_source_id`` in ``ds_rupture_id``."""

HUNDREDTHS_BLOCK = 100
"""Multiplier of the magnitude in hundredths in ``ds_rupture_id``."""

PLANE_BLOCK = 10
"""Multiplier of the nodal plane rank in ``ds_rupture_id``."""

MAX_DS_RANK = 9
"""The largest nodal plane rank and hypocentre depth rank that fit in ``ds_rupture_id``."""

MAGNITUDE_TOLERANCE = 1e-6
"""The largest distance of a magnitude from a whole number of hundredths."""

_SOURCE_ID = re.compile(r"[A-Za-z]{3}(\d+)")


def object_id(component_id: int, number: int, what: str) -> int:
    """Return the id of a fault, fault section, fault rupture or DS source.

    Parameters
    ----------
    component_id : int
        Component key.
    number : int
        The NSHM number of the object.
    what : str
        The kind of number, for the error message.

    Returns
    -------
    int
        ``component_id * 1_000_000 + number``.

    Raises
    ------
    ValueError
        If `number` is negative or at least 1,000,000.
    """
    number = int(number)
    if not 0 <= number < OBJECT_BLOCK:
        raise ValueError(f"{what} {number} is outside 0 to {OBJECT_BLOCK - 1}")
    return component_id * OBJECT_BLOCK + number


def rank_id(component_id: int, rank: int, what: str) -> int:
    """Return the id of a branch or a DS rate set.

    Parameters
    ----------
    component_id : int
        Component key.
    rank : int
        The 1-based rank in the component.
    what : str
        The kind of rank, for the error message.

    Returns
    -------
    int
        ``component_id * 100 + rank``.

    Raises
    ------
    ValueError
        If `rank` is 100 or more.
    """
    if rank >= RANK_BLOCK:
        raise ValueError(f"{what} rank {rank} is not below {RANK_BLOCK}")
    return component_id * RANK_BLOCK + rank


def source_number(source_id: str) -> int:
    """Return the number in a NRML DS source id.

    Parameters
    ----------
    source_id : str
        The id, a 3-letter prefix and digits, for example ``cru000001``.

    Returns
    -------
    int
        The number, for example 1.

    Raises
    ------
    ValueError
        If the id is not a 3-letter prefix and digits.
    """
    if (match := _SOURCE_ID.fullmatch(source_id)) is None:
        raise ValueError(
            f"DS source id {source_id!r} is not a 3-letter prefix and digits"
        )
    return int(match[1])


def ds_rupture_id(
    ds_source_id: pd.Series,
    magnitude: pd.Series,
    plane_rank: pd.Series,
    depth_rank: pd.Series,
) -> pd.Series:
    """Return the ids of DS ruptures.

    Parameters
    ----------
    ds_source_id : pd.Series
        The DS source ids.
    magnitude : pd.Series
        The magnitudes, each a whole number of hundredths.
    plane_rank : pd.Series
        The 1-based nodal plane ranks.
    depth_rank : pd.Series
        The 1-based hypocentre depth ranks.

    Returns
    -------
    pd.Series
        ``ds_source_id * 100_000 + round(magnitude * 100) * 100 + plane_rank * 10
        + depth_rank``, as int64.

    Raises
    ------
    ValueError
        If a rank is above 9, or a magnitude is not a whole number of
        hundredths.
    """
    hundredths = magnitude * 100
    rounded = hundredths.round().astype("int64")
    if ((hundredths - rounded).abs() > MAGNITUDE_TOLERANCE).any():
        raise ValueError("A magnitude is not a whole number of hundredths.")
    if (plane_rank > MAX_DS_RANK).any() or (depth_rank > MAX_DS_RANK).any():
        raise ValueError("A DS source has 10 or more nodal planes or depths.")
    return (
        ds_source_id.astype("int64") * DS_SOURCE_BLOCK
        + rounded * HUNDREDTHS_BLOCK
        + plane_rank * PLANE_BLOCK
        + depth_rank
    )


def split_ds_rupture_id(ds_rupture_id: int) -> tuple[int, int, int, int]:
    """Split a DS rupture id into its parts, the inverse of `ds_rupture_id`.

    Parameters
    ----------
    ds_rupture_id : int
        The DS rupture id.

    Returns
    -------
    ds_source_id : int
        The DS source id.
    hundredths : int
        The magnitude in hundredths, ``round(magnitude * 100)``.
    plane_rank : int
        The nodal plane rank. It is 0 if `ds_rupture_id` is not valid.
    depth_rank : int
        The hypocentre depth rank. It is 0 if `ds_rupture_id` is not valid.
    """
    ds_source_id, rest = divmod(int(ds_rupture_id), DS_SOURCE_BLOCK)
    hundredths, rest = divmod(rest, HUNDREDTHS_BLOCK)
    plane_rank, depth_rank = divmod(rest, PLANE_BLOCK)
    return ds_source_id, hundredths, plane_rank, depth_rank
