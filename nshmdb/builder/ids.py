"""Derive the database ids from the NSHM numbers, so that a rebuild gives the same ids."""

import re

OBJECT_BLOCK = 1_000_000
"""Ids of faults, fault sections, fault ruptures and point sources are
``component_id * OBJECT_BLOCK + <NSHM number>``."""

RANK_BLOCK = 100
"""Ids of branches and point source rate sets are ``component_id * RANK_BLOCK + rank``."""

_SOURCE_ID = re.compile(r"[A-Za-z]{3}(\d+)")


def object_id(component_id: int, number: int, what: str) -> int:
    """Return the id of a fault, fault section, fault rupture or point source.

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
    """Return the id of a branch or a point source rate set.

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
    """Return the number in a NRML point source id.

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
            f"Point source id {source_id!r} is not a 3-letter prefix and digits"
        )
    return int(match[1])
