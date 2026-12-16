"""Constants that the builder and the read API share."""

from enum import StrEnum

SCHEMA_VERSION = 1
"""The version of the database layout. Bump it on any change to the tables, the
columns or the id scheme. The build writes it to ``metadata.schema_version``. The
read API refuses a file with a different value."""


class Component(StrEnum):
    """A component of the source model, with its name in the database."""

    crustal = "crustal"
    hikurangi = "hikurangi"
    puysegur = "puysegur"
    slab = "slab"


COMPONENT_IDS = {
    Component.crustal: 1,
    Component.hikurangi: 2,
    Component.puysegur: 3,
    Component.slab: 4,
}
"""Component name to its fixed ``component_id``."""

OBJECT_BLOCK = 1_000_000
"""Ids of faults, fault sections, fault ruptures and DS sources are
``component_id * OBJECT_BLOCK + <NSHM number>``."""

RANK_BLOCK = 100
"""Ids of branches and DS rate sets are ``component_id * RANK_BLOCK + rank``."""
