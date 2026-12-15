"""Constants that the builder and the read API share."""

from enum import StrEnum


class Component(StrEnum):
    """A component of the source model, with its name in the database."""

    crustal = "crustal"
    hikurangi = "hikurangi"
    puysegur = "puysegur"
    slab = "slab"
