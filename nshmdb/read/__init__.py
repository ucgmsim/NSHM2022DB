"""Read the NSHM 2022 source model database.

The terms are defined in ``wiki/Terminology.md`` and the tables in
``wiki/Schema.md``. Objects are identified by their database IDs
(``fault_rupture_id``, ``ds_source_id``, ``branch_id``). The IDs derive from
the NSHM numbers, so they are stable for a given NSHM version and schema
version. The ``nshm_*`` columns hold the GNS IDs for reference only. Opening a
file with a different ``schema_version`` raises ``ValueError``.

Methods that return one object return a dataclass. Methods that return many
objects return a DataFrame. Rate methods return the weighted mean rates over
the branches of the component, or the rates of one branch.

>>> with NSHMDB("nshmdb.db") as db:
...     rupture = db.rupture(1071072)
...     faults = rupture.faults
...     rates = db.ruptures(component="crustal", min_magnitude=7)
"""

from ..constants import Component
from .ds_sources import (
    DS_ASPECT_RATIO,
    DS_SCALING_CONSTANT,
    POINT_MSR_AREA,
    POINT_MSR_MIN_MAGNITUDE,
    DSRupture,
    DSRupturePlanes,
    DSSourceReader,
    ds_rupture_planes,
)
from .fault_sources import NZTM, FaultSection, FaultSourceReader, Rupture
from .logic_tree import LogicTreeReader

__all__ = [
    "DS_ASPECT_RATIO",
    "DS_SCALING_CONSTANT",
    "NSHMDB",
    "NZTM",
    "POINT_MSR_AREA",
    "POINT_MSR_MIN_MAGNITUDE",
    "Component",
    "DSRupture",
    "DSRupturePlanes",
    "FaultSection",
    "Rupture",
    "ds_rupture_planes",
]


class NSHMDB(LogicTreeReader, FaultSourceReader, DSSourceReader):
    """A read-only connection to an NSHM database, with all readers."""
