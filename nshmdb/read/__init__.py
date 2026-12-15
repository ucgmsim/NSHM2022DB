"""Read the NSHM 2022 source model database.

The terms are defined in ``wiki/Terminology.md`` and the tables in
``wiki/Schema.md``. Objects are identified by their component and their NSHM
ID, because the database IDs change on rebuild. A branch is identified by its
``branch_id`` from `NSHMDB.branches`, which is stable in one database file.

Methods that return one object return a dataclass. Methods that return many
objects return a DataFrame. Rate methods return the weighted mean rates over
the branches of the component, or the rates of one branch.

>>> with NSHMDB("nshmdb.db") as db:
...     rupture = db.rupture("crustal", 71072)
...     faults = rupture.faults
...     rates = db.ruptures("crustal", min_magnitude=7)
"""

from nshmdb.read.connection import Component
from nshmdb.read.fault_sources import FaultSection, FaultSourceReader, Rupture
from nshmdb.read.logic_tree import LogicTreeReader
from nshmdb.read.point_sources import PointSource, PointSourceReader

__all__ = ["NSHMDB", "Component", "FaultSection", "PointSource", "Rupture"]


class NSHMDB(LogicTreeReader, FaultSourceReader, PointSourceReader):
    """A read-only connection to an NSHM database, with all readers."""
