"""Build the NSHM 2022 source model database from the GNS Weka API.

The terms, the structure and the tables are defined in the ``wiki/`` folder. The build
downloads every source file of the logic tree, checks that the geometry is
the same in all branches of a component, and writes the database.
"""

from nshmdb.builder.database import build

__all__ = ["build"]
