# NSHM Database

NSHMDB is a SQLite database of the source model of the New Zealand National Seismic Hazard Model 2022 (NSHM, GNS Science). It holds the full source logic tree: every branch with its weight, the fault sources and the distributed seismicity (DS) sources, with the rates of each branch. DS is an NSHM term for the earthquakes that do not come from mapped faults. NSHM models each DS source as a point source. The [README](https://github.com/ucgmsim/NSHM2022DB#readme) tells you how to get or build the database.

Read the pages in this order:

1. [Terminology](Terminology.md): the terms that the database, the code and the docs use, and the NSHM names that they replace.
2. [Structure](Structure.md): how the parts of the source model link together.
3. [Schema](Schema.md): the tables, with example queries.
4. [Read API](Read-API.md): how to read the database from Python.
5. [Source Model](Source-Model.md): background on the NSHM 2022 source model, the source files and how they map to the tables.

The `wiki/` folder of the repository is the source of these pages. A GitHub Action publishes it to the wiki on every push to `main` that changes it. Edit the files in the repository, not in the wiki.
