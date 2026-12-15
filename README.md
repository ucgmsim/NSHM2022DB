# NSHM Database

NSHMDB is a SQLite database of the source model of the New Zealand National Seismic Hazard Model 2022 (NSHM, GNS Science). It holds the full source logic tree: every branch with its weight, the fault sources and the point sources, with the rates of each branch. Use it to simulate ruptures and to compute hazard.

This package builds the database and reads it from Python.

## Obtain the database

Each [GitHub release](https://github.com/ucgmsim/NSHM2022DB/releases) has the database as the asset `nshmdb.zip`. The [`latest-main`](https://github.com/ucgmsim/NSHM2022DB/releases/tag/latest-main) pre-release has a database built from the latest commit on main, and it changes with every merge. Use a versioned release for reproducible work. Download and unzip the database:

```bash
# The latest release
curl -LO https://github.com/ucgmsim/NSHM2022DB/releases/latest/download/nshmdb.zip
# The latest commit on main
curl -LO https://github.com/ucgmsim/NSHM2022DB/releases/download/latest-main/nshmdb.zip
unzip nshmdb.zip
```

Open `nshmdb.db` with any SQLite client, or with the read API of this package.

## Install

Install the package from PyPI. It needs Python 3.12 or later.

```bash
pip install nshmdb
```

## Build your own database

Run the `nshmdb` command with the NSHM version, the output path and a Weka API key:

```bash
nshmdb 1.0.4 nshmdb.db --api-key API_KEY_HERE
```

The API key is required. It can also come from the `NSHMDB_API_KEY` environment variable. The output file must not exist. The build downloads about 1 GB of source files from the GNS Weka API. Add `--cache-dir DIR` to keep the files, so that a rebuild does not download them again.

## Read the database

```python
from nshmdb.read import NSHMDB

with NSHMDB("nshmdb.db") as db:
    branches = db.branches("crustal")  # one row per logic tree branch
    paths = db.paths()  # logic tree paths with weights
    rupture = db.rupture("crustal", 71072)
    faults = rupture.faults  # dict of fault name to source_modelling Fault
    large = db.ruptures("crustal", min_magnitude=7.5)  # weighted mean rates
    mfds = db.mfds("crustal", nshm_id="cru000001")  # MFD of one point source
```

## Documentation

The [wiki](https://github.com/ucgmsim/NSHM2022DB/wiki) has the documentation:

- [Home](https://github.com/ucgmsim/NSHM2022DB/wiki/Home): the overview and the reading order.
- [Terminology](https://github.com/ucgmsim/NSHM2022DB/wiki/Terminology): the terms that the database, the code and the docs use, and the NSHM names that they replace.
- [Structure](https://github.com/ucgmsim/NSHM2022DB/wiki/Structure): how the parts of the source model link together.
- [Schema](https://github.com/ucgmsim/NSHM2022DB/wiki/Schema): the tables and the view, with example queries.
- [Source Model](https://github.com/ucgmsim/NSHM2022DB/wiki/Source-Model): background on the NSHM 2022 source model, the source files and how they map to the tables.
- [Read API](https://github.com/ucgmsim/NSHM2022DB/wiki/Read-API): how to read the database from Python.

The DDL is in [`nshmdb/schema/schema.sql`](nshmdb/schema/schema.sql).
