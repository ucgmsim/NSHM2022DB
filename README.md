# NSHM Database

NSHMDB is a SQLite database of the source model of the New Zealand National Seismic Hazard Model 2022 (NSHM, GNS Science). It holds the full source logic tree: every branch with its weight, the fault sources and the distributed seismicity (DS) sources, with the rates of each branch. DS is an NSHM term for the earthquakes that do not come from mapped faults. NSHM models each DS source as a point source. Use it to simulate ruptures and to compute hazard.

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
    rupture = db.rupture(1071072)  # by fault_rupture_id
    faults = rupture.faults  # dict of fault name to source_modelling Fault
    large = db.ruptures(component="crustal", min_magnitude=7.5)  # weighted mean rates
    one = db.ruptures(branch_id=int(branches["branch_id"].iloc[0]))  # rates of one branch
    mfds = db.mfds(component="hikurangi")  # weighted mean MFDs of the DS sources
    point_ruptures = db.ds_ruptures(component="hikurangi")  # magnitude, plane and depth combinations
    point = db.ds_rupture(100000150512)  # one DS rupture by ds_rupture_id, without its rate
```

`NSHMDB` checks the `schema_version` in the metadata when it opens a file. It raises `ValueError` if the version differs from the version of the package.

## Identifiers

The database ids derive from the GNS numbers, so they are the same in every build of the same `nshm_version` and `schema_version`:

- `component_id`: `crustal` 1, `hikurangi` 2, `puysegur` 3, `slab` 4.
- `fault_id`, `fault_section_id`, `fault_rupture_id`, `ds_source_id`: `component_id * 1000000 + n`. Here `n` is the GNS `ParentID`, `FaultID`, `Rupture Index` or the number in the DS source id.
- `branch_id`, `ds_rate_set_id`: `component_id * 100 + rank`.

For example, the crustal rupture with `Rupture Index` 71072 has `fault_rupture_id` 1071072. The DS source `hik000001` has `ds_source_id` 2000001. [Schema](https://github.com/ucgmsim/NSHM2022DB/wiki/Schema) defines the ranks.

The `nshm_*` columns hold the GNS ids for reference only. The database and the read API use the internal ids. Use the `nshm_*` columns only to compare with GNS or OpenQuake output.

## Documentation

The [wiki](https://github.com/ucgmsim/NSHM2022DB/wiki) has the documentation:

- [Home](https://github.com/ucgmsim/NSHM2022DB/wiki/Home): the overview and the reading order.
- [Terminology](https://github.com/ucgmsim/NSHM2022DB/wiki/Terminology): the terms that the database, the code and the docs use, and the NSHM names that they replace.
- [Structure](https://github.com/ucgmsim/NSHM2022DB/wiki/Structure): how the parts of the source model link together.
- [Schema](https://github.com/ucgmsim/NSHM2022DB/wiki/Schema): the tables and the view, with example queries.
- [Source Model](https://github.com/ucgmsim/NSHM2022DB/wiki/Source-Model): background on the NSHM 2022 source model, the source files and how they map to the tables.
- [Read API](https://github.com/ucgmsim/NSHM2022DB/wiki/Read-API): how to read the database from Python.

The DDL is in [`nshmdb/schema/schema.sql`](nshmdb/schema/schema.sql).
