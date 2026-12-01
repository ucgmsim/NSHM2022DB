# NSHM Database

A Python package and CLI to build a SQLite database of the source model of the New Zealand National Seismic Hazard Model 2022 (NSHM, GNS Science). The database holds the full source logic tree: every branch with its weight, the fault sources (faults, fault sections and ruptures) and the point sources, with the rates of each branch.

The [wiki](https://github.com/ucgmsim/NSHM2022DB/wiki) has the documentation:

- [Terminology](https://github.com/ucgmsim/NSHM2022DB/wiki/Terminology): the terms that the database, the code and the docs use, and the NSHM names that they replace.
- [Structure](https://github.com/ucgmsim/NSHM2022DB/wiki/Structure): how the parts of the source model link together.
- [Schema](https://github.com/ucgmsim/NSHM2022DB/wiki/Schema): the tables, with example queries.
- [Read API](https://github.com/ucgmsim/NSHM2022DB/wiki/Read-API): how to read the database from Python.
- [Source Model](https://github.com/ucgmsim/NSHM2022DB/wiki/Source-Model): background on the NSHM 2022 source model, the source files and how they map to the tables.

The DDL is in [`nshmdb/schema/schema.sql`](nshmdb/schema/schema.sql).

## Schema

Sixteen tables in four groups, a `metadata` table and three views:

1. **Logic tree:** `component`, `branch`, `coupled_branch`, `deformation_model`, `fault_rate_set`, `point_source_rate_set`.
2. **Fault source geometry:** `fault`, `fault_section`, `rupture`, `rupture_section`.
3. **Point source geometry:** `point_source`, `nodal_plane`, `hypocentre_depth`.
4. **Rates:** `slip_rate`, `rupture_rate`, `mfd_bin`, `negative_binomial_occurrence`.

A component is one of `crustal`, `hikurangi`, `puysegur` and `slab`. The geometry is the same in all branches of a component. A branch links to one deformation model (slip rates), one fault rate set (rupture rates) and one point source rate set (MFDs and occurrence models). Several branches can share a point source rate set.

```mermaid
erDiagram
    component ||--|{ branch : "has"
    component ||--o{ deformation_model : "has"
    component ||--o{ fault_rate_set : "has"
    component ||--|{ point_source_rate_set : "has"
    branch ||--o| coupled_branch : "primary"
    branch ||--o| coupled_branch : "secondary"
    branch }o--o| deformation_model : "uses"
    branch |o--o| fault_rate_set : "uses"
    branch }|--|| point_source_rate_set : "uses"

    component ||--o{ fault : "has"
    component ||--o{ rupture : "has"
    fault ||--|{ fault_section : "made of"
    rupture ||--|{ rupture_section : "made of"
    fault_section ||--o{ rupture_section : "in"

    component ||--|{ point_source : "has"
    point_source ||--|{ nodal_plane : "has"
    point_source ||--|{ hypocentre_depth : "has"

    deformation_model ||--|{ slip_rate : "gives"
    fault_section ||--|{ slip_rate : "has"
    fault_rate_set ||--|{ rupture_rate : "gives"
    rupture ||--|{ rupture_rate : "has"
    point_source_rate_set ||--|{ mfd_bin : "gives"
    point_source ||--o{ mfd_bin : "has"
    point_source_rate_set ||--o{ negative_binomial_occurrence : "gives"
    point_source ||--o{ negative_binomial_occurrence : "has"

    component {
        INTEGER component_id PK
        TEXT name UK "crustal, hikurangi, puysegur, slab"
        TEXT tectonic_region_type
        TEXT rupture_set_toshi_id "NULL for slab"
    }
    branch {
        INTEGER branch_id PK
        INTEGER component_id FK
        REAL weight
        INTEGER deformation_model_id FK "NULL for slab"
        INTEGER fault_rate_set_id FK "NULL for slab"
        INTEGER point_source_rate_set_id FK
        INTEGER time_dependent "crustal only, 0 or 1"
        REAL b_value "NULL for slab"
        REAL m5_rate "NULL for slab"
        REAL scaling_constant "NULL for slab"
        REAL rate_scaling "NULL for slab"
        TEXT slab_rate_model "slab only"
        INTEGER slab_depth_surfaces "slab only"
        TEXT nshm_tag "provenance"
    }
    coupled_branch {
        INTEGER primary_branch_id PK, FK "hikurangi"
        INTEGER secondary_branch_id FK "puysegur"
    }
    deformation_model {
        INTEGER deformation_model_id PK
        INTEGER component_id FK
        TEXT nshm_id UK "OpenSHA name"
        TEXT name "tag name: geologic, geodetic, TL, 0.7"
    }
    fault_rate_set {
        INTEGER fault_rate_set_id PK
        INTEGER component_id FK
        TEXT toshi_id UK "inversion solution"
    }
    point_source_rate_set {
        INTEGER point_source_rate_set_id PK
        INTEGER component_id FK
        TEXT toshi_id UK "NRML file"
    }
    fault {
        INTEGER fault_id PK
        INTEGER component_id FK
        INTEGER nshm_id "ParentID"
        TEXT name
    }
    fault_section {
        INTEGER fault_section_id PK
        INTEGER fault_id FK
        INTEGER nshm_id "FaultID"
        TEXT name
        TEXT trace "JSON list of points"
        REAL dip
        REAL dip_direction "NULL for hikurangi"
        REAL rake
        REAL upper_depth "km"
        REAL lower_depth "km"
        REAL aseismic_slip_factor
        REAL coupling_coefficient
    }
    rupture {
        INTEGER rupture_id PK
        INTEGER component_id FK
        INTEGER nshm_id "Rupture Index"
        REAL magnitude
        REAL rake
        REAL area "km2"
        REAL length "km"
    }
    rupture_section {
        INTEGER rupture_id PK, FK
        INTEGER position PK "0, 1, 2, ..."
        INTEGER fault_section_id FK
    }
    point_source {
        INTEGER point_source_id PK
        INTEGER component_id FK
        TEXT nshm_id "e.g. cru000001"
        REAL lon
        REAL lat
        REAL upper_seismogenic_depth "km"
        REAL lower_seismogenic_depth "km"
        TEXT magnitude_scaling_relation
        REAL rupture_aspect_ratio
    }
    nodal_plane {
        INTEGER point_source_id PK, FK
        REAL strike PK
        REAL dip PK
        REAL rake PK
        REAL weight
    }
    hypocentre_depth {
        INTEGER point_source_id PK, FK
        REAL depth PK "km"
        REAL weight
    }
    slip_rate {
        INTEGER deformation_model_id PK, FK
        INTEGER fault_section_id PK, FK
        REAL slip_rate "mm/yr"
        REAL slip_rate_std "mm/yr"
    }
    rupture_rate {
        INTEGER fault_rate_set_id PK, FK
        INTEGER rupture_id PK, FK
        REAL rate "> 0"
    }
    mfd_bin {
        INTEGER point_source_rate_set_id PK, FK
        INTEGER point_source_id PK, FK
        REAL magnitude PK "bin centre"
        REAL rate "> 0"
    }
    negative_binomial_occurrence {
        INTEGER point_source_rate_set_id PK, FK
        INTEGER point_source_id PK, FK
        REAL dispersion
        REAL mean_rate
    }
```

*(The `metadata` key-value table is not in the diagram. It holds `nshm_version`, `nshmdb_version`, `built_at` and `mfd_bin_width`. The views `mean_rupture_rate`, `mean_mfd_bin` and `logic_tree_path` are not in the diagram either. They give the weighted mean rates and the logic tree paths.)*

### Key conventions

- **Rates:** all rates are annual rates. A rate of zero is not stored, so a missing rate row means a rate of zero. A rupture with a zero rate in every branch is not stored.
- **Identity:** `nshm_id` is the ID in the NSHM files, unique in a component. The integer `<table>_id` keys change on rebuild. Do not use them outside the database.
- **Logic tree paths:** a path takes one branch from each component, which gives 324 paths. `coupled_branch` pairs each hikurangi branch with its puysegur branch. The path weight uses the hikurangi weight only. The view `logic_tree_path` lists the paths.
- **Units:** depths, lengths and areas in km and km². Angles in degrees. Slip rates in mm/yr.
- **Longitudes** are as in the source files. Some slab point sources east of 180° have negative longitudes.

## Obtain the database

Each [GitHub release](https://github.com/ucgmsim/NSHM2022DB/releases) has the database as the asset `nshmdb.zip`. The [`latest-main`](https://github.com/ucgmsim/NSHM2022DB/releases/tag/latest-main) pre-release has a database built from the latest commit on main, and it changes with every merge. Use a versioned release for reproducible work. Download and unzip the database:

```bash
# The latest release
curl -LO https://github.com/ucgmsim/NSHM2022DB/releases/latest/download/nshmdb.zip
# The latest commit on main
curl -LO https://github.com/ucgmsim/NSHM2022DB/releases/download/latest-main/nshmdb.zip
unzip nshmdb.zip
```

Open `nshmdb.db` with any SQLite client, or with the read API of this package:

```python
from nshmdb.nshmdb import NSHMDB

with NSHMDB("nshmdb.db") as db:
    rupture = db.rupture("crustal", 71072)
    faults = rupture.faults  # dict of fault name to source_modelling Fault
    large = db.ruptures("crustal", min_magnitude=7.5)  # weighted mean rates
```

The [Read API](https://github.com/ucgmsim/NSHM2022DB/wiki/Read-API) page lists the methods.

## Build your own database

Install this package, then run:

```bash
nshmdb 1.0.4 nshmdb.db --api-key API_KEY_HERE
```

The build downloads about 1 GB of source files from the GNS Weka API. Add `--cache-dir DIR` to keep the files, so that a rebuild does not download them again. The API key can also come from the `NSHMDB_API_KEY` environment variable.
