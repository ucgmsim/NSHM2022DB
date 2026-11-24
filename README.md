# NSHM Database

A Python package and CLI to build and query a SQLite database of the seismicity rate model (SRM) of the New Zealand National Seismic Hazard Model 2022 (NSHM, GNS Science). The database holds the full source logic tree: every branch, the fault ruptures of the inversion fault model (IFM) and the point sources of the distributed seismicity model (DSM), with the rates of each branch.

For the source model itself, the source files and how they map to the tables, read [`docs/source_model.md`](docs/source_model.md). The DDL is in [`nshmdb/schema/schema.sql`](nshmdb/schema/schema.sql), the single source of truth for the schema. This README summarises it.

## Schema

Seventeen tables: a `metadata` table and sixteen tables in three groups:

1. **Logic tree:** `branch_set`, `branch`, `branch_parameter`, `source_file`, `branch_source`.
2. **Geometry**, stored once per branch set because all its branches share it: `parent_fault`, `fault_section`, `rupture`, `rupture_section` (IFM) and `ds_source`, `ds_nodal_plane`, `ds_hypo_depth` (DSM).
3. **Values per source file:** `fault_section_slip_rate`, `rupture_rate`, `ds_mfd`, `ds_temporal_model`.

A branch set is one SRM component: `CRU` (crustal), `HIK` (Hikurangi-Kermadec interface), `PUY` (Puysegur interface) or `SLAB` (intraslab). Each branch uses one inversion solution (not for `SLAB`) and one DS file. The values are keyed by source file, not by branch, because several branches share a DS file. Join through `branch_source` to get the values of a branch.

```mermaid
erDiagram
    branch_set  ||--o{ branch           : "has"
    branch      ||--o{ branch_parameter : "parsed tag"
    branch      ||--o{ branch_source    : "uses"
    source_file ||--o{ branch_source    : "used by"
    branch_set  ||--o{ source_file      : "has"

    branch_set   ||--o{ parent_fault    : "has"
    parent_fault ||--o{ fault_section   : "made of"
    branch_set   ||--o{ rupture         : "has"
    rupture      ||--|{ rupture_section : "made of"
    fault_section ||--o{ rupture_section : "part of"
    branch_set   ||--o{ ds_source       : "has"
    ds_source    ||--|{ ds_nodal_plane  : "has"
    ds_source    ||--|{ ds_hypo_depth   : "has"

    source_file   ||--o{ fault_section_slip_rate : "gives"
    fault_section ||--|{ fault_section_slip_rate : "has"
    source_file   ||--o{ rupture_rate      : "gives"
    rupture       ||--|{ rupture_rate      : "has"
    source_file   ||--o{ ds_mfd            : "gives"
    ds_source     ||--|{ ds_mfd            : "has"
    source_file   ||--o{ ds_temporal_model : "gives"
    ds_source     ||--o{ ds_temporal_model : "has"

    branch_set {
        INTEGER branch_set_id PK
        TEXT    short_name UK "CRU, HIK, PUY, SLAB"
        TEXT    long_name
        TEXT    tectonic_region "OpenQuake tectonic region"
        TEXT    rupture_set_toshi_id "NULL for SLAB"
    }

    branch {
        INTEGER branch_id PK
        INTEGER branch_set_id FK
        TEXT    tag "e.g. [dmgeodetic, tdFalse, bN[0.823, 2.7], C4.2, s0.66]"
        REAL    weight "sums to 1 per branch set"
    }

    branch_parameter {
        INTEGER branch_id PK, FK
        TEXT    name PK "dm, td, b, N, C, s, r, d"
        TEXT    value
    }

    source_file {
        INTEGER source_file_id PK
        INTEGER branch_set_id FK
        TEXT    kind "inversion or distributed"
        TEXT    toshi_id UK "downloaded file"
        TEXT    nrml_id UK "OpenQuake input file"
        TEXT    file_name
    }

    branch_source {
        INTEGER branch_id PK, FK
        INTEGER source_file_id PK, FK
    }

    parent_fault {
        INTEGER parent_fault_id PK
        INTEGER branch_set_id FK
        INTEGER nshm_id "ParentID"
        TEXT    name
    }

    fault_section {
        INTEGER fault_section_id PK
        INTEGER branch_set_id FK
        INTEGER nshm_id "FaultID"
        INTEGER parent_fault_id FK
        TEXT    name
        TEXT    trace "GeoJSON coordinates, JSON"
        REAL    dip
        REAL    dip_dir "NULL for HIK"
        REAL    rake
        REAL    upper_depth "km"
        REAL    lower_depth "km"
        REAL    aseismic_slip_factor
        REAL    coupling_coeff
    }

    rupture {
        INTEGER rupture_id PK
        INTEGER branch_set_id FK
        INTEGER nshm_id "Rupture Index"
        REAL    magnitude
        REAL    rake
        REAL    area "m^2"
        REAL    length "m"
    }

    rupture_section {
        INTEGER rupture_id PK, FK
        INTEGER section_order PK
        INTEGER fault_section_id FK
    }

    ds_source {
        INTEGER ds_source_id PK
        INTEGER branch_set_id FK
        TEXT    nshm_id UK "e.g. cru000001"
        REAL    lon
        REAL    lat
        REAL    upper_seismo_depth "km"
        REAL    lower_seismo_depth "km"
        TEXT    mag_scale_rel
        REAL    rupture_aspect_ratio
    }

    ds_nodal_plane {
        INTEGER ds_source_id PK, FK
        REAL    strike PK
        REAL    dip PK
        REAL    rake PK
        REAL    weight
    }

    ds_hypo_depth {
        INTEGER ds_source_id PK, FK
        REAL    depth PK "km"
        REAL    weight
    }

    fault_section_slip_rate {
        INTEGER source_file_id PK, FK
        INTEGER fault_section_id PK, FK
        REAL    slip_rate "mm/yr"
        REAL    slip_rate_std "mm/yr"
    }

    rupture_rate {
        INTEGER source_file_id PK, FK
        INTEGER rupture_id PK, FK
        REAL    rate "annual, > 0"
    }

    ds_mfd {
        INTEGER source_file_id PK, FK
        INTEGER ds_source_id PK, FK
        REAL    magnitude PK "bin centre"
        REAL    rate "annual, > 0"
    }

    ds_temporal_model {
        INTEGER source_file_id PK, FK
        INTEGER ds_source_id PK, FK
        REAL    alpha "negative binomial dispersion"
        REAL    mu "negative binomial mean rate"
    }
```

*(The `metadata` key-value table is not in the diagram. It holds `nshm_version`, `nshmdb_version`, `built_at` and `ds_gr_bin_width`.)*

### Key conventions

- **Hazard sources only:** the database stores what OpenQuake uses for the hazard. It does not store other inversion outputs, such as the sub-seismogenic on-fault MFDs or the time-independent rates of the time-dependent branches.
- **No zero rates:** rate rows with a zero rate are not stored. A rupture with a zero rate in every branch is not stored at all.
- **Identity:** `nshm_id` is the ID in the NSHM source files (`FaultID`, `ParentID`, `Rupture Index`, DS source `id`), unique per branch set. The integer `*_id` keys are assigned at build time and change on rebuild. Do not reference them outside the database.
- **Shared geometry:** all branches of a branch set share the fault sections, the ruptures and the DS source geometry. The build asserts this. The slip rates change with the deformation model, so they are per source file.
- **DS MFDs:** all DS MFDs are stored as incremental bins. The slab truncated Gutenberg-Richter MFDs are converted to bins of width `metadata.ds_gr_bin_width` (0.1), as OpenQuake does.
- **Temporal model:** DS sources are Poisson unless they have a `ds_temporal_model` row for that source file (negative binomial, crustal only).
- **HIK and PUY coupling:** the full SRM couples the Hikurangi and Puysegur `s` branches (low with low, mid with mid, high with high). The database keeps them as separate branch sets. Join on the `s` parameter to combine them.
- **Units:** depths in km, positive down; area in m², length in m; slip rates in mm/yr; rates are annual.
- **Longitudes** are as in the source files. Some slab sources east of 180° have negative longitudes.

## Obtain the database
You likely don't need to obtain your own database, as one is published on Dropbox at `/QuakeCoRE/Public/NSHMDB` with every version release, as `nshmdb-vX.Y.Z.zip` (with a `.sha256` checksum beside it). Each GitHub release's description links to its zip. Download and unzip it, then use `nshmdb.db` with the package:

``` python
from nshmdb.nshmdb import NSHMDB

db = NSHMDB('nshmdb.db')
```

## Generate your own database
After installing this package you simply run
```bash
nshmdb 1.0.4 nshmdb.db --api-key API_KEY_HERE
```
