# Database schema

This page defines the tables of the database. It uses the terms in [Terminology](Terminology.md) and the structure in [Structure](Structure.md). Each object in the structure is one table. Each link in the structure is one foreign key.

## 1. Conventions

- **Names:** table and column names are the code names from [Terminology](Terminology.md). Table names are singular.
- **Keys:** each table has an integer key `<table>_id`, assigned at build time. It changes on rebuild. Do not use it outside the database.
- **NSHM IDs:** `nshm_id` is the ID in the NSHM files. It is unique in a component. Use it to refer to an object from outside the database.
- **Units:** depths, lengths and areas in km and km². Angles in degrees. Slip rates in mm/yr. Rates are annual rates (1/yr). Magnitudes are Mw.
- **Zero rates:** a rate of zero is not stored. A missing rate row means a rate of zero. A rupture that has a zero rate in all branches is not stored.
- **Nullable columns:** a column is `NULL` only where the value does not apply (for example `time_dependent` for a hikurangi branch). The column tables below mark these.

## 2. Overview

Sixteen tables in four groups:

1. **Logic tree:** `component`, `branch`, `coupled_branch`, `deformation_model`, `fault_rate_set`, `point_source_rate_set`.
2. **Fault source geometry:** `fault`, `fault_section`, `rupture`, `rupture_section`.
3. **Point source geometry:** `point_source`, `nodal_plane`, `hypocentre_depth`.
4. **Rates:** `slip_rate`, `rupture_rate`, `mfd_bin`, `negative_binomial_occurrence`.

A `metadata` key-value table holds the build information. Three views give the weighted mean rates and the logic tree paths (section 8). The metadata table and the views are not in the diagrams.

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
```

## 3. Logic tree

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
        TEXT nshm_tag UK "provenance"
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
```

### `component`

One row per component. 4 rows.

| Column | Type | Description |
|---|---|---|
| `component_id` | INTEGER PK | |
| `name` | TEXT UNIQUE | `crustal`, `hikurangi`, `puysegur` or `slab`. |
| `tectonic_region_type` | TEXT | The OpenQuake tectonic region type, for example `Active Shallow Crust`. |
| `rupture_set_toshi_id` | TEXT NULL | The Toshi ID of the rupture set. `NULL` for `slab`. |

### `branch`

One row per branch. 49 rows. The branch parameters are columns, so that you can filter on them directly.

| Column | Type | Description |
|---|---|---|
| `branch_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `weight` | REAL | The weights of the branches of a component sum to 1. |
| `deformation_model_id` | INTEGER FK NULL | `NULL` for `slab`. |
| `fault_rate_set_id` | INTEGER FK NULL, UNIQUE | `NULL` for `slab`. Unique: no two branches share a fault rate set. |
| `point_source_rate_set_id` | INTEGER FK | Several branches can share one. |
| `time_dependent` | INTEGER NULL | 1 or 0. `crustal` only. |
| `b_value`, `m5_rate`, `scaling_constant`, `rate_scaling` | REAL NULL | `NULL` for `slab`. |
| `slab_rate_model` | TEXT NULL | `slab` only. |
| `slab_depth_surfaces` | INTEGER NULL | `slab` only. |
| `nshm_tag` | TEXT | The NSHM branch tag, for example `[dmgeodetic, tdFalse, bN[0.823, 2.7], C4.2, s0.66]`. Unique in a component. Provenance only. |

### `coupled_branch`

The coupling of the hikurangi and puysegur branches. One row per hikurangi branch, with the puysegur branch that has the same `rate_scaling` rank. 9 rows. See section 3.2 of [Structure](Structure.md).

| Column | Type | Description |
|---|---|---|
| `primary_branch_id` | INTEGER PK, FK | The hikurangi branch. Its weight is the weight of the pair. |
| `secondary_branch_id` | INTEGER FK | The puysegur branch. Its weight is not used in a path. |

### `deformation_model`

One row per deformation model that an inversion used. 5 rows: 2 crustal, 2 hikurangi, 1 puysegur.

| Column | Type | Description |
|---|---|---|
| `deformation_model_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `nshm_id` | TEXT | The OpenSHA deformation model name in the solution file (`NZSHM22_DeformationModel` in `ruptures/logic_tree_branch.json`), for example `SBD_0_2A_HKR_MMIN7PT5_EXP_LTP2B`. Unique in a component. |
| `name` | TEXT | The name in the NSHM branch tag: `geologic`, `geodetic`, `TL` or `0.7`. Not unique: the two hikurangi deformation models are both `TL`. |

### `fault_rate_set` and `point_source_rate_set`

One row per rate set. 48 fault rate sets (36 + 9 + 3) and 22 point source rate sets (9 + 9 + 3 + 1).

| Column | Type | Description |
|---|---|---|
| `fault_rate_set_id` or `point_source_rate_set_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `toshi_id` | TEXT UNIQUE | The Toshi ID of the file that the rates come from. |

## 4. Fault source geometry

```mermaid
erDiagram
    component ||--o{ fault : "has"
    component ||--o{ rupture : "has"
    fault ||--|{ fault_section : "made of"
    rupture ||--|{ rupture_section : "made of"
    fault_section ||--o{ rupture_section : "in"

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
```

### `fault`

| Column | Type | Description |
|---|---|---|
| `fault_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `nshm_id` | INTEGER | `ParentID`. Unique in a component. |
| `name` | TEXT | For example `Alpine: Jacksons to Kaniere`. |

### `fault_section`

The geometry as the NSHM defines it. The read API builds planes from it.

| Column | Type | Description |
|---|---|---|
| `fault_section_id` | INTEGER PK | |
| `fault_id` | INTEGER FK | The component follows from the fault. |
| `nshm_id` | INTEGER | `FaultID`. Unique in a component. |
| `name` | TEXT | |
| `trace` | TEXT | The trace as a JSON list of points, as in the NSHM file: `[lon, lat]` for crustal, `[lon, lat, depth]` for hikurangi and puysegur. |
| `dip` | REAL | Degrees. |
| `dip_direction` | REAL NULL | Degrees. `NULL` where the NSHM file has none (hikurangi). |
| `rake` | REAL | Degrees. |
| `upper_depth`, `lower_depth` | REAL | km. |
| `aseismic_slip_factor` | REAL | The fraction of the slip that is aseismic. |
| `coupling_coefficient` | REAL | |

### `rupture` and `rupture_section`

| Column | Type | Description |
|---|---|---|
| `rupture_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `nshm_id` | INTEGER | `Rupture Index`. Unique in a component. |
| `magnitude` | REAL | Mw. |
| `rake` | REAL | Degrees. |
| `area` | REAL | km². |
| `length` | REAL | km. |

`rupture_section` lists the fault sections of a rupture. `position` is the order in the NSHM file, from 0. The primary key is (`rupture_id`, `position`).

## 5. Point source geometry

```mermaid
erDiagram
    component ||--|{ point_source : "has"
    point_source ||--|{ nodal_plane : "has"
    point_source ||--|{ hypocentre_depth : "has"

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
```

### `point_source`

| Column | Type | Description |
|---|---|---|
| `point_source_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `nshm_id` | TEXT | The source `id` in the NRML file. Unique in a component. |
| `lon`, `lat` | REAL | Degrees, as in the file. Some slab point sources east of 180° have `lon` < 0. |
| `upper_seismogenic_depth`, `lower_seismogenic_depth` | REAL | km. |
| `magnitude_scaling_relation` | TEXT | The OpenQuake name, for example `CScalingMSR.C=4.2`. |
| `rupture_aspect_ratio` | REAL | |

### `nodal_plane` and `hypocentre_depth`

The weights of each point source sum to 1. The primary keys are (`point_source_id`, `strike`, `dip`, `rake`) and (`point_source_id`, `depth`).

## 6. Rates

```mermaid
erDiagram
    deformation_model ||--|{ slip_rate : "gives"
    fault_section ||--|{ slip_rate : "has"
    fault_rate_set ||--|{ rupture_rate : "gives"
    rupture ||--|{ rupture_rate : "has"
    point_source_rate_set ||--|{ mfd_bin : "gives"
    point_source ||--o{ mfd_bin : "has"
    point_source_rate_set ||--o{ negative_binomial_occurrence : "gives"
    point_source ||--o{ negative_binomial_occurrence : "has"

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

| Table | Primary key | Values | Notes |
|---|---|---|---|
| `slip_rate` | (`deformation_model_id`, `fault_section_id`) | `slip_rate`, `slip_rate_std` | One row per fault section and deformation model. The build checks that all fault rate sets of a deformation model have the same slip rates. |
| `rupture_rate` | (`fault_rate_set_id`, `rupture_id`) | `rate` | Only rates > 0. |
| `mfd_bin` | (`point_source_rate_set_id`, `point_source_id`, `magnitude`) | `rate` | `magnitude` is the bin centre. Only rates > 0. Gutenberg-Richter MFDs (slab) are converted to bins of width `metadata.mfd_bin_width`. |
| `negative_binomial_occurrence` | (`point_source_rate_set_id`, `point_source_id`) | `dispersion`, `mean_rate` | A point source without a row is Poisson in that rate set. |

## 7. Metadata

| Key | Value |
|---|---|
| `nshm_version` | The NSHM model version, for example `1.0.4`. |
| `nshmdb_version` | The version of this package that built the database. |
| `built_at` | The build time, ISO 8601, UTC. |
| `mfd_bin_width` | The bin width for converted Gutenberg-Richter MFDs (0.1). |

## 8. Views

| View | Columns | Content |
|---|---|---|
| `mean_rupture_rate` | `rupture_id`, `rate` | The weighted mean rate of each rupture over the branches of its component: the sum of `branch.weight` × `rate`. A missing rate counts as zero. |
| `mean_mfd_bin` | `point_source_id`, `magnitude`, `rate` | The weighted mean MFD of each point source, in the same way. |
| `logic_tree_path` | `crustal_branch_id`, `hikurangi_branch_id`, `puysegur_branch_id`, `slab_branch_id`, `weight` | One row per logic tree path (324 rows). The weight is the product of the crustal, hikurangi and slab branch weights. |

SQLite computes a view when you query it. A query on all crustal point sources of `mean_mfd_bin` takes about 2 s. Filter on `point_source_id` with a constant value to read one point source quickly.

## 9. Indexes

The primary keys cover the lookups by rate set. These indexes cover the other lookups:

| Index | Lookup |
|---|---|
| `fault_section (fault_id)` | The fault sections of a fault. |
| `rupture_section (fault_section_id)` | The ruptures that contain a fault section. |
| `rupture_rate (rupture_id)` | The rates of a rupture in all branches. |
| `mfd_bin (point_source_id)` | The MFDs of a point source in all branches. |
| `point_source (lat, lon)` | The point sources in an area. |
| `UNIQUE (component_id, nshm_id)` on `fault`, `rupture`, `point_source` | Lookup by NSHM ID. |

`fault_section` has no `component_id`, so the build checks the uniqueness of its `nshm_id` in a component.

## 10. Example queries

The rupture rates of one branch:

```sql
SELECT r.nshm_id, r.magnitude, rr.rate
FROM branch b
JOIN rupture_rate rr USING (fault_rate_set_id)
JOIN rupture r USING (rupture_id)
WHERE b.branch_id = :branch_id;
```

The weighted mean rate of each crustal rupture:

```sql
SELECT r.nshm_id, r.magnitude, m.rate
FROM rupture r
JOIN component c USING (component_id)
JOIN mean_rupture_rate m USING (rupture_id)
WHERE c.name = 'crustal';
```

The MFD of each point source in the crustal branches with `b_value` 0.959:

```sql
SELECT b.branch_id, ps.nshm_id, m.magnitude, m.rate
FROM branch b
JOIN component c USING (component_id)
JOIN mfd_bin m USING (point_source_rate_set_id)
JOIN point_source ps USING (point_source_id)
WHERE c.name = 'crustal' AND b.b_value = 0.959;
```

All 324 logic tree paths with their weights:

```sql
SELECT * FROM logic_tree_path;
```

## 11. Size

The counts of the NSHM v1.0.4 database. The database file is about 140 MB.

| Table | Rows |
|---|---|
| `branch` | 49 (36 crustal, 9 hikurangi, 3 puysegur, 1 slab) |
| `deformation_model` | 5 |
| `fault_section` | 3,048 |
| `rupture` | 7,162 (3,884 crustal, 1,645 hikurangi, 1,633 puysegur) |
| `rupture_section` | 292,033 |
| `rupture_rate` | 48,750 |
| `slip_rate` | 5,825 |
| `point_source` | 33,053 |
| `nodal_plane` | 58,297 |
| `hypocentre_depth` | 86,177 |
| `mfd_bin` | 2,423,960 |
| `negative_binomial_occurrence` | 101,358 |
