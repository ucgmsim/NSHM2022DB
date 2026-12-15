# Database schema

This page defines the tables of the database. It uses the terms in [Terminology](Terminology.md) and the structure in [Structure](Structure.md). Each object in the structure is one table. Each link in the structure is one foreign key.

## 1. Conventions

- **Names:** table and column names are the code names from [Terminology](Terminology.md). Table names are singular.
- **Keys:** each table has an integer key `<table>_id`. The build derives it from the NSHM numbers, so it does not change on rebuild (section 1.1). Use these ids to refer to an object.
- **NSHM columns:** the `nshm_*` columns hold the ids of the GNS files. Section 1.1 explains how to use them.
- **Units:** depths, lengths and areas in km and km². Angles in degrees. Rates are annual rates (1/yr). Magnitudes are Mw.
- **Zero rates:** a rate of zero is not stored. A missing rate row means a rate of zero. A rupture that has a zero rate in all branches is not stored.
- **Nullable columns:** a column is `NULL` only where the value does not apply (for example `time_dependent` for a hikurangi branch). The column tables below mark these.

### 1.1 Identifiers

The ids derive from the GNS numbers. The build does not depend on the order of the API response or on the order of the components. A rebuild of the same `nshm_version` with the same `schema_version` gives the same ids.

| Id | Formula |
|---|---|
| `component_id` | Fixed: `crustal` 1, `hikurangi` 2, `puysegur` 3, `slab` 4. |
| `fault_id` | `component_id * 1000000 + nshm_parent_id` |
| `fault_section_id` | `component_id * 1000000 + nshm_fault_id` |
| `fault_rupture_id` | `component_id * 1000000 + nshm_rupture_index` |
| `point_source_id` | `component_id * 1000000 + n`, where `n` is the number in `nshm_source_id` |
| `branch_id` | `component_id * 100 + rank`, where `rank` is the 1-based position of `nshm_tag` among the sorted `nshm_tag` values of the component |
| `point_source_rate_set_id` | `component_id * 100 + rank`, where `rank` is the 1-based position of the rate set when the rate sets of the component are ordered by the smallest `nshm_tag` of the branches that use them |

For example, the crustal rupture with `Rupture Index` 71072 has `fault_rupture_id` 1071072. The point source `hik000001` has `point_source_id` 2000001.

The build stops with an error in these cases:

- An NSHM number is negative or is 1,000,000 or more.
- A rank is 100 or more.
- A point source id is not a 3-letter prefix and digits, for example `cru000001`.

The `nshm_*` columns hold the GNS ids for reference only. The database and the read API use the internal ids. Use the `nshm_*` columns only to compare with GNS or OpenQuake output.

The meaning of the `nshm_*` columns:

| Column | Table | GNS name |
|---|---|---|
| `nshm_parent_id` | `fault` | `ParentID` |
| `nshm_fault_id` | `fault_section` | `FaultID`. GNS calls a fault section a "fault" and a fault a "parent". |
| `nshm_rupture_index` | `fault_rupture` | `Rupture Index` |
| `nshm_source_id` | `point_source` | The `id` of the NRML `pointSource`. OpenQuake calls it the source id. |
| `nshm_tag` | `branch` | The branch tag |

## 2. Overview

Eleven tables in four groups:

1. **Logic tree:** `component`, `branch`.
2. **Fault source geometry:** `fault`, `fault_section`, `fault_rupture`, `fault_rupture_section`.
3. **Point source geometry:** `point_source`, `nodal_plane`, `hypocentre_depth`.
4. **Rates:** `fault_rupture_rate`, `mfd_bin`.

A `metadata` key-value table holds the build information. One view, `logic_tree_path`, gives the logic tree paths (section 8). The metadata table and the view are not in the diagrams.

```mermaid
erDiagram
    component ||--|{ branch : "has"
    branch |o--o| branch : "coupled"

    component ||--o{ fault : "has"
    component ||--o{ fault_rupture : "has"
    fault ||--|{ fault_section : "made of"
    fault_rupture ||--|{ fault_rupture_section : "made of"
    fault_section ||--o{ fault_rupture_section : "in"

    component ||--|{ point_source : "has"
    point_source ||--|{ nodal_plane : "has"
    point_source ||--|{ hypocentre_depth : "has"

    branch ||--o{ fault_rupture_rate : "gives"
    fault_rupture ||--|{ fault_rupture_rate : "has"
    point_source ||--o{ mfd_bin : "has"
```

## 3. Logic tree

```mermaid
erDiagram
    component ||--|{ branch : "has"
    branch |o--o| branch : "coupled"

    component {
        INTEGER component_id PK
        TEXT name UK "crustal, hikurangi, puysegur, slab"
        TEXT tectonic_region_type
    }
    branch {
        INTEGER branch_id PK
        INTEGER component_id FK
        REAL weight
        TEXT deformation_model "NULL for slab"
        INTEGER point_source_rate_set_id "shared by branches"
        INTEGER time_dependent "crustal only, 0 or 1"
        REAL b_value "NULL for slab"
        REAL m5_rate "NULL for slab"
        REAL scaling_constant "NULL for slab"
        REAL rate_scaling "NULL for slab"
        TEXT slab_rate_model "slab only"
        INTEGER slab_depth_surfaces "slab only"
        TEXT nshm_tag UK "provenance"
        INTEGER coupled_branch_id FK "hikurangi only"
    }
```

### `component`

One row per component. 4 rows.

| Column | Type | Description |
|---|---|---|
| `component_id` | INTEGER PK | |
| `name` | TEXT UNIQUE | `crustal`, `hikurangi`, `puysegur` or `slab`. |
| `tectonic_region_type` | TEXT | The OpenQuake tectonic region type, for example `Active Shallow Crust`. |

### `branch`

One row per branch. 49 rows. The branch parameters are columns, so that you can filter on them directly.

| Column | Type | Description |
|---|---|---|
| `branch_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `weight` | REAL | The weights of the branches of a component sum to 1. |
| `deformation_model` | TEXT NULL | The deformation model name in the NSHM branch tag: `geologic`, `geodetic`, `TL` or `0.7`. `NULL` for `slab`. |
| `point_source_rate_set_id` | INTEGER | Identifies the point source rate set of the branch: the MFDs from one NRML point source file. It has no table and no foreign key. `mfd_bin` holds the rows of the set. Several branches share one, because the MFDs depend only on `b_value`, `m5_rate` and `rate_scaling`. |
| `time_dependent` | INTEGER NULL | 1 or 0. `crustal` only. |
| `b_value`, `m5_rate`, `scaling_constant`, `rate_scaling` | REAL NULL | `NULL` for `slab`. |
| `slab_rate_model` | TEXT NULL | `slab` only. |
| `slab_depth_surfaces` | INTEGER NULL | `slab` only. |
| `nshm_tag` | TEXT | The NSHM branch tag, for example `[dmgeodetic, tdFalse, bN[0.823, 2.7], C4.2, s0.66]`. Unique in a component. Provenance only. |
| `coupled_branch_id` | INTEGER FK NULL | `hikurangi` only: the puysegur branch with the same `rate_scaling` rank. `NULL` for all other branches. The path weight uses the hikurangi weight only. See section 3.2 of [Structure](Structure.md). |

### Point source rate set

A point source rate set is the MFDs of all point sources of a component, from one NRML point source file. It has no table. The column `point_source_rate_set_id` of `branch` and of `mfd_bin` identifies it. The ID is `component_id * 100 + rank` (section 1.1), so it is unique across all components. There are 22 point source rate sets (9 crustal, 9 hikurangi, 3 puysegur, 1 slab). Several branches can share one. Thus the MFDs are stored once per file, not once per branch.

## 4. Fault source geometry

```mermaid
erDiagram
    component ||--o{ fault : "has"
    component ||--o{ fault_rupture : "has"
    fault ||--|{ fault_section : "made of"
    fault_rupture ||--|{ fault_rupture_section : "made of"
    fault_section ||--o{ fault_rupture_section : "in"

    fault {
        INTEGER fault_id PK
        INTEGER component_id FK
        INTEGER nshm_parent_id "ParentID"
        TEXT name
    }
    fault_section {
        INTEGER fault_section_id PK
        INTEGER fault_id FK
        INTEGER nshm_fault_id "FaultID"
        TEXT name
        TEXT trace "JSON list of points"
        REAL dip
        REAL dip_direction "NULL for hikurangi"
        REAL rake
        REAL upper_depth "km"
        REAL lower_depth "km"
    }
    fault_rupture {
        INTEGER fault_rupture_id PK
        INTEGER component_id FK
        INTEGER nshm_rupture_index "Rupture Index"
        REAL magnitude
        REAL rake
        REAL area "km2"
        REAL length "km"
    }
    fault_rupture_section {
        INTEGER fault_rupture_id PK, FK
        INTEGER position PK "0, 1, 2, ..."
        INTEGER fault_section_id FK
    }
```

### `fault`

| Column | Type | Description |
|---|---|---|
| `fault_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `nshm_parent_id` | INTEGER | `ParentID`. Unique in a component. |
| `name` | TEXT | For example `Alpine: Jacksons to Kaniere`. |

### `fault_section`

The geometry as the NSHM defines it. The read API builds planes from it.

| Column | Type | Description |
|---|---|---|
| `fault_section_id` | INTEGER PK | |
| `fault_id` | INTEGER FK | The component follows from the fault. |
| `nshm_fault_id` | INTEGER | `FaultID`. GNS calls a fault section a "fault" and a fault a "parent". Unique in a component, because `fault_section_id` is derived from it. |
| `name` | TEXT | |
| `trace` | TEXT | The trace as a JSON list of points, as in the NSHM file: `[lon, lat]` for crustal, `[lon, lat, depth]` for hikurangi and puysegur. |
| `dip` | REAL | Degrees. |
| `dip_direction` | REAL NULL | Degrees. `NULL` where the NSHM file has none (hikurangi). |
| `rake` | REAL | Degrees. |
| `upper_depth`, `lower_depth` | REAL | km. |

### `fault_rupture` and `fault_rupture_section`

| Column | Type | Description |
|---|---|---|
| `fault_rupture_id` | INTEGER PK | |
| `component_id` | INTEGER FK | |
| `nshm_rupture_index` | INTEGER | `Rupture Index`. Unique in a component. |
| `magnitude` | REAL | Mw. |
| `rake` | REAL | Degrees. |
| `area` | REAL | km². The area in the NSHM file. It includes the reduction for aseismic slip. |
| `length` | REAL | km. |

`fault_rupture` holds the fault ruptures. Point sources have no rupture table. `fault_rupture_section` lists the fault sections of a fault rupture. `position` is the order in the NSHM file, from 0. The primary key is (`fault_rupture_id`, `position`).

## 5. Point source geometry

```mermaid
erDiagram
    component ||--|{ point_source : "has"
    point_source ||--|{ nodal_plane : "has"
    point_source ||--|{ hypocentre_depth : "has"

    point_source {
        INTEGER point_source_id PK
        INTEGER component_id FK
        TEXT nshm_source_id "e.g. cru000001"
        REAL lon
        REAL lat
        REAL upper_seismogenic_depth "km"
        REAL lower_seismogenic_depth "km"
        REAL dispersion "NULL: Poisson"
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
| `nshm_source_id` | TEXT | The `id` of the `pointSource` in the NRML file (OpenQuake: source id), for example `cru000001`. Unique in a component. |
| `lon`, `lat` | REAL | Degrees, as in the file. Some slab point sources east of 180° have `lon` < 0. |
| `upper_seismogenic_depth`, `lower_seismogenic_depth` | REAL | km. |
| `dispersion` | REAL NULL | The dispersion of the negative binomial occurrence model (OpenQuake `alpha`). Must be > 0. `NULL` means the point source is Poisson. Only crustal point sources have a value. It is the same in all NRML files. |

### `nodal_plane` and `hypocentre_depth`

The weights of each point source sum to 1. The primary keys are (`point_source_id`, `strike`, `dip`, `rake`) and (`point_source_id`, `depth`).

## 6. Rates

```mermaid
erDiagram
    branch ||--o{ fault_rupture_rate : "gives"
    fault_rupture ||--|{ fault_rupture_rate : "has"
    point_source ||--o{ mfd_bin : "has"

    fault_rupture_rate {
        INTEGER branch_id PK, FK
        INTEGER fault_rupture_id PK, FK
        REAL rate "> 0"
    }
    mfd_bin {
        INTEGER point_source_rate_set_id PK "one per NRML file"
        INTEGER point_source_id PK, FK
        REAL magnitude PK "bin centre"
        REAL rate "> 0"
    }
```

| Table | Primary key | Values | Notes |
|---|---|---|---|
| `fault_rupture_rate` | (`branch_id`, `fault_rupture_id`) | `rate` | One row per branch and rupture. Only rates > 0. |
| `mfd_bin` | (`point_source_rate_set_id`, `point_source_id`, `magnitude`) | `rate` | `point_source_rate_set_id` identifies the point source rate set (no foreign key). `magnitude` is the bin centre. Only rates > 0. Gutenberg-Richter MFDs (slab) are converted to bins of width `metadata.mfd_bin_width`. |

## 7. Metadata

| Key | Value |
|---|---|
| `nshm_version` | The NSHM model version, for example `1.0.4`. |
| `schema_version` | The version of the tables, the columns and the id scheme, an integer (currently 1). The package bumps it on any such change. `NSHMDB` checks it when it opens a file. It raises `ValueError` if the key is missing or differs from the version of the package. |
| `nshmdb_version` | The version of this package that built the database. |
| `built_at` | The build time, ISO 8601, UTC. |
| `mfd_bin_width` | The bin width for converted Gutenberg-Richter MFDs (0.1). |

## 8. Views

| View | Columns | Content |
|---|---|---|
| `logic_tree_path` | `crustal_branch_id`, `hikurangi_branch_id`, `puysegur_branch_id`, `slab_branch_id`, `weight` | One row per logic tree path (324 rows). The weight is the product of the crustal, hikurangi and slab branch weights. |

## 9. Indexes

The primary keys cover the lookups by rate set. These indexes cover the other lookups:

| Index | Lookup |
|---|---|
| `fault_section (fault_id)` | The fault sections of a fault. |
| `fault_rupture_section (fault_section_id)` | The ruptures that contain a fault section. |
| `fault_rupture_rate (fault_rupture_id)` | The rates of a rupture in all branches. |
| `point_source (lat, lon)` | The point sources in an area. |
| `UNIQUE (component_id, nshm_*)` on `fault`, `fault_rupture`, `point_source` | Lookup by the GNS id. |

`fault_section` has no `component_id`. Its primary key is derived from `nshm_fault_id` and the component, so `nshm_fault_id` is unique in a component.

## 10. Example queries

The rupture rates of one branch:

```sql
SELECT r.fault_rupture_id, r.magnitude, rr.rate
FROM fault_rupture_rate rr
JOIN fault_rupture r USING (fault_rupture_id)
WHERE rr.branch_id = :branch_id;
```

The weighted mean rate of each crustal rupture. A missing rate counts as zero, so the sum over the rows that exist is the mean:

```sql
SELECT r.fault_rupture_id, r.magnitude, SUM(b.weight * rr.rate) AS rate
FROM fault_rupture_rate rr
JOIN branch b USING (branch_id)
JOIN fault_rupture r USING (fault_rupture_id)
JOIN component c ON c.component_id = r.component_id
WHERE c.name = 'crustal'
GROUP BY r.fault_rupture_id;
```

The weighted mean MFD of each crustal point source. Several branches share one point source rate set. Sum the branch weights of each rate set first, then multiply by the rate:

```sql
SELECT ps.point_source_id, m.magnitude, SUM(w.weight * m.rate) AS rate
FROM mfd_bin m
JOIN (
    SELECT point_source_rate_set_id, SUM(weight) AS weight
    FROM branch
    GROUP BY point_source_rate_set_id
) AS w USING (point_source_rate_set_id)
JOIN point_source ps USING (point_source_id)
JOIN component c ON c.component_id = ps.component_id
WHERE c.name = 'crustal'
GROUP BY ps.point_source_id, m.magnitude;
```

The primary key of `mfd_bin` starts with `point_source_rate_set_id`. Always constrain the rate set. To read one point source, also filter on `m.point_source_id`: the query then reads only the rows of that point source. A query on `point_source_id` alone scans the whole table. The query on all crustal point sources takes a few seconds.

The MFD of each point source in the crustal branches with `b_value` 0.959:

```sql
SELECT b.branch_id, ps.point_source_id, m.magnitude, m.rate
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

The counts of the NSHM v1.0.4 database. The database file is about 95 MB.

| Table | Rows |
|---|---|
| `branch` | 49 (36 crustal, 9 hikurangi, 3 puysegur, 1 slab) |
| `fault_section` | 3,048 |
| `fault_rupture` | 7,162 (3,884 crustal, 1,645 hikurangi, 1,633 puysegur) |
| `fault_rupture_section` | 292,033 |
| `fault_rupture_rate` | 48,750 |
| `point_source` | 33,053 |
| `nodal_plane` | 58,297 |
| `hypocentre_depth` | 86,177 |
| `mfd_bin` | 2,423,960 |
