# The NSHM 2022 source model and the database

This document explains the seismicity rate model (SRM) of the New Zealand National Seismic Hazard Model 2022 (NSHM, version 1.0.4), the files that define it, and how the database stores it. The schema is in [`nshmdb/schema/schema.sql`](../nshmdb/schema/schema.sql).

The database stores the full SRM: every logic tree branch, every fault rupture with a non-zero rate and every distributed seismicity (DS) point source, with the rates of each branch. It stores only the hazard sources, not the other inversion outputs. It does not store the ground motion characterisation model (GMCM).

Statements marked *(inferred)* are our reading of the data or the reports. The sources do not state them directly. References are in [section 9](#9-references): G24 is Gerstenberger et al. (2024), SR47 and SR57 are the GNS science reports.

## 1. The seismicity rate model

### 1.1 Two model classes

The SRM has two classes of model (G24 p. 186):

- The **inversion fault model (IFM)** puts earthquakes on known faults. It uses the UCERF3 "grand inversion" in OpenSHA. A **rupture set** lists all plausible ruptures, where a rupture is a set of fault sections that break together. The inversion finds an annual rate for each rupture. It fits slip rates, a regional magnitude-frequency distribution (MFD) target, paleoseismic recurrence and smoothness constraints. Most ruptures get a rate of zero.
- The **distributed seismicity model (DSM)** puts earthquakes everywhere, on a 0.1° grid of point sources. It does not place them on the large faults.

### 1.2 Four components

The SRM has four tectonic components. The logic tree has one branch set for each component.

| Branch set | Component | IFM | DSM | OpenQuake tectonic region |
|---|---|---|---|---|
| `CRU` | Crustal (upper plate, < 40 km) | Yes | Yes | Active Shallow Crust |
| `HIK` | Hikurangi-Kermadec subduction interface | Yes | Yes | Subduction Interface |
| `PUY` | Puysegur subduction interface | Yes | Yes | Subduction Interface |
| `SLAB` | Intraslab | No | Yes | Subduction Intraslab |

The crustal, Hikurangi and Puysegur inversions are independent. The SRM has no joint crustal-interface ruptures (G24 p. 198).

### 1.3 How the IFM and the DSM combine

The IFM and the DSM are not alternative branches. For each branch, both are used and their rates add (G24 p. 205-206):

- Below the IFM minimum magnitude, only the DSM has rates. The IFM minimum is Mw 6.9 for crustal, 7.5 for Hikurangi and 7.0 for Puysegur (G24 p. 199).
- Above it, both models have rates. For crustal, the DSM rates are tapered to avoid double counting. Inside 3D fault polygons (12 km buffer), the DSM weight goes from 100 % at the polygon edge to 0 at the fault. Outside the polygons, the DSM weight goes from 100 % at the IFM minimum to 20 % at Mw 8.0 (SR47 p. 140). The crustal DS file names carry the tokens `plyadj` and `ratestapered` for this *(inferred)*.
- No polygons are used for the subduction interfaces (G24 p. 197).

The DS files in the database already contain these adjustments. To get the total rate for a branch, add the IFM rupture rates and the DS rates of that branch.

### 1.4 Distributed seismicity, per component

- **Crustal:** a multiplicative hybrid model of spatial covariates (file token `MULTOT1346`), combined 80/20 with EEPAS (`EEPAScomb`). Gruenthal declustering is used for the spatial distribution (`Gru`). A floor is applied in the low-strain-rate zone (`npFloor`) (G24 p. 193-196; SR47 p. 27-49). Mw 5.0 to 8.0. Four regional depth distributions with three layers in the top 40 km. Mechanisms come from neotectonic domains.
- **Negative binomial rates:** in the lowest-rate zones, crustal DS sources use a negative binomial temporal occurrence model, not Poisson. `mu` is the mean rate and `alpha` > 0 the dispersion; `alpha` → 0 gives Poisson (Iturrieta et al. 2024, eq. 5). In the files, 11,262 of the 19,029 crustal sources have it. All other sources are Poisson.
- **Hikurangi interface:** Mw 5.0 to < 7.5, on the IFM interface geometry, with rates that follow the "locked to trench" slip deficit. Rake is 90° (G24 p. 195).
- **Puysegur interface:** Mw < 7.0. The reports say that Puysegur has no separate DSM and that the hybrid carries it (G24 p. 195). The Weka logic tree still has a Puysegur DS file (`INT_puy`) for each branch.
- **Slab:** uniform rates per area zone on one mid-slab surface (branch `[runiform, d1]`). The slab goes to about 250 km depth (Hikurangi) and 150 km (Puysegur). Mmax is 8.15. The MFD is a truncated Gutenberg-Richter (GR) MFD (G24 p. 197; SR47 p. 51-55).

## 2. The logic tree

### 2.1 Branch tags

Each Weka branch has a `tag`. The tag holds the branch parameters. The database stores the tag in `branch.tag` and the parsed parameters in `branch_parameter`.

| Parameter | Meaning | Values in v1.0.4 |
|---|---|---|
| `dm` | Deformation model, i.e. the fault slip rates. Crustal: `geologic` (NZ CFM v1.0) or `geodetic` (slip deficit from geodetic strain). Hikurangi: `TL`, locked to trench *(inferred)*. Puysegur: `0.7`, the coupling coefficient *(inferred)*. | CRU `geologic`, `geodetic`; HIK `TL`; PUY `0.7` |
| `td` | Time dependence of the fault ruptures (BPT conditional probability, IFM only). | CRU `True`, `False` |
| `bN` | GR b-value and N, the annual rate of Mw ≥ 5 in the component region. The pair is used for the IFM target MFD. | CRU (0.823, 2.7), (0.959, 3.4), (1.089, 4.6); HIK (0.95, 16.5), (1.097, 21.5), (1.241, 27.9); PUY (0.902, 4.6) |
| `C` | Magnitude-area scaling constant in Mw = log10(A) + C, A in km². | CRU 4.2; HIK and PUY 4.0 |
| `s` | N-scaling (moment-rate scaling) factor. It models the overdispersion of the observed rates (G24 p. 192). | CRU 0.66, 1.0, 1.41; HIK 0.42, 1.0, 1.58; PUY 0.28, 1.0, 1.72 |
| `r` | Slab rate model. | SLAB `uniform` |
| `d` | Number of slab depth surfaces. | SLAB `1` |

`bN` is stored as two parameters, `b` and `N`.

### 2.2 Branch counts

| Branch set | Branches | Parameters that vary |
|---|---|---|
| `CRU` | 36 | `dm` (2) × `td` (2) × `bN` (3) × `s` (3) |
| `HIK` | 9 | `bN` (3) × `s` (3) |
| `PUY` | 3 | `s` (3) |
| `SLAB` | 1 | none |

The weights in each branch set sum to 1. They are the final weights from the Weka API. They include an inversion goodness-of-fit factor, so they differ from the marginal weights in the figures of SR57 (SR47 p. 62).

**HIK and PUY are coupled.** In the full SRM, the Hikurangi and Puysegur `s` branches go together: low with low, mid with mid, high with high (SR57 p. 14). The composite SRM has 36 × 9 = 324 branches. The Weka API, and so the database, keeps `HIK` and `PUY` as separate branch sets. To combine them, join on the `s` parameter.

### 2.3 Source files

Each branch has one or two source files:

- **Inversion solution** (CRU, HIK, PUY): an OpenSHA fault system solution zip. One file per branch, not shared.
- **DS file** (all four sets): an OpenQuake NRML 0.4 source model with point sources. DS files are shared between branches. A DS file depends on (b, s) only, so the 4 crustal branches that differ in `dm` and `td` share one file. There are 9 crustal, 9 Hikurangi, 3 Puysegur and 1 slab DS files.

The N in a DS file name is the DSM N of the branch multiplied by `s`. For example, `..._b0.96_N3.17`, `N4.80` and `N6.77` are N = 4.8 × 0.66, 1.0 and 1.41. The DSM N differs from the IFM N in the tag (crustal DSM N is 3.9, 4.8, 6.4; SR47 p. 23), because the DSM N also counts events that the IFM N excludes.

## 3. Where the data comes from

### 3.1 Weka API

The build uses the GNS Weka GraphQL API (`https://nshm-api.gns.cri.nz/weka-app-api/graphql`, needs an API key). This query returns the logic tree:

```graphql
get_model(version: "NSHM_v1.0.4") {
  source_logic_tree { branch_sets {
    short_name long_name
    branches { tag weight sources {
      __typename
      ... on BranchInversionSource { inversion_id rupture_set_id nrml_id }
      ... on BranchDistributedSource { nrml_id }
    } }
  } }
}
```

All IDs are base64-encoded Toshi IDs, e.g. `RmlsZToxMzA3MTk=` is `File:130719`. A file is downloaded with `node(id) { ... on FileInterface { file_name file_url } }`:

- For an inversion source, the build downloads `inversion_id` (the OpenSHA solution zip). `nrml_id` is the OpenQuake version of the same solution. It is stored only as a cross-reference.
- For a DS source, the build downloads `nrml_id` (the NRML file).

Each fault branch set has exactly one `rupture_set_id`. So all branches of a set share the rupture set.

### 3.2 OpenSHA solution zip

The build reads these files from each zip:

| File | Content |
|---|---|
| `ruptures/fault_sections.geojson` | One feature per fault section: the trace (LineString) and properties |
| `ruptures/properties.csv` | Per rupture: `Magnitude`, `Average Rake (degrees)`, `Area (m^2)`, `Length (m)` |
| `ruptures/indices.csv` | Per rupture: the number of sections, then the section indices, in order |
| `solution/rates.csv` | Per rupture: `Annual Rate` |

The zip has other files that the build does not read, because they are not hazard sources:

- `ruptures/sub_seismo_on_fault_mfds.csv` (crustal only): an MFD per section for the magnitudes below the IFM minimum. It is part of the inversion target. The DSM carries these rates in the hazard calculation *(inferred, G24 Fig. 13)*.
- `solution/old-rates.csv` and `solution/mre.json` (time-dependent solutions only). For a `td = True` branch, `rates.csv` holds the time-dependent rates: the BPT conditional probability of each rupture in the next 100 years, based on the time since the most recent event, expressed as an annual rate. `old-rates.csv` holds the time-independent rates before this adjustment. The hazard uses `rates.csv`. `mre.json` holds the settings: `{"MREdata": "CFM_1_1", "forecastTimespan": "100", "histOpenInterval": "200.0", "currentYear": "2022"}`.
- The inversion targets, paleo data, slip rate targets and annealing progress.

The zips carry a `WARNING.md`: solvis modified them and may have filtered `rates.csv`, `properties.csv` and `indices.csv`.

### 3.3 DS NRML file

Each DS source is an OpenQuake `pointSource` with:

- `id`, `name`, `tectonicRegion`, and for negative binomial sources `tom="NegativeBinomialTOM" alpha= mu=`
- `pointGeometry`: `gml:pos` (lon lat), `upperSeismoDepth`, `lowerSeismoDepth`
- `magScaleRel` and `ruptAspectRatio`
- an MFD: `incrementalMFD minMag binWidth` with `occurRates` (CRU, HIK, PUY), or `truncGutenbergRichterMFD aValue bValue minMag maxMag` (SLAB)
- `nodalPlaneDist`: one or more `nodalPlane strike dip rake probability`
- `hypoDepthDist`: one or more `hypoDepth depth probability`

Each location has one source per magnitude range, with consecutive ids (e.g. `cru000001` to `cru000003`). The lowest range uses `PointMSR` with aspect ratio 1.0. The upper ranges use `CScalingMSR` with aspect ratio 1.3.

| Branch set | Locations | Sources | Magnitude ranges |
|---|---|---|---|
| `CRU` | 6,343 | 19,029 | 5.0-6.5, 6.6-7.5, 7.6-8.0 |
| `HIK` | 2,122 | 4,244 | 5.0-6.0, 6.1-7.1 or 7.5 |
| `PUY` | 193 | 386 | 5.0-6.0, 6.1-7.0 |
| `SLAB` | 4,697 | 9,394 | 5.0-6.5, 6.6-8.15 |

## 4. What changes between branches

All branches of a branch set share the geometry. The build asserts this. The table shows what is shared and what is stored per source file.

| Data | Shared in the branch set | Per source file |
|---|---|---|
| Fault section geometry (trace, dip, depths, rake) | Yes | |
| Fault section `SlipRate`, `SlipRateStdDev` | | Yes, they depend on `dm` |
| Rupture sections, magnitude, rake, area, length | Yes (one `C` per set) | |
| Rupture rate | | Yes |
| DS location, depths, magnitude ranges, MSR, nodal planes, hypocentre depths | Yes | |
| DS MFD rates | | Yes |
| DS negative binomial `alpha`, `mu` | | Yes (crustal) |

## 5. Database schema

### 5.1 Overview

```mermaid
erDiagram
    branch_set ||--o{ branch : has
    branch ||--o{ branch_parameter : has
    branch ||--o{ branch_source : uses
    source_file ||--o{ branch_source : "used by"
    branch_set ||--o{ source_file : has

    branch_set ||--o{ parent_fault : has
    parent_fault ||--o{ fault_section : has
    rupture ||--o{ rupture_section : "made of"
    fault_section ||--o{ rupture_section : "part of"
    branch_set ||--o{ ds_source : has
    ds_source ||--o{ ds_nodal_plane : has
    ds_source ||--o{ ds_hypo_depth : has

    source_file ||--o{ rupture_rate : gives
    rupture ||--o{ rupture_rate : has
    source_file ||--o{ fault_section_slip_rate : gives
    fault_section ||--o{ fault_section_slip_rate : has
    source_file ||--o{ ds_mfd : gives
    ds_source ||--o{ ds_mfd : has
    source_file ||--o{ ds_temporal_model : gives
    ds_source ||--o{ ds_temporal_model : has
```

The tables are in three groups:

1. **Logic tree:** `branch_set`, `branch`, `branch_parameter`, `source_file`, `branch_source`.
2. **Geometry, stored once per branch set:** `parent_fault`, `fault_section`, `rupture`, `rupture_section`, `ds_source`, `ds_nodal_plane`, `ds_hypo_depth`.
3. **Values per source file:** `rupture_rate`, `fault_section_slip_rate`, `ds_mfd`, `ds_temporal_model`.

The values are keyed by source file, not by branch, because branches share DS files. To get the values of a branch, join through `branch_source`.

### 5.2 Tables

- **`metadata`:** key-value pairs about the build: `nshm_version`, `nshmdb_version`, `built_at`, `ds_gr_bin_width`.
- **`branch_set`:** one row per component. `rupture_set_toshi_id` is NULL for `SLAB`.
- **`branch`:** `tag` and `weight`.
- **`branch_parameter`:** the parsed tag, one row per parameter. Values are text; cast them in SQL as needed.
- **`source_file`:** `kind` is `inversion` or `distributed`. `toshi_id` is the downloaded file. `nrml_id` is the OpenQuake file.
- **`branch_source`:** joins branches and source files.
- **`parent_fault`:** a named fault, e.g. "Wellington: Wairarapa". For the interfaces, there is one parent fault for the whole interface.
- **`fault_section`:** one fault section, as NSHM defines it. `trace` is the GeoJSON coordinate list, as JSON text. The read API builds the planes from the trace, `dip`, `dip_dir` and the depths. `dip_dir` is NULL for Hikurangi, because the file has none.
- **`rupture`:** one rupture of the rupture set, with its properties. Only the ruptures with a non-zero rate in at least one branch are stored. `nshm_id` keeps the index of the full rupture set.
- **`rupture_section`:** the sections of each rupture, in the file order (`section_order`).
- **`ds_source`:** one point source (one location and one magnitude range).
- **`ds_nodal_plane`, `ds_hypo_depth`:** the nodal plane and hypocentre depth distributions of a DS source. The weights of each source sum to 1.
- **`rupture_rate`:** annual rate per rupture and source file. For time-dependent (`td = True`) branches, this is the time-dependent rate.
- **`fault_section_slip_rate`:** slip rate and its standard deviation (mm/yr) per section and source file.
- **`ds_mfd`:** annual rate per DS source, magnitude bin and source file. `magnitude` is the bin centre.
- **`ds_temporal_model`:** `alpha` and `mu` of the negative binomial model, for the sources that have one in a file.

### 5.3 Conventions

- Rates are annual. Rows with a zero rate are not stored.
- Depths are in km, positive down. Area is in m², length in m, as in the OpenSHA files.
- `nshm_id` is the ID in the source files: `FaultID`, `ParentID`, `Rupture Index` or the DS source `id`.
- DS bin centre magnitudes are rounded to 2 decimals, to remove float noise from `minMag + i × binWidth`.

### 5.4 Approximate size

| Table | Rows |
|---|---|
| `rupture` | tens of thousands (the rupture sets have 411,270 CRU, 23,675 HIK and 15,800 PUY ruptures, but only about 600 to 1,700 have a non-zero rate per solution) |
| `rupture_section` | about 1 million (three crustal solutions alone give 2,443 ruptures and 66,164 rows) |
| `rupture_rate` | about 50,000 |
| `ds_source` | 33,053 |
| `ds_mfd` | a few million |

## 6. Mapping from the files to the database

### 6.1 Logic tree (Weka API)

| Source | Table.column |
|---|---|
| `branch_set.short_name`, `long_name` | `branch_set.short_name`, `long_name` |
| `tectonicRegion` of the DS sources | `branch_set.tectonic_region` |
| the single `rupture_set_id` of the set | `branch_set.rupture_set_toshi_id` |
| `branch.tag`, `weight` | `branch.tag`, `weight` |
| parsed `tag` | `branch_parameter.name`, `value` |
| `inversion_id` or DS `nrml_id`, and `nrml_id`, `file_name` | `source_file.toshi_id`, `nrml_id`, `file_name` |
| the branch's `sources` | `branch_source` |

### 6.2 `fault_sections.geojson`

| Property | Table.column |
|---|---|
| `FaultID` | `fault_section.nshm_id` |
| `FaultName` | `fault_section.name` |
| `ParentID`, `ParentName` | `parent_fault.nshm_id`, `name` |
| geometry `coordinates` | `fault_section.trace` |
| `DipDeg`, `DipDir`, `Rake` | `fault_section.dip`, `dip_dir`, `rake` |
| `UpDepth`, `LowDepth` | `fault_section.upper_depth`, `lower_depth` |
| `AseismicSlipFactor`, `CouplingCoeff` | `fault_section.aseismic_slip_factor`, `coupling_coeff` |
| `SlipRate`, `SlipRateStdDev` | `fault_section_slip_rate.slip_rate`, `slip_rate_std` |

### 6.3 Rupture files

| Source | Table.column |
|---|---|
| `properties.csv`: `Rupture Index`, `Magnitude`, `Average Rake (degrees)`, `Area (m^2)`, `Length (m)` | `rupture.nshm_id`, `magnitude`, `rake`, `area`, `length` |
| `indices.csv`: section indices in order | `rupture_section.fault_section_id`, `section_order` |
| `rates.csv`: `Annual Rate` > 0 | `rupture_rate.rate` |

`properties.csv` and `indices.csv` rows are stored only for the ruptures with a non-zero rate in at least one branch of the set.

### 6.4 DS NRML

| Source | Table.column |
|---|---|
| `pointSource id` | `ds_source.nshm_id` |
| `gml:pos` | `ds_source.lon`, `lat` |
| `upperSeismoDepth`, `lowerSeismoDepth` | `ds_source.upper_seismo_depth`, `lower_seismo_depth` |
| `magScaleRel`, `ruptAspectRatio` | `ds_source.mag_scale_rel`, `rupture_aspect_ratio` |
| `nodalPlane strike dip rake probability` | `ds_nodal_plane.strike`, `dip`, `rake`, `weight` |
| `hypoDepth depth probability` | `ds_hypo_depth.depth`, `weight` |
| `incrementalMFD`: bin i has centre `minMag + i × binWidth`, rate > 0 | `ds_mfd.magnitude`, `rate` |
| `truncGutenbergRichterMFD`: see below | `ds_mfd.magnitude`, `rate` |
| `tom`, `alpha`, `mu` | `ds_temporal_model.alpha`, `mu` |

**Truncated GR binning.** The NRML file has no bin width. OpenQuake takes it from `width_of_mfd_bin` in the job configuration. NSHM v1.0.4 uses 0.1 (`nzshm-model` 0.16.0, `resources/HAZARD_CONFIG_JSON/oq_config_nshm_v1.0.4.json`). The database stores this value in `metadata.ds_gr_bin_width`. The build follows OpenQuake (`openquake/hazardlib/mfd/truncated_gr.py`):

1. Round `minMag` and `maxMag` to the bin width with Python `round` (half to even).
2. Put the bin centres between the two rounded limits, at `low + (i + 0.5) × width`.
3. Each bin rate is the GR rate between its edges: `10^(a - b·m_low) - 10^(a - b·m_high)`.

`8.15 / 0.1` is exactly 81.5 in floating point and rounds to 82. So the upper slab range 6.6-8.15 has 16 bins with centres 6.65 to 8.15. The lower range 5.0-6.5 has 15 bins with centres 5.05 to 6.45.

## 7. Caveats

1. **Hikurangi DS depths.** For every Hikurangi and Puysegur DS source, the hypocentre depth is `upperSeismoDepth` + 5 km and `lowerSeismoDepth` is `upperSeismoDepth` + 90 km. 1,396 of the 2,122 Hikurangi locations have hypocentre depth 0 km (`upperSeismoDepth` -5 km), some below the central North Island. There, the interface is 20 to 50 km deep. The reports say only that the sources lie on the IFM interface geometry (G24 p. 195). This is not resolved. The database stores the values as in the file.
2. **Antimeridian.** 298 slab sources (Kermadec) have negative longitude. The database stores the longitudes as in the file. Take care in spatial queries and plots.
3. **Point source ruptures.** OpenQuake centres the finite rupture of a point source on the hypocentre and clips it to the seismogenic depth window. `magScaleRel` and `ruptAspectRatio` give the size. `PointMSR` gives a near-zero area.
4. **Weka weights versus report figures.** Use the weights in the database. The figures in SR57 show marginal weights.
5. **Declustering label.** The final logic tree says "Helm+GK" (G24 Fig. 1; SR57 Table 3.1). SR47 (p. 36) and the file names say Gruenthal. This does not affect the database.

## 8. Example queries

Rupture rates for one branch:

```sql
SELECT r.nshm_id, r.magnitude, rr.rate
FROM branch b
JOIN branch_source bs USING (branch_id)
JOIN rupture_rate rr USING (source_file_id)
JOIN rupture r USING (rupture_id)
WHERE b.tag = '[dmgeodetic, tdFalse, bN[0.823, 2.7], C4.2, s0.66]';
```

Weighted mean rupture rate over the branch set (the basis for a later mean-rate view):

```sql
SELECT rr.rupture_id, SUM(b.weight * rr.rate) AS rate
FROM rupture_rate rr
JOIN branch_source bs USING (source_file_id)
JOIN branch b USING (branch_id)
GROUP BY rr.rupture_id;
```

Branches with a given parameter value:

```sql
SELECT b.branch_id, b.tag, b.weight
FROM branch b JOIN branch_parameter p USING (branch_id)
WHERE p.name = 'dm' AND p.value = 'geologic';
```

## 9. References

- **G24:** Gerstenberger, M. C., et al. (2024). The seismicity rate model for the 2022 Aotearoa New Zealand National Seismic Hazard Model. *BSSA* 114(1), 182-216. `~/work_papers/psha/NZ/nshm_2022/Gerstenberger_SeismicityRateModelNzNshm_BSSA_2024.pdf`
- **SR47:** GNS Science Report SR2022-47, NSHM 2022 Seismicity Rate Model. `~/work_papers/psha/NZ/nshm_2022_reports/SR2022-47 NSHM Seismicity Rate Model_FINAL.pdf`
- **SR57:** GNS Science Report SR2022-57, NSHM 2022 Summary Report. `~/work_papers/psha/NZ/nshm_2022_reports/SR2022-57 NSHM Summary Report_FINAL.pdf`
- Iturrieta, P., et al. (2024). Non-Poissonian distributed seismicity in the NZ NSHM. *BSSA*. `~/work_papers/psha/NZ/nshm_2022/Iturrieta_NonPoissonianDistributedSeismicityNzNshm_BSSA_2024.pdf`
- Van Dissen, R., et al. (2024). Upper plate and subduction interface deformation models in the NZ NSHM. *BSSA* 114. `~/work_papers/psha/NZ/nshm_2022/VanDissen_UpperPlateAndSubductionInterfaceDeformationModelsNzNshm_BSSA_2024.pdf`
- OpenSHA modular fault system solution format: https://opensha.org/Modular-Fault-System-Solution
