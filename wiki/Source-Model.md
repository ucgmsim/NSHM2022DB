# The NSHM 2022 source model and its data

This document gives background on the source model of the New Zealand National Seismic Hazard Model 2022 (NSHM, version 1.0.4). It explains where the data comes from and how the files map to the database tables.

The terms are in [Terminology](Terminology.md). The structure of the model is in [Structure](Structure.md). The tables are in [Schema](Schema.md) and in [`nshmdb/schema/schema.sql`](https://github.com/ucgmsim/NSHM2022DB/blob/main/nshmdb/schema/schema.sql). The build code is in [`nshmdb/builder/`](https://github.com/ucgmsim/NSHM2022DB/tree/main/nshmdb/builder), with one module for each stage: `weka` (download), `logic_tree`, `fault_sources`, `point_sources` and `database` (the schema, the metadata and the checks).

The database stores the full source model: every branch, every fault source rupture with a non-zero rate in at least one branch and every point source, with the rates of each branch. It stores only the hazard sources, not the other inversion outputs. It does not store the ground motion characterisation model (GMCM).

Statements marked *(inferred)* are our reading of the data or the reports. The sources do not state them directly. References are in [section 7](#7-references). G24 is Gerstenberger et al. (2024). SR47 and SR57 are the GNS Science reports.

## 1. The source model

### 1.1 Two source types

The source model has two source types (G24 p. 186). The reports use the names "inversion fault model" (IFM) and "distributed seismicity model" (DSM).

- **Fault sources** put earthquakes on known faults. They come from the UCERF3 "grand inversion" in OpenSHA. A rupture set lists all plausible ruptures. A rupture is a set of fault sections that break together. The inversion finds an annual rate for each rupture. It fits slip rates, a regional magnitude-frequency distribution (MFD) target, paleoseismic recurrence and smoothness constraints. Most ruptures get a rate of zero.
- **Point sources** put earthquakes everywhere, on a 0.1° grid. They do not place earthquakes on the large faults.

### 1.2 Four components

The source model has four components. Each component has its own logic tree.

| Component | Tectonic setting | Fault sources | Point sources | Tectonic region type |
|---|---|---|---|---|
| `crustal` | Upper plate, < 40 km | Yes | Yes | Active Shallow Crust |
| `hikurangi` | Hikurangi-Kermadec subduction interface | Yes | Yes | Subduction Interface |
| `puysegur` | Puysegur subduction interface | Yes | Yes | Subduction Interface |
| `slab` | Intraslab | No | Yes | Subduction Intraslab |

The inversions of the crustal, hikurangi and puysegur components are independent. The source model has no joint crustal-interface ruptures (G24 p. 198).

### 1.3 How the two source types combine

The two source types are not alternative branches. In each branch, both are used and their rates add (G24 p. 205-206).

- Below the fault source minimum magnitude, only the point sources have rates. The minimum is Mw 6.9 for `crustal`, 7.5 for `hikurangi` and 7.0 for `puysegur` (G24 p. 199).
- Above the minimum, both source types have rates. For `crustal`, the point source rates are tapered to avoid double counting. Inside 3D fault polygons (12 km buffer), the point source weight goes from 100 % at the polygon edge to 0 at the fault. Outside the polygons, the weight goes from 100 % at the minimum magnitude to 20 % at Mw 8.0 (SR47 p. 140).
- No polygons are used for the subduction interfaces (G24 p. 197).

The point source MFDs in the database already contain these adjustments. To get the total rate of a branch, add the rupture rates and the point source MFDs of that branch.

### 1.4 Point sources, per component

- **crustal:** a multiplicative hybrid model of spatial covariates, combined 80/20 with EEPAS. The spatial distribution uses Gruenthal declustering. A floor is applied in the low-strain-rate zone (G24 p. 193-196; SR47 p. 27-49). Mw 5.0 to 8.0. Four regional depth distributions with three layers in the top 40 km. Mechanisms come from neotectonic domains.
- **Negative binomial occurrence:** in the lowest-rate zones, crustal point sources use a negative binomial occurrence model, not Poisson. The mean rate is `mean_rate`. The dispersion `dispersion` is > 0. A dispersion of 0 gives Poisson (Iturrieta et al. 2024, eq. 5). In the files, 11,262 of the 19,029 crustal point sources have it. All other point sources are Poisson.
- **hikurangi:** Mw 5.0 to < 7.5, on the fault source interface geometry. The rates follow the "locked to trench" slip deficit. Rake is 90° (G24 p. 195).
- **puysegur:** Mw < 7.0. The reports say that puysegur has no separate point source model and that the hybrid carries it (G24 p. 195). The Weka logic tree still has a puysegur point source file for each branch.
- **slab:** uniform rates per area zone on one mid-slab surface. The slab goes to about 250 km depth (hikurangi) and 150 km (puysegur). Mmax is 8.15. The MFD is a truncated Gutenberg-Richter (GR) MFD (G24 p. 197; SR47 p. 51-55).

## 2. The logic tree

### 2.1 Branch parameters

Each Weka branch has a `tag`. The tag holds the values of the branch parameters. The database stores the tag in `branch.nshm_tag` and the parsed values in the branch columns.

| Branch parameter | Tag token | Meaning | Values in v1.0.4 |
|---|---|---|---|
| `deformation_model` | `dm` | The fault slip rates. `crustal`: `geologic` (NZ CFM v1.0) or `geodetic` (slip deficit from geodetic strain). `hikurangi`: `TL`, locked to trench *(inferred)*. `puysegur`: `0.7`, the coupling coefficient *(inferred)*. | `crustal` `geologic`, `geodetic`; `hikurangi` `TL`; `puysegur` `0.7` |
| `time_dependent` | `td` | Time dependence of the fault rupture rates (BPT conditional probability). | `crustal` true, false |
| `b_value` | `b` in `bN` | The GR b-value of the component. | `crustal` 0.823, 0.959, 1.089; `hikurangi` 0.95, 1.097, 1.241; `puysegur` 0.902 |
| `m5_rate` | `N` in `bN` | The annual rate of Mw ≥ 5 in the component region. | `crustal` 2.7, 3.4, 4.6; `hikurangi` 16.5, 21.5, 27.9; `puysegur` 4.6 |
| `scaling_constant` | `C` | The constant C in Mw = log10(A) + C, with A in km². | `crustal` 4.2; `hikurangi` and `puysegur` 4.0 |
| `rate_scaling` | `s` | A factor on the total rate of the component. It models the overdispersion of the observed rates (G24 p. 192). | `crustal` 0.66, 1.0, 1.41; `hikurangi` 0.42, 1.0, 1.58; `puysegur` 0.28, 1.0, 1.72 |
| `slab_rate_model` | `r` | How the slab rates are spread in space. | `slab` `uniform` |
| `slab_depth_surfaces` | `d` | The number of slab depth surfaces. | `slab` 1 |

`b_value` and `m5_rate` come as a pair. The pairs are (0.823, 2.7), (0.959, 3.4) and (1.089, 4.6) for `crustal`, and (0.95, 16.5), (1.097, 21.5) and (1.241, 27.9) for `hikurangi`. The pair is the target of the fault source MFD.

### 2.2 Branches and weights

The number of branches and the varying parameters of each component are in section 3.1 of [Structure](Structure.md). The weights of the branches of a component sum to 1. The build checks this.

The weights are the final weights from the Weka API. They include an inversion goodness-of-fit factor. Thus they differ from the marginal weights in the figures of SR57 (SR47 p. 62).

### 2.3 Coupling of hikurangi and puysegur

In the full source model, the `rate_scaling` branches of `hikurangi` and `puysegur` go together by rank: low with low, mid with mid, high with high (DiCaprio et al. 2024, p. 126; SR57 section 3). The values differ between the components:

| Rank | `hikurangi` `rate_scaling` | `puysegur` `rate_scaling` |
|---|---|---|
| low | 0.42 | 0.28 |
| mid | 1.0 | 1.0 |
| high | 1.58 | 1.72 |

The composite model has 36 × 9 = 324 logic tree paths. The Weka API, and so the database, keeps `hikurangi` and `puysegur` as separate components with separate branches. The build stores the coupling in `coupled_branch`. Each hikurangi branch links to the puysegur branch of the same rank.

The weight of a path uses the hikurangi weight only. The puysegur weight is not used. Section 3.2 of [Structure](Structure.md) gives the sources of this rule.

### 2.4 Rate sets

The files of the NSHM map to rate sets:

- **Fault rate set** (`crustal`, `hikurangi`, `puysegur`): an OpenSHA fault system solution zip, called the inversion solution. Each branch has its own. No two branches share one.
- **Point source rate set** (all four components): an OpenQuake NRML 0.4 source model with point sources. A point source rate set depends on `b_value`, `m5_rate` and `rate_scaling` only. Thus the four crustal branches that differ in `deformation_model` and `time_dependent` share one. There are 9 crustal, 9 hikurangi, 3 puysegur and 1 slab point source rate sets.

The NRML file names carry a rate: in `..._b0.96_N3.17`, `N4.80` and `N6.77`, the N values are 4.8 × 0.66, 1.0 and 1.41. This N is the point source rate of Mw ≥ 5 times `rate_scaling`. For `crustal` the base values are 3.9, 4.8 and 6.4 (SR47 p. 23). They differ from the `m5_rate` in the tag, because the point source rate also counts earthquakes that the fault source rate excludes.

## 3. Where the data comes from

### 3.1 Weka API

The build uses the GNS Weka GraphQL API (`https://nshm-api.gns.cri.nz/weka-app-api/graphql`, needs an API key). This query returns the logic tree:

```graphql
get_model(version: "NSHM_v1.0.4") {
  source_logic_tree { branch_sets {
    short_name
    branches { tag weight sources {
      __typename
      ... on BranchInversionSource { inversion_id rupture_set_id }
      ... on BranchDistributedSource { nrml_id }
    } }
  } }
}
```

All IDs are base64-encoded Toshi IDs, e.g. `RmlsZToxMzA3MTk=` is `File:130719`. The build gets the file URL of a file with `node(id) { ... on FileInterface { file_url } }`. It downloads:

- for a fault rate set, the `inversion_id` file (the OpenSHA solution zip),
- for a point source rate set, the `nrml_id` file (a zip with one NRML XML file).

Each component with fault sources has exactly one `rupture_set_id`. So all branches of the component share the rupture set. The build checks this.

### 3.2 OpenSHA solution zip

The build reads these files from each zip:

| File | Content |
|---|---|
| `ruptures/fault_sections.geojson` | One feature per fault section: the trace (LineString) and properties |
| `ruptures/properties.csv` | Per rupture: `Magnitude`, `Average Rake (degrees)`, `Area (m^2)`, `Length (m)` |
| `ruptures/indices.csv` | Per rupture: the number of sections, then the section indices, in order |
| `solution/rates.csv` | Per rupture: `Annual Rate` |

For a time-dependent branch, `rates.csv` holds the time-dependent rates. These are the BPT conditional probability of each rupture in the next 100 years, based on the time since the most recent event, expressed as an annual rate. The hazard uses these rates.

The zips carry a `WARNING.md`: solvis modified them and may have filtered `rates.csv`, `properties.csv` and `indices.csv`.

### 3.3 Point source NRML file

Each point source is an OpenQuake `pointSource` with:

- `id`, `name`, `tectonicRegion`, and for negative binomial sources `tom="NegativeBinomialTOM" alpha= mu=`
- `pointGeometry`: `gml:pos` (lon lat), `upperSeismoDepth`, `lowerSeismoDepth`
- `magScaleRel` and `ruptAspectRatio`
- an MFD: `incrementalMFD minMag binWidth` with `occurRates` (crustal, hikurangi, puysegur), or `truncGutenbergRichterMFD aValue bValue minMag maxMag` (slab)
- `nodalPlaneDist`: one or more `nodalPlane strike dip rake probability`
- `hypoDepthDist`: one or more `hypoDepth depth probability`

Each location has one point source per magnitude range, with consecutive ids (e.g. `cru000001` to `cru000003`). The lowest range uses `PointMSR` with aspect ratio 1.0. The upper ranges use `CScalingMSR` with aspect ratio 1.3.

| Component | Locations | Point sources | Magnitude ranges |
|---|---|---|---|
| `crustal` | 6,343 | 19,029 | 5.0-6.5, 6.6-7.5, 7.6-8.0 |
| `hikurangi` | 2,122 | 4,244 | 5.0-6.0, 6.1-7.1 or 7.5 |
| `puysegur` | 193 | 386 | 5.0-6.0, 6.1-7.0 |
| `slab` | 4,697 | 9,394 | 5.0-6.5, 6.6-8.15 |

The crustal file names carry the tokens `MULTOT1346` (multiplicative hybrid), `EEPAScomb` (80/20 combination with EEPAS), `Gru` (Gruenthal declustering), `npFloor` (low-strain-rate floor), `plyadj` and `ratestapered` (fault polygon adjustment) *(inferred)*.

## 4. Database schema

[Schema](Schema.md) defines the tables, the columns, the units and example queries. [Structure](Structure.md) explains how the parts link.

## 5. Mapping from the files to the database

The build checks that the geometry is the same in all branches of a component. It stops with an error if it is not.

### 5.1 Logic tree (Weka API)

| Source | Table.column |
|---|---|
| `short_name` | `component.name`: `CRU` is `crustal`, `HIK` is `hikurangi`, `PUY` is `puysegur`, `SLAB` is `slab` |
| the tectonic region type of the component (fixed in the build) | `component.tectonic_region_type` |
| the single `rupture_set_id` of the component | `component.rupture_set_toshi_id` (NULL for `slab`) |
| `tag`, `weight` | `branch.nshm_tag`, `weight` |
| `dm` in the tag | `deformation_model.name` |
| `NZSHM22_DeformationModel` in `ruptures/logic_tree_branch.json` | `deformation_model.nshm_id` (one row per distinct value in a component), `branch.deformation_model_id` |
| `td`, `C`, `s`, `r`, `d` in the tag | `branch.time_dependent` (1 or 0), `scaling_constant`, `rate_scaling`, `slab_rate_model`, `slab_depth_surfaces` |
| `bN[b, N]` in the tag | `branch.b_value`, `m5_rate` |
| `inversion_id` | `fault_rate_set.toshi_id`, `branch.fault_rate_set_id` |
| `nrml_id` | `point_source_rate_set.toshi_id` (one row per distinct file), `branch.point_source_rate_set_id` |
| rank of `rate_scaling` in `hikurangi` and `puysegur` | `coupled_branch.primary_branch_id`, `secondary_branch_id` |

A token that is not in the table above stops the build.

### 5.2 `fault_sections.geojson`

| Property | Table.column |
|---|---|
| `ParentID`, `ParentName` | `fault.nshm_id`, `name` |
| `FaultID` | `fault_section.nshm_id` |
| `FaultName` | `fault_section.name` |
| geometry `coordinates` | `fault_section.trace` |
| `DipDeg`, `DipDir`, `Rake` | `fault_section.dip`, `dip_direction`, `rake` |
| `UpDepth`, `LowDepth` | `fault_section.upper_depth`, `lower_depth` |
| `AseismicSlipFactor`, `CouplingCoeff` | `fault_section.aseismic_slip_factor`, `coupling_coefficient` |
| `SlipRate`, `SlipRateStdDev` | `slip_rate.slip_rate`, `slip_rate_std` |

- The file lists the sections in `FaultID` order. The build checks this.
- `trace` is the JSON of the file coordinates, without conversion. The points are [lon, lat] for `crustal` and [lon, lat, depth] for `hikurangi` and `puysegur`.
- `dip_direction` is NULL for `hikurangi`, because the file has none.
- `rake` is 90 for `hikurangi`, in place of the file value 0. The interface is a thrust.
- The slip rates are stored in mm/yr, as in the file. A row of `slip_rate` links a fault section to a deformation model. All fault rate sets with the same deformation model must have the same slip rates. The build checks this.
- The geometry in the other properties must be the same in all fault rate sets of the component. The build checks this.

### 5.3 Rupture files

| Source | Table.column |
|---|---|
| `properties.csv`: `Rupture Index`, `Magnitude`, `Average Rake (degrees)` | `rupture.nshm_id`, `magnitude`, `rake` |
| `properties.csv`: `Area (m^2)`, `Length (m)` | `rupture.area` (km², divided by 10^6), `length` (km, divided by 10^3) |
| `indices.csv`: the section indices in order | `rupture_section.fault_section_id`, `position` (from 0) |
| `rates.csv`: `Annual Rate` > 0 | `rupture_rate.rate`, one row per fault rate set and rupture |

- `rupture.rake` is 90 for `hikurangi`, in place of the file value 0.
- The rows of `properties.csv` and `rates.csv` must be in `Rupture Index` order. The build checks this.
- The build stores a rupture only if its rate is above zero in at least one fault rate set of the component.
- A rate of zero gives no `rupture_rate` row.
- `properties.csv` and `indices.csv` must be the same in all fault rate sets of the component. The build takes them from the first.

### 5.4 Point source NRML

The build takes the point source geometry, the nodal planes and the hypocentre depths from the first file of a component. It checks that all other files of the component have the same geometry.

| Source | Table.column |
|---|---|
| `pointSource id` | `point_source.nshm_id` |
| `gml:pos` | `point_source.lon`, `lat` |
| `upperSeismoDepth`, `lowerSeismoDepth` | `point_source.upper_seismogenic_depth`, `lower_seismogenic_depth` |
| `magScaleRel`, `ruptAspectRatio` | `point_source.magnitude_scaling_relation`, `rupture_aspect_ratio` |
| `nodalPlane strike dip rake probability` | `nodal_plane.strike`, `dip`, `rake`, `weight` |
| `hypoDepth depth probability` | `hypocentre_depth.depth`, `weight` |
| `incrementalMFD`: bin i has centre `minMag + i × binWidth`, rate > 0 | `mfd_bin.magnitude`, `rate` |
| `truncGutenbergRichterMFD`: see below | `mfd_bin.magnitude`, `rate` |
| `tom="NegativeBinomialTOM"`, `alpha`, `mu` | `negative_binomial_occurrence.dispersion`, `mean_rate` |

- The MFD rates go to the point source rate set of the file. A bin with a zero rate gives no row.
- A point source without `tom` is Poisson. It has no row in `negative_binomial_occurrence`. Any other `tom` stops the build.
- The build rounds bin centres to 6 decimals, to remove float noise from `minMag + i × binWidth`.

**Truncated GR binning.** The NRML file has no bin width. OpenQuake takes it from `width_of_mfd_bin` in the job configuration. NSHM v1.0.4 uses 0.1 (`nzshm-model` 0.16.0, `resources/HAZARD_CONFIG_JSON/oq_config_nshm_v1.0.4.json`). The database stores this value in `metadata.mfd_bin_width`. The function `truncated_gr_bins` follows OpenQuake (`openquake/hazardlib/mfd/truncated_gr.py`):

1. Round `minMag` and `maxMag` to the bin width with Python `round` (half to even).
2. Put the bin centres between the two rounded limits, at `low + (i + 0.5) × width`.
3. Each bin rate is the GR rate between its edges: `10^(a - b·m_low) - 10^(a - b·m_high)`.

`8.15 / 0.1` is exactly 81.5 in floating point and rounds to 82. So the upper slab range 6.6-8.15 has 16 bins with centres 6.65 to 8.15. The lower range 5.0-6.5 has 15 bins with centres 5.05 to 6.45.

## 6. Caveats

1. **Hikurangi point source depths.** For every hikurangi and puysegur point source, the hypocentre depth is `upperSeismoDepth` + 5 km and `lowerSeismoDepth` is `upperSeismoDepth` + 90 km. 1,396 of the 2,122 hikurangi locations have hypocentre depth 0 km (`upperSeismoDepth` -5 km), some below the central North Island. There, the interface is 20 to 50 km deep. The reports say only that the point sources lie on the fault source interface geometry (G24 p. 195). This is not resolved. The database stores the values as in the file.
2. **Antimeridian.** 298 slab point sources (Kermadec) have negative longitude. The database stores the longitudes as in the file. Take care in spatial queries and plots.
3. **Point source ruptures.** OpenQuake centres the finite rupture of a point source on the hypocentre and clips it to the seismogenic depth range. `magnitude_scaling_relation` and `rupture_aspect_ratio` give the size. `PointMSR` gives a near-zero area.
4. **Weka weights versus report figures.** Use the weights in the database. The figures in SR57 show marginal weights.
5. **Declustering label.** The final logic tree says "Helm+GK" (G24 Fig. 1; SR57 Table 3.1). SR47 (p. 36) and the file names say Gruenthal. This does not affect the database.

## 7. References

- **G24:** Gerstenberger, M. C., et al. (2024). The seismicity rate model for the 2022 Aotearoa New Zealand National Seismic Hazard Model. *BSSA* 114(1), 182-216. `~/work_papers/psha/NZ/nshm_2022/Gerstenberger_SeismicityRateModelNzNshm_BSSA_2024.pdf`
- **SR47:** GNS Science Report SR2022-47, NSHM 2022 Seismicity Rate Model. `~/work_papers/psha/NZ/nshm_2022_reports/SR2022-47 NSHM Seismicity Rate Model_FINAL.pdf`
- **SR57:** GNS Science Report SR2022-57, NSHM 2022 Summary Report. `~/work_papers/psha/NZ/nshm_2022_reports/SR2022-57 NSHM Summary Report_FINAL.pdf`
- DiCaprio, C. J., et al. (2024). Calculation of national seismic hazard models with large logic trees: application to the NZ NSHM 2022. *BSSA*. `~/work_papers/psha/NZ/nshm_2022/DiCaprio_CalculationOfNSHMwithLargeLogicTreesNZNSHM_2023.pdf`
- Iturrieta, P., et al. (2024). Non-Poissonian distributed seismicity in the NZ NSHM. *BSSA*. `~/work_papers/psha/NZ/nshm_2022/Iturrieta_NonPoissonianDistributedSeismicityNzNshm_BSSA_2024.pdf`
- Van Dissen, R., et al. (2024). Upper plate and subduction interface deformation models in the NZ NSHM. *BSSA* 114. `~/work_papers/psha/NZ/nshm_2022/VanDissen_UpperPlateAndSubductionInterfaceDeformationModelsNzNshm_BSSA_2024.pdf`
- OpenSHA modular fault system solution format: https://opensha.org/Modular-Fault-System-Solution
