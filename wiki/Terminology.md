# Terminology

This page defines the terms that the database, the code and the docs use. Each concept has one term. The code name is the name in tables, columns and Python. The last column gives the NSHM or OpenQuake name, so that you can map the NSHM reports and files to this database.

DS means distributed seismicity. It is an NSHM term for the earthquakes that do not come from mapped faults. NSHM models each DS source as a point source. The DS tables and columns have the prefix `ds_`, like the `fault_` tables.

## Naming rules

- Use the domain term (PSHA, OpenQuake) where one exists and is clear. Do not use NSHM project jargon or file-format names as concept names.
- Use full words in code names. The one exception is the prefix `ds_` (distributed seismicity). Do not use other abbreviations such as `dm`, `tom` or `srm`.
- Use one term for one concept in prose, code and tables. The code name is the prose term in `snake_case`.
- Keep NSHM names only as provenance (for example `nshm_tag`), never as the main name of a concept.

## 1. Model and logic tree

| Term | Code name | Definition | NSHM / OpenQuake name |
|---|---|---|---|
| Source model | `source_model` | The model of where earthquakes occur, how large they are and how often they occur. Here: the NSHM 2022 source model, all branches. | Seismicity rate model (SRM) |
| Component | `component` | One independent part of the source model, by tectonic setting. There are four: `crustal`, `hikurangi`, `puysegur` and `slab`. Each component has its own logic tree. | Branch set, fault system (`CRU`, `HIK`, `PUY`, `SLAB`) |
| Tectonic region type | `tectonic_region_type` | The OpenQuake class that selects the ground motion models for a component. | `tectonicRegion` |
| Branch | `branch` | One alternative model of a component, with a weight. The weights of the branches of a component sum to 1. | Branch, source logic tree branch |
| Weight | `weight` | The probability that a branch is the correct model. | Weight |
| Branch parameter | `branch_parameter` | One named input value that makes a branch different from the other branches of its component. See section 2. | Tag token |
| Logic tree path | `path` | One branch from each component. A path is one complete source model for one hazard calculation. Not stored. Its weight is the product of the branch weights, except where components are coupled. | Composite branch |
| Coupled components | | Components whose branches must be combined by a rule, not freely. `hikurangi` and `puysegur` are coupled on `rate_scaling` (low with low, mid with mid, high with high). | |

## 2. Branch parameters

| Term | Code name | Definition | NSHM tag |
|---|---|---|---|
| Deformation model | `deformation_model` | The name of the fault slip rate model that the fault inversion fits, for example `geodetic`. The database stores the name only. | `dm` |
| Time dependent | `time_dependent` | True if the fault rupture rates are conditional on the time since the last earthquake on each fault. False if they are long-term rates. | `td` |
| b-value | `b_value` | The Gutenberg-Richter b-value of the component. | `b` in `bN` |
| Mw 5 rate | `m5_rate` | The annual rate of Mw ≥ 5 earthquakes in the component region. | `N` in `bN` |
| Scaling constant | `scaling_constant` | The constant C in the magnitude-area relation Mw = log10(A) + C, with A in km². | `C` |
| Rate scaling | `rate_scaling` | A factor on the total rate of the component. It models the uncertainty of `m5_rate`. | `s` |
| Slab rate model | `slab_rate_model` | How the slab rates are spread in space. | `r` |
| Slab depth surfaces | `slab_depth_surfaces` | The number of depth surfaces that the slab DS sources are on. | `d` |

## 3. Source types

A branch has earthquakes of two source types. Their rates add.

| Term | Code name | Definition | NSHM / OpenQuake name |
|---|---|---|---|
| Source type | `source_type` | `fault` or `ds`. | |
| Fault source | `fault` | Earthquakes on mapped faults, as ruptures of fault sections. `slab` has no fault sources. | Inversion fault model (IFM) |
| DS source | `ds_source` | A source of distributed seismicity (DS). DS earthquakes occur everywhere, not only on mapped faults. NSHM models each DS source as a point source: earthquakes at one location, with a depth range and a distribution of rupture orientations. OpenQuake builds finite ruptures from it. The DS sources of a branch together are its distributed seismicity. | Distributed seismicity model (DSM), DS source, `pointSource` |

## 4. Fault sources

| Term | Code name | Definition | NSHM / OpenQuake name |
|---|---|---|---|
| Fault | `fault` | A named fault, made of one or more fault sections. A subduction interface is one fault. | Parent fault, `ParentID` |
| Fault section | `fault_section` | The smallest part of a fault. It is defined by a surface trace, a dip, a dip direction, an upper and a lower depth and a rake. | Fault section, subsection, `FaultID` |
| Trace | `trace` | The line of the top edge of a fault section, as a list of (lon, lat) points. | `geometry` in `fault_sections.geojson` |
| Dip direction | `dip_direction` | The azimuth to which the fault section dips, in degrees. | `DipDir` |
| Upper depth, lower depth | `upper_depth`, `lower_depth` | The depths of the top and the bottom edge of a fault section, in km. | `UpDepth`, `LowDepth` |
| Fault rupture | `fault_rupture` | One earthquake scenario on faults (DS sources have no stored ruptures): an ordered list of fault sections that break together, with a magnitude, a rake, an area and a length. A rupture is stored only if its rate is above zero in at least one branch. | Rupture |
| Fault rupture rate | `fault_rupture_rate` | The annual rate of a rupture in one branch. | `Annual Rate` in `rates.csv` |
| Rupture set | | All ruptures that the fault inversion of a component considers. Provenance only: the database stores only the ruptures with a rate. | Rupture set |

## 5. DS sources

| Term | Code name | Definition | NSHM / OpenQuake name |
|---|---|---|---|
| Location | `lon`, `lat` | The position of a DS source. | `gml:pos` |
| Seismogenic depth range | `upper_seismogenic_depth`, `lower_seismogenic_depth` | The depths between which the ruptures of a DS source can be, in km. | `upperSeismoDepth`, `lowerSeismoDepth` |
| Nodal plane | `ds_nodal_plane` | One possible rupture orientation (strike, dip, rake) of a DS source, with a weight. | `nodalPlane` |
| Hypocentre depth | `ds_hypocentre_depth` | One possible hypocentre depth of a DS source, with a weight. | `hypoDepth` |
| DS rupture | `ds_rupture_id` | One combination of an MFD bin magnitude, a nodal plane and a hypocentre depth of a DS source. Its rate is the MFD rate times the two weights. It has no table: the read API computes it. | Rupture (OpenQuake) |
| Occurrence model | `dispersion` | The probability model of the number of earthquakes in a time span. A DS source is Poisson (`dispersion` is `NULL`) or negative binomial. | Temporal occurrence model (TOM) |
| Dispersion | `ds_source.dispersion` | The parameter of the negative binomial occurrence model of a DS source. It is > 0. The mean rate of the model is the sum of the MFD rates of the DS source. It is not stored. | `alpha`, `mu` |

## 6. Rates and magnitudes

| Term | Code name | Definition | NSHM / OpenQuake name |
|---|---|---|---|
| Rate | `rate` | The annual rate of occurrence of earthquakes, in 1/yr. | Annual rate |
| Magnitude | `magnitude` | Moment magnitude Mw. | Mw, `Magnitude` |
| Magnitude-frequency distribution (MFD) | `mfd` | The rate of a DS source as a function of magnitude. Always stored as magnitude bins. | `incrementalMFD`, `truncGutenbergRichterMFD` |
| Magnitude bin | `ds_mfd_bin` | One bin of an MFD: the bin centre magnitude and the rate of all earthquakes in the bin. | Bin |
| Bin width | `mfd_bin_width` | The magnitude width of the bins. Gutenberg-Richter MFDs are converted to bins of this width. | `binWidth`, `width_of_mfd_bin` |
| DS rate set | `ds_rate_set_id` | The MFDs of the DS sources of a component, from one NRML file. It has no table: `ds_rate_set_id` in `branch` and `ds_mfd_bin` identifies it. Several branches can use the same DS rate set, so the MFDs are stored once per set, not once per branch. The rupture rates belong to the branch and are not part of a rate set. | Inversion solution, DS NRML file, source file |

## 7. Identifiers

| Term | Code name | Definition |
|---|---|---|
| Database ID | `<table>_id` | The integer key of a row. The build derives it from the NSHM numbers, so it is stable for a given `nshm_version` and `schema_version`. Use it to refer to an object. See [Schema](Schema.md), section 1.1. |
| NSHM ID | `nshm_parent_id`, `nshm_fault_id`, `nshm_rupture_index`, `nshm_source_id` | The ID of an object in the GNS files: `ParentID`, `FaultID`, `Rupture Index` or the DS source `id`. It is unique in a component. It is for reference only: use it to compare with GNS or OpenQuake output. |
| Schema version | `schema_version` | The integer in the metadata that names the version of the tables, the columns and the id scheme. |
| Toshi ID | - | The ID of a file in the NSHM data store (Toshi), from the Weka API. The build uses it to download files. The database does not store it. |

## 8. Terms not used

| Term | Use instead | Reason |
|---|---|---|
| SRM, IFM, DSM | Source model, fault source, DS source | Project abbreviations that are not clear outside NSHM. |
| Branch set, fault system | Component | A branch set is a logic tree structure, not a part of the model. "Fault system" is wrong for `slab`. |
| Source file, inversion solution, DS file | DS rate set, rupture rate | File names and file roles are provenance, not concepts. |
| Parent fault, subsection | Fault, fault section | One term per level. |
| TOM, alpha, mu | Occurrence model, dispersion, mean rate | Full words. |
| Realisation | Logic tree path | In this group, "realisation" is a simulation realisation. |
| Event | Rupture or earthquake | "Event" is not clear between a scenario and an occurrence. |
