# Structure of the source model

This page shows how the parts of the NSHM 2022 source model link together. It uses the terms in [Terminology](Terminology.md). It describes the model, not the tables. The schema follows from this structure.

## 1. Overview

The source model has four independent components. Each component has a logic tree of branches. Each branch selects the rates of its earthquakes. The geometry (where the earthquakes can occur) is the same in all branches of a component. Only the rates change between branches.

```mermaid
flowchart TD
    SM[Source model]
    SM --> CRU[Component: crustal]
    SM --> HIK[Component: hikurangi]
    SM --> PUY[Component: puysegur]
    SM --> SLAB[Component: slab]

    CRU --> GEO["Geometry<br/>(same in all branches)"]
    CRU --> BR["Branches<br/>(one weight each)"]
    BR --> RATES["Rates<br/>(change between branches)"]
    RATES -. "apply to" .-> GEO
```

The geometry of a component has two parts, one for each source type:

- **Fault source geometry:** the faults, their fault sections and the ruptures. `slab` has none.
- **Point source geometry:** the point sources, with their location, seismogenic depth range, nodal planes and hypocentre depths.

## 2. Components

| Component | Fault sources | Point sources | Tectonic region type |
|---|---|---|---|
| `crustal` | Yes | Yes | Active Shallow Crust |
| `hikurangi` | Yes | Yes | Subduction Interface |
| `puysegur` | Yes | Yes | Subduction Interface |
| `slab` | No | Yes | Subduction Intraslab |

A rupture never spans two components. A fault section belongs to one component only.

## 3. Logic tree

### 3.1 Branches of a component

The branches of a component are all combinations of its branch parameter values. A branch parameter with one value is the same in all branches. It is still a branch parameter, because it is an input of the model.

| Component | Varying branch parameters | Fixed branch parameters | Branches |
|---|---|---|---|
| `crustal` | `deformation_model` (2) × `time_dependent` (2) × (`b_value`, `m5_rate`) (3) × `rate_scaling` (3) | `scaling_constant` | 36 |
| `hikurangi` | (`b_value`, `m5_rate`) (3) × `rate_scaling` (3) | `deformation_model` (in the tag), `scaling_constant` | 9 |
| `puysegur` | `rate_scaling` (3) | `deformation_model`, `b_value`, `m5_rate`, `scaling_constant` | 3 |
| `slab` | none | `slab_rate_model`, `slab_depth_surfaces` | 1 |

`b_value` and `m5_rate` always come as a pair. They are one level of the tree, not two.

The crustal logic tree:

```mermaid
flowchart LR
    C[crustal] --> DM1[deformation_model<br/>geologic]
    C --> DM2[deformation_model<br/>geodetic]
    DM1 --> TD1[time_dependent<br/>false]
    DM1 --> TD2[time_dependent<br/>true]
    TD1 --> BN1["b_value, m5_rate<br/>0.823, 2.7"]
    TD1 --> BN2["0.959, 3.4"]
    TD1 --> BN3["1.089, 4.6"]
    BN1 --> S1[rate_scaling<br/>0.66]
    BN1 --> S2[1.0]
    BN1 --> S3[1.41]
    DM2 -.-> MORE1[...]
    TD2 -.-> MORE2[...]
    BN2 -.-> MORE3[...]
    BN3 -.-> MORE4[...]
```

Each leaf is one branch. The NSHM gives one weight for each branch, not for each level.

### 3.2 Logic tree paths and coupled components

A logic tree path takes one branch from each component. It is one complete source model for one hazard calculation.

`hikurangi` and `puysegur` are coupled. A path that uses the hikurangi branch with the low, mid or high `rate_scaling` must use the puysegur branch with the low, mid or high `rate_scaling`. The values are different in the two components, so the coupling is by rank, not by value.

| Rank | `hikurangi` `rate_scaling` | `puysegur` `rate_scaling` |
|---|---|---|
| low | 0.42 | 0.28 |
| mid | 1.0 | 1.0 |
| high | 1.58 | 1.72 |

```mermaid
flowchart LR
    subgraph P[One logic tree path]
        direction LR
        CB[crustal branch<br/>1 of 36]
        HB[hikurangi branch<br/>1 of 9]
        PB[puysegur branch<br/>1 of 3]
        SB[slab branch<br/>1 of 1]
    end
    HB == "same rate_scaling rank" ==> PB
```

- **Number of paths:** 36 × 9 × 1 × 1 = 324. The puysegur branch follows from the hikurangi branch.
- **Path weight:** the product of the crustal, hikurangi and slab branch weights. The puysegur weight is not used.

The coupling by rank and the 324 paths are from DiCaprio et al. (2024, p. 126) and GNS Science Report 2022/57 (section 3). The reports do not give the path weight. The path weight rule is from the GNS hazard code:

- `toshi-hazard-post`, `branch_combinator.py` (since commit `f5cefc8`, August 2022) drops the weight of the `dropped_group`, which is `PUY` in the NSHM source logic tree configurations.
- `nzshm-model` (`logic_tree/correlation.py`) gives a coupled pair the weight of the primary branch. The NSHM v1.0.4 logic tree makes hikurangi the primary component. `toshi-hazard-post` 0.4.0 and later uses this.

The rule is necessary: with coupling, the 9 hikurangi-puysegur pairs must have weights that sum to 1. The product of the two weights sums to about 0.38. The hikurangi weight alone sums to 1 and keeps the hikurangi weights unchanged.

The database does not store paths. The view `logic_tree_path` builds them from the branches and the coupling rule.

## 4. Fault sources

### 4.1 Geometry

```mermaid
flowchart LR
    F[Fault] -- "1 to many" --> FS[Fault section]
    R[Rupture] -- "ordered list of<br/>1 to many" --> FS
```

- A **fault** is made of one or more fault sections. A fault section belongs to one fault.
- A **rupture** is an ordered list of fault sections. A fault section can be in many ruptures. A rupture can span fault sections of more than one fault.
- A rupture has its own magnitude, rake, area and length. These come from the inversion and do not depend on the branch. The magnitude depends on `scaling_constant`, which is fixed in each component.

The fault section geometry (trace, dip, dip direction, upper and lower depth, rake) is the same in all branches.

### 4.2 Values that change between branches

```mermaid
flowchart LR
    DM[Deformation model] -- "slip rate of<br/>each fault section" --> FS[Fault section]
    B[Branch] -- "uses 1" --> DM
    B -- "uses 1" --> FRS[Fault rate set]
    FRS -- "rate of<br/>each rupture" --> R[Rupture]
```

- **Slip rates** depend only on the deformation model. All branches with the same deformation model have the same slip rates. Crustal has two deformation models, hikurangi two and puysegur one.
- **Hikurangi deformation models:** the NSHM tag gives all hikurangi branches the deformation model `TL`. The solution files show two: `SBD_0_2A_HKR_MMIN7PT5_EXP_LTP2B` for `b_value` 0.95, and `SBD_0_2A_HKR_MMIN7PT5_EXP_LTP3B` for `b_value` 1.097 and 1.241. Their slip rates differ by a factor of 0.36 to 3.1. The database follows the solution files. Thus a deformation model is identified by its name in the solution file, not by the tag.
- **Rupture rates** depend on all varying branch parameters. Each branch has its own fault rate set. No two branches share one.
- A rupture rate of zero means that the rupture does not occur in that branch. Most ruptures have a zero rate in most branches.

## 5. Point sources

### 5.1 Geometry

```mermaid
flowchart LR
    PS[Point source] -- "1 to many,<br/>weights sum to 1" --> NP[Nodal plane]
    PS -- "1 to many,<br/>weights sum to 1" --> HD[Hypocentre depth]
```

A point source has a location, a seismogenic depth range, a magnitude scaling relation and a rupture aspect ratio. It has a distribution of nodal planes and a distribution of hypocentre depths. All of these are the same in all branches of a component.

### 5.2 Values that change between branches

```mermaid
flowchart LR
    B[Branch] -- "uses 1" --> PRS[Point source rate set]
    PRS -- "MFD of<br/>each point source" --> PS[Point source]
    PRS -- "occurrence model of<br/>each point source" --> PS
```

- **MFDs** depend only on `b_value`, `m5_rate` and `rate_scaling`. They do not depend on `deformation_model` or `time_dependent`. Thus several branches share one point source rate set.
- **Occurrence model:** a point source is Poisson, unless its rate set gives it a negative binomial occurrence model. Only crustal point sources have negative binomial occurrence models.

| Component | Branches | Point source rate sets | Branches per rate set |
|---|---|---|---|
| `crustal` | 36 | 9 | 4 (one per `deformation_model` × `time_dependent`) |
| `hikurangi` | 9 | 9 | 1 |
| `puysegur` | 3 | 3 | 1 |
| `slab` | 1 | 1 | 1 |

## 6. Which branch parameter changes what

```mermaid
flowchart LR
    DM[deformation_model] --> SR[Slip rates]
    DM --> RR[Rupture rates]
    TD[time_dependent] --> RR
    BN["b_value, m5_rate"] --> RR
    BN --> MFD[Point source MFDs]
    S[rate_scaling] --> RR
    S --> MFD
    C[scaling_constant] --> MAG[Rupture magnitudes]
    C --> MSR[Point source magnitude scaling relation]
    SL["slab_rate_model,<br/>slab_depth_surfaces"] --> MFD
```

`scaling_constant`, `slab_rate_model` and `slab_depth_surfaces` have one value in each component. Thus the rupture magnitudes, the magnitude scaling relations and the slab MFDs are the same in all branches.

## 7. The complete picture

```mermaid
flowchart TB
    subgraph LT[Logic tree]
        COMP[Component] -- "1 to many" --> BR[Branch]
        BR -- "1 to many" --> BP[Branch parameter]
    end

    subgraph FG[Fault source geometry]
        FA[Fault] --> FS[Fault section]
        RU[Rupture] -- ordered --> FS
    end

    subgraph PG[Point source geometry]
        PS[Point source] --> NP[Nodal plane]
        PS --> HD[Hypocentre depth]
    end

    subgraph RV[Rates]
        DM[Deformation model] -- slip rate --> FS
        FRS[Fault rate set] -- rupture rate --> RU
        PRS[Point source rate set] -- "MFD, occurrence model" --> PS
    end

    COMP --> FA
    COMP --> RU
    COMP --> PS
    COMP --> DM
    BR -- "1" --> DM
    BR -- "1" --> FRS
    BR -- "1" --> PRS
```

Every object in the geometry and in the rates belongs to one component. A branch links to one deformation model, one fault rate set and one point source rate set (`slab` branches: point source rate set only).

## 8. The rate of a branch and of a path

- **Branch:** the earthquakes of a branch are its ruptures with their rupture rates and its point sources with their MFDs. The two source types add. The point source MFDs already contain the reduction near faults that avoids double counting with the fault sources.
- **Path:** the earthquakes of a path are the earthquakes of its four branches. The components add.
- **Weighted mean rate:** for one component, the weighted mean rate of a rupture or of an MFD bin is the sum over the branches of the branch weight times the rate in that branch. A zero rate counts as zero.
