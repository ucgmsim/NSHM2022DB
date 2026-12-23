# Read API

The `nshmdb.read` package reads the database from Python. It uses the terms in [Terminology](Terminology.md) and the tables in [Schema](Schema.md). For queries that the API does not cover, use SQL on `db.connection` or open the file with any SQLite client.

```python
from nshmdb.read import NSHMDB

with NSHMDB("nshmdb.db") as db:
    rupture = db.rupture(1071072)  # fault_rupture_id
    faults = rupture.faults  # dict of fault name to source_modelling Fault
    large = db.ruptures(component="crustal", min_magnitude=7.5)  # weighted mean rates
    point = db.ds_rupture(100000150512)  # ds_rupture_id, without its rate
```

## Conventions

- **Read-only:** `NSHMDB` opens the file read-only. It does not create a missing file.
- **Identity:** the API identifies objects by the database IDs: `fault_rupture_id`, `fault_section_id`, `ds_source_id` and `branch_id`. The IDs derive from the GNS numbers, so they are stable for a given `nshm_version` and `schema_version` (see [Schema](Schema.md), section 1.1). For example, the crustal rupture with `Rupture Index` 71072 has `fault_rupture_id` 1071072. The `nshm_*` columns hold the GNS ids for reference only. Use them only to compare with GNS or OpenQuake output.
- **Schema version:** `NSHMDB` checks `metadata.schema_version` when it opens a file. It raises `ValueError` if the key is missing or differs from `nshmdb.constants.SCHEMA_VERSION`. The message names both versions.
- **Return types:** a method that returns one object returns a dataclass. A method that returns many objects returns a pandas DataFrame.
- **Rates:** a rate method returns the weighted mean rates over the branches of the component by default. Give `branch_id` to get the rates of one branch. A rupture or a magnitude bin with a zero rate is not returned.
- **Components:** a `component` argument is a component name: `"crustal"`, `"hikurangi"`, `"puysegur"` or `"slab"`. The `Component` StrEnum has the same values, and you can use it in place of a string.
- **Component and branch:** `ruptures`, `mfds` and `ds_ruptures` take `branch_id` and `component`. Give exactly one of them. With `branch_id`, the result has the rates of that branch. With `component`, the result is the weighted mean over all branches of the component. The methods raise `ValueError` if both or neither are given, and `KeyError` if `branch_id` is not a branch.
- **Errors:** a lookup of one object raises `KeyError` if the object does not exist. A `branch_id` that is not a branch also raises `KeyError`.

## Methods of `NSHMDB`

`NSHMDB` combines three readers, one module for each part of the [Structure](Structure.md):

- `nshmdb.read.logic_tree`: the branches and the paths.
- `nshmdb.read.fault_sources`: the fault sections and the fault ruptures, with their rates.
- `nshmdb.read.ds_sources`: the DS sources, with their MFDs.

| Method | Returns |
|---|---|
| `branches(component=None)` | DataFrame. One row per branch: `branch_id`, `component`, `weight`, `ds_rate_set_id`, the branch parameters and `nshm_tag`. Branches with the same `ds_rate_set_id` have the same DS MFDs. |
| `paths()` | DataFrame. One row per logic tree path: the four branch IDs and the path weight. |
| `rupture(fault_rupture_id)` | `Rupture`. |
| `ruptures(branch_id=None, component=None, min_magnitude=None, max_magnitude=None, fault_name=None)` | DataFrame. One row per fault rupture: `fault_rupture_id`, `nshm_rupture_index`, `magnitude`, `rake`, `area`, `length` and `rate`. `fault_name` keeps the ruptures that include that fault. |
| `fault_sections(component)` | DataFrame. One row per fault section, with the fields of `FaultSection`. |
| `mfds(branch_id=None, component=None)` | DataFrame. One row per magnitude bin: `ds_source_id`, `magnitude` (bin centre) and `rate`. Give exactly one argument. `branch_id` returns the rates of that branch. `component` returns the weighted mean rates over all branches of the component. These rates give the mean hazard of the component, because hazard is linear in the rates. |
| `ds_ruptures(branch_id=None, component=None)` | DataFrame. One row per DS rupture: `ds_rupture_id`, `ds_source_id`, `lon`, `lat` (the location of the DS source), `upper_seismogenic_depth`, `lower_seismogenic_depth` (of the DS source, in km), `magnitude`, `strike`, `dip`, `rake`, `hypocentre_depth` and `rate`. Sorted by `ds_rupture_id`. The arguments have the same meaning as in `mfds`. |
| `ds_rupture(ds_rupture_id)` | `DSRupture`. It reads only the rows of one DS source, so it is fast for a few ruptures. It has no rate, because the rate depends on the branch. |

## DS ruptures

A DS rupture is one combination of an MFD bin magnitude, a nodal plane and a hypocentre depth of a DS source. `ds_ruptures` builds them from `mfds`, `ds_nodal_plane` and `ds_hypocentre_depth`. The rate is the MFD rate times the nodal plane weight times the hypocentre depth weight.

The database does not store these ruptures. The method computes them and gives each one a stable ID:

```
ds_rupture_id = ds_source_id * 100_000 + round(magnitude * 100) * 100 + plane_rank * 10 + depth_rank
```

- `plane_rank` is the 1-based rank of the nodal plane in its DS source, sorted by (`strike`, `dip`, `rake`).
- `depth_rank` is the 1-based rank of the hypocentre depth in its DS source, sorted by depth.

For example, DS source 1000001 at magnitude 5.05, with plane rank 1 and depth rank 2, has `ds_rupture_id` 100000150512. The ID is stable for a given `nshm_version` and `schema_version`.

`ds_rupture` decodes the ranks in the ID and reads the nodal plane and the depth with that rank. It raises `KeyError` if the DS source, the nodal plane, the depth or the magnitude does not exist. The magnitude must be an MFD bin of the DS source in some rate set of its component.

`ds_ruptures` raises `ValueError` if a DS source has 10 or more nodal planes or hypocentre depths, or if a magnitude is not a whole number of hundredths.

## Dataclasses

| Dataclass | Fields | Geometry |
|---|---|---|
| `FaultSection` | `fault_section_id`, `nshm_fault_id`, `fault_name`, `name`, `trace` ((n, 2) array of lon, lat), `dip`, `dip_direction`, `rake`, `upper_depth`, `lower_depth` | `planes`: one `source_modelling` `Plane` per trace segment, in NZTM. `planes_in(crs)`: the same planes in another projected CRS. |
| `DSRupture` | `ds_rupture_id`, `ds_source_id`, `nshm_source_id`, `component`, `lon`, `lat`, `upper_seismogenic_depth`, `lower_seismogenic_depth`, `magnitude`, `strike`, `dip`, `rake`, `hypocentre_depth` | None. The dataclass is frozen. |
| `Rupture` | `component`, `fault_rupture_id`, `nshm_rupture_index`, `magnitude`, `rake`, `area`, `length`, `sections` (fault sections in rupture order) | `faults`: a dict of name to `source_modelling` `Fault`, in NZTM. `faults_in(crs)`: the same in another projected CRS. `fault_parts`: the fault sections of each fault, with the same keys. |

## Fault geometry

The database stores the fault section geometry as the NSHM defines it: a trace, a dip, a dip direction and a depth range. The API makes `source_modelling` planes from it:

1. Each segment of the trace is the top edge of one plane, at `upper_depth`.
2. The plane goes down at `dip` in the direction `dip_direction` to `lower_depth`.
3. The hikurangi fault sections have no dip direction in the NSHM files. The API uses the direction 90° clockwise from the direction of the trace, as in the NSHM right-hand rule.

`planes` and `faults` are in NZTM (EPSG:2193), exported as `nshmdb.read.NZTM`: `plane.crs` is EPSG:2193 and `plane.bounds` is (easting, northing, depth) in metres. `dip_direction` is a true bearing. `source_modelling` converts it to a grid bearing at the first point of each trace segment.

`FaultSection.planes_in(crs)` and `Rupture.faults_in(crs)` build the same planes in any projected CRS with metre units; the default is NZTM, so `planes_in()` equals `planes`. NZTM stretches horizontal lengths by its scale factor k, up to 1.8 % at the east of the hikurangi interface (see below). A transverse Mercator CRS centred on the rupture, for example `+proj=tmerc +lat_0=<lat> +lon_0=<lon> +k=1 +ellps=GRS80 +units=m`, keeps grid distances within about 0.01 % of geodesic distances for some 100 km around its origin:

```python
local = pyproj.CRS.from_proj4("+proj=tmerc +lat_0=-38.5 +lon_0=178.5 +k=1 +ellps=GRS80 +units=m")
faults = rupture.faults_in(local)
```

`Rupture.faults` groups the planes into faults:

- **Crustal:** the fault sections of one fault form one `Fault`, with the fault name as the key.
- **Crustal, with skipped fault sections:** some ruptures skip fault sections of a fault. For example, a Braemar rupture uses sections 202, 201 and 204, but not 203. Each connected part of the fault is then one `Fault`, with the key `"<fault name> (<n>)"`. Fault sections that share a trace end point are in the same part. In NSHM v1.0.4, 40 crustal ruptures have such a fault.
- **Subduction:** the fault sections of an interface do not connect in a line, so each fault section is one `Fault`. The key is `"<fault name>: <fault section name>"`.

A vertical plane has a dip direction of 0 in `source_modelling`, whatever the dip direction of its fault section.

## DS rupture planes

The database stores the nodal planes and hypocentre depths of the DS sources, not their magnitude scaling. `ds_rupture_planes(ds_ruptures, component, crs=NZTM)` builds the finite plane of every row of a `ds_ruptures` frame, as OpenQuake builds point-source ruptures (`build_planar`, `PointSource._build_corners`). It is vectorised: a million rows take under a second. It returns a `DSRupturePlanes` named tuple:

- `corners`: shape (n, 4, 3), top left, top right, bottom right, bottom left, as (x, y, depth) in metres in `crs`, the layout of `Plane.bounds`.
- `width`: the down-dip width, in km.
- `length`: the along-strike length on the grid of `crs`, in km (the true length times the scale factor at the source).

The magnitude scaling is in module constants, from the NSHM v1.0.4 NRML files:

| Constant | Value |
|---|---|
| `DS_SCALING_CONSTANT` | `CScalingMSR` constant C, area = 10^(M − C) km²: crustal 4.20, hikurangi 4.00, puysegur 4.00, slab 4.15 |
| `DS_ASPECT_RATIO` | 1.3, the aspect ratio of the `CScalingMSR` sources |
| `POINT_MSR_AREA` | 1e-4 km², OpenQuake `PointMSR`, with aspect ratio 1 |
| `POINT_MSR_MIN_MAGNITUDE` | 5.0: a DS source whose smallest magnitude in the frame is at most this uses `PointMSR` |

The width is capped at the width of the seismogenic layer, keeping the area. A plane that crosses the top or bottom of the layer moves down dip until it fits; the `hypocentre_depth` column keeps the depth the GMMs take. Pass every magnitude of each DS source, because the scaling relation is chosen from its smallest magnitude in the frame.

## Plane area and rupture area

The sum of the plane areas of a rupture is not the same as the rupture `area`. In NSHM v1.0.4, (plane area − `area`) / `area` is:

| Component | Range | Median |
|---|---|---|
| crustal | −6.1 % to +0.4 % | −0.1 % |
| hikurangi | 0.0 % to +1.5 % | +0.7 % |
| puysegur | +0.2 % to +0.6 % | +0.4 % |

- **The rupture `area` is a nominal area:** the sum over the fault sections of trace length times down-dip width, (`lower_depth` − `upper_depth`) / sin(`dip`). The trace length is measured on a sphere with a radius of 6371.01 km. This reproduces `area` for every component to 4e-7 relative. The NSHM computed the rupture `magnitude` from this area.
- **Plane lengths are in NZTM:** `source_modelling` measures the plane length in NZTM metres. NZTM stretches lengths by its scale factor k, which grows with distance from 173°E. The plane width is not stretched, so plane area = k × true area. For the hikurangi fault sections, which lie at 172.4°E to 184.9°E, k is 0.9996 to 1.018. For puysegur, k is 1.001 to 1.005. This is the cause of the subduction excess.
- **The sphere and the WGS84 ellipsoid give slightly different lengths:** the true (WGS84) area differs from `area` by −0.4 % to +0.2 % for hikurangi, and by less than 0.13 % for puysegur. This reduces the hikurangi excess from +0.88 % (NZTM only) to the +0.7 % median.
- **Crustal planes are smaller at bends of the trace:** a fault section has one dip direction, but its trace can bend. Each trace segment goes down along the one dip direction. If a segment is not perpendicular to the dip direction, the plane is a skewed parallelogram, with a smaller area than length times down-dip width. For a segment at an angle θ from the perpendicular, on a fault with dip δ, the area ratio is √(cos²δ · cos²θ + sin²δ). Vertical faults and straight traces have no loss.

The planes are correct in position: their top edges, depth ranges and dips match the fault sections. Use the planes for geometry, for example distances and rupture extents. Horizontal lengths and distances measured in NZTM have the same scale error, up to 1.8 % for the east of the hikurangi interface; use `faults_in` with a local CRS to avoid it. Use the rupture `magnitude` and `area`, not the plane areas, for magnitudes and rates.
