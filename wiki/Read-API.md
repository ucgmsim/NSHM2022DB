# Read API

The `nshmdb.read` package reads the database from Python. It uses the terms in [Terminology](Terminology.md) and the tables in [Schema](Schema.md). For queries that the API does not cover, use SQL on `db.connection` or open the file with any SQLite client.

```python
from nshmdb.read import NSHMDB

with NSHMDB("nshmdb.db") as db:
    rupture = db.rupture("crustal", 71072)
    faults = rupture.faults  # dict of fault name to source_modelling Fault
    large = db.ruptures("crustal", min_magnitude=7.5)  # weighted mean rates
```

## Conventions

- **Read-only:** `NSHMDB` opens the file read-only. It does not create a missing file.
- **Identity:** a rupture, a fault section or a point source is identified by its component and its `nshm_id`. Do not use the database IDs, because they change on rebuild. The only exception is `branch_id`: get it from `branches()` and use it with the same database file.
- **Return types:** a method that returns one object returns a dataclass. A method that returns many objects returns a pandas DataFrame.
- **Rates:** a rate method returns the weighted mean rates over the branches of the component by default. Give `branch_id` to get the rates of one branch. A rupture or a magnitude bin with a zero rate is not returned.
- **Components:** a `component` argument is a component name: `"crustal"`, `"hikurangi"`, `"puysegur"` or `"slab"`. The `Component` StrEnum has the same values, and you can use it in place of a string.
- **Errors:** a lookup of one object raises `KeyError` if the object does not exist.

## Methods of `NSHMDB`

`NSHMDB` combines three readers, one module for each part of the [Structure](Structure.md):

- `nshmdb.read.logic_tree`: the branches and the paths.
- `nshmdb.read.fault_sources`: the fault sections and the ruptures, with their rates.
- `nshmdb.read.point_sources`: the point sources, with their MFDs.

| Method | Returns |
|---|---|
| `branches(component=None)` | DataFrame. One row per branch: `branch_id`, `component`, `weight`, the branch parameters and `nshm_tag`. |
| `paths()` | DataFrame. One row per logic tree path: the four branch IDs and the path weight. |
| `rupture(component, nshm_id)` | `Rupture`. |
| `ruptures(component, branch_id=None, min_magnitude=None, max_magnitude=None, fault_name=None)` | DataFrame. One row per rupture: `nshm_id`, `magnitude`, `rake`, `area`, `length` and `rate`. `fault_name` keeps the ruptures that include that fault. |
| `fault_sections(component)` | DataFrame. One row per fault section, with the fields of `FaultSection`. |
| `point_source(component, nshm_id)` | `PointSource`. |
| `point_sources(component)` | DataFrame. One row per point source, without nodal planes and hypocentre depths. It has a `dispersion` column (`NULL` means Poisson). |
| `mfds(component, branch_id=None, nshm_id=None)` | DataFrame. One row per magnitude bin: `nshm_id`, `magnitude` (bin centre) and `rate`. `nshm_id` keeps one point source. |

## Dataclasses

| Dataclass | Fields | Geometry |
|---|---|---|
| `FaultSection` | `nshm_id`, `fault_name`, `name`, `trace` ((n, 2) array of lon, lat), `dip`, `dip_direction`, `rake`, `upper_depth`, `lower_depth` | `planes`: one `source_modelling` `Plane` per trace segment. |
| `Rupture` | `component`, `nshm_id`, `magnitude`, `rake`, `area`, `length`, `sections` (fault sections in rupture order) | `faults`: a dict of name to `source_modelling` `Fault`. `fault_parts`: the fault sections of each fault, with the same keys. |
| `PointSource` | `component`, `nshm_id`, `lon`, `lat`, the seismogenic depth range, `nodal_planes` and `hypocentre_depths` (DataFrames), `dispersion` (`None` means Poisson) | none |

## Fault geometry

The database stores the fault section geometry as the NSHM defines it: a trace, a dip, a dip direction and a depth range. The API makes `source_modelling` planes from it:

1. Each segment of the trace is the top edge of one plane, at `upper_depth`.
2. The plane goes down at `dip` in the direction `dip_direction` to `lower_depth`.
3. The hikurangi fault sections have no dip direction in the NSHM files. The API uses the direction 90° clockwise from the direction of the trace, as in the NSHM right-hand rule.

The planes are always in NZTM (EPSG:2193): `plane.crs` is EPSG:2193 and `plane.bounds` is (easting, northing, depth) in metres. `dip_direction` is a true bearing. `source_modelling` converts it to an NZTM grid bearing at the first point of each trace segment.

`Rupture.faults` groups the planes into faults:

- **Crustal:** the fault sections of one fault form one `Fault`, with the fault name as the key.
- **Crustal, with skipped fault sections:** some ruptures skip fault sections of a fault. For example, a Braemar rupture uses sections 202, 201 and 204, but not 203. Each connected part of the fault is then one `Fault`, with the key `"<fault name> (<n>)"`. Fault sections that share a trace end point are in the same part. In NSHM v1.0.4, 40 crustal ruptures have such a fault.
- **Subduction:** the fault sections of an interface do not connect in a line, so each fault section is one `Fault`. The key is `"<fault name>: <fault section name>"`.

A vertical plane has a dip direction of 0 in `source_modelling`, whatever the dip direction of its fault section.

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

The planes are correct in position: their top edges, depth ranges and dips match the fault sections. Use the planes for geometry, for example distances and rupture extents. Horizontal lengths and distances measured in NZTM have the same scale error, up to 1.8 % for the east of the hikurangi interface. Use the rupture `magnitude` and `area`, not the plane areas, for magnitudes and rates.
