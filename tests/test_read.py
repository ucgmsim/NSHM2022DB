import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path

import numpy as np
import pandas as pd
import pyproj
import pytest
from test_build import (  # noqa: F401
    CRU_TAG,
    CRU_TAG_GEOLOGIC,
    CRU_TAG_TD,
    branch_sets,
    files,
    run_build,
)

from nshmdb import constants, ids
from nshmdb.read import (
    DS_ASPECT_RATIO,
    DS_SCALING_CONSTANT,
    NSHMDB,
    NZTM,
    POINT_MSR_AREA,
    Component,
    DSRupture,
    FaultSection,
    Rupture,
    ds_rupture_planes,
)
from source_modelling.sources import Fault

HIK_TAGS = (
    "[dmTL, bN[0.95, 16.5], C4.0, s0.42]",
    "[dmTL, bN[0.95, 16.5], C4.0, s1.0]",
)


@pytest.fixture
def db_path(run_build: Callable) -> Path:  # noqa: F811
    return run_build(files(), branch_sets())


@pytest.fixture
def nshm(db_path: Path) -> Iterator[NSHMDB]:
    with NSHMDB(db_path) as database:
        yield database


def branch_id(nshm: NSHMDB, tag: str) -> int:
    branches = nshm.branches()
    return int(branches.loc[branches["nshm_tag"] == tag, "branch_id"].iloc[0])


def sql_rows(nshm: NSHMDB, sql: str) -> list[tuple]:
    return [tuple(row) for row in nshm.connection.execute(sql)]


# branches


def test_branches_all(nshm: NSHMDB) -> None:
    branches = nshm.branches()
    assert list(branches.columns) == [
        "branch_id",
        "component",
        "weight",
        "ds_rate_set_id",
        "deformation_model",
        "time_dependent",
        "b_value",
        "m5_rate",
        "scaling_constant",
        "rate_scaling",
        "slab_rate_model",
        "slab_depth_surfaces",
        "nshm_tag",
    ]
    assert branches["component"].value_counts().to_dict() == {
        "crustal": 3,
        "hikurangi": 2,
        "puysegur": 2,
        "slab": 1,
    }


def test_branches_crustal(nshm: NSHMDB) -> None:
    crustal = nshm.branches("crustal").set_index("nshm_tag")
    assert list(crustal["weight"].loc[[CRU_TAG, CRU_TAG_TD, CRU_TAG_GEOLOGIC]]) == [
        0.5,
        0.3,
        0.2,
    ]
    assert list(
        crustal["deformation_model"].loc[[CRU_TAG, CRU_TAG_TD, CRU_TAG_GEOLOGIC]]
    ) == [
        "geodetic",
        "geodetic",
        "geologic",
    ]
    assert list(crustal["time_dependent"].loc[[CRU_TAG, CRU_TAG_TD]]) == [0, 1]
    assert list(
        crustal.loc[CRU_TAG][["b_value", "m5_rate", "scaling_constant", "rate_scaling"]]
    ) == [
        0.823,
        2.7,
        4.2,
        0.66,
    ]


def test_branches_ds_rate_set_id(nshm: NSHMDB) -> None:
    # The two geodetic branches share nrmlA, the geologic branch uses nrmlB.
    crustal = nshm.branches("crustal").set_index("nshm_tag")["ds_rate_set_id"]
    assert crustal[CRU_TAG] == crustal[CRU_TAG_TD] != crustal[CRU_TAG_GEOLOGIC]
    assert set(crustal) == {101, 102}


def test_branches_slab_has_no_deformation_model(nshm: NSHMDB) -> None:
    slab = nshm.branches("slab").iloc[0]
    assert slab["weight"] == 1.0
    assert slab["slab_rate_model"] == "uniform"
    assert slab["slab_depth_surfaces"] == 1
    assert pd.isna(slab["deformation_model"])


def test_branches_hikurangi(nshm: NSHMDB) -> None:
    hik = nshm.branches("hikurangi").set_index("nshm_tag")
    assert list(hik.loc[list(HIK_TAGS), "deformation_model"]) == ["TL", "TL"]
    assert list(hik.loc[list(HIK_TAGS), "weight"]) == [0.6, 0.4]


def test_branch_ids_follow_tag_rank(nshm: NSHMDB) -> None:
    branches = nshm.branches()
    for _, group in branches.groupby("component"):
        ranked = group.sort_values("nshm_tag")
        component_id = constants.COMPONENT_IDS[group["component"].iloc[0]]
        assert list(ranked["branch_id"]) == [
            ids.rank_id(component_id, rank, "Branch")
            for rank in range(1, len(group) + 1)
        ]
    assert set(nshm.paths()["crustal_branch_id"]) == {101, 102, 103}


def test_branches_unknown_component_is_empty(nshm: NSHMDB) -> None:
    assert nshm.branches("nothing").empty


# paths


def test_paths(nshm: NSHMDB) -> None:
    paths = nshm.paths()
    assert list(paths.columns) == [
        "crustal_branch_id",
        "hikurangi_branch_id",
        "puysegur_branch_id",
        "slab_branch_id",
        "weight",
    ]
    assert len(paths) == 6
    expected = sorted(c * h for c in (0.5, 0.3, 0.2) for h in (0.6, 0.4))
    assert sorted(paths["weight"]) == pytest.approx(expected)
    # Puysegur weight (0.5) is not used, so the weights still sum to one.
    assert paths["weight"].sum() == pytest.approx(1.0)
    one = paths[
        (paths["crustal_branch_id"] == branch_id(nshm, CRU_TAG_TD))
        & (paths["hikurangi_branch_id"] == branch_id(nshm, HIK_TAGS[1]))
    ]
    assert one["weight"].item() == pytest.approx(0.3 * 0.4)

    # Coupling by rank: hikurangi s0.42 pairs with puysegur s0.28.
    pair = paths.loc[
        paths["hikurangi_branch_id"] == branch_id(nshm, HIK_TAGS[0]),
        "puysegur_branch_id",
    ]
    assert set(pair) == {branch_id(nshm, "[dm0.7, bN[0.902, 4.6], C4.0, s0.28]")}


# ruptures

CRUSTAL_MEAN = {0: 1e-3, 2: 1.5e-4, 3: 1e-3}
CRU = constants.OBJECT_BLOCK  # crustal ids are OBJECT_BLOCK + the NSHM number
HIK = 2 * constants.OBJECT_BLOCK


def test_ruptures_mean(nshm: NSHMDB) -> None:
    ruptures = nshm.ruptures(component="crustal")
    assert list(ruptures.columns) == [
        "fault_rupture_id",
        "nshm_rupture_index",
        "magnitude",
        "rake",
        "area",
        "length",
        "rate",
    ]
    assert list(ruptures["nshm_rupture_index"]) == [0, 2, 3]
    assert list(ruptures["fault_rupture_id"]) == [CRU, CRU + 2, CRU + 3]
    assert list(ruptures["magnitude"]) == [7.0, 7.2, 7.3]
    assert list(ruptures["rake"]) == [90.0, 92.0, 93.0]
    # m^2 to km^2 and m to km.
    assert list(ruptures["area"]) == pytest.approx([2.0, 4.0, 5.0])
    assert list(ruptures["length"]) == pytest.approx([3.0, 5.0, 6.0])
    # Rupture 0: 0.5 + 0.3 + 0.2 branches at 1e-3. Rupture 2: 0.3 * 5e-4. Rupture 3: 0.5 * 2e-3.
    assert list(ruptures["rate"]) == pytest.approx([1e-3, 1.5e-4, 1e-3])


def test_ruptures_mean_equals_sql(nshm: NSHMDB) -> None:
    sql = dict(
        sql_rows(
            nshm,
            """SELECT fault_rupture.fault_rupture_id, SUM(branch.weight * fault_rupture_rate.rate)
            FROM fault_rupture_rate
            JOIN branch USING (branch_id)
            JOIN fault_rupture USING (fault_rupture_id)
            WHERE fault_rupture.component_id = 1
            GROUP BY fault_rupture.fault_rupture_id""",
        )
    )
    api = (
        nshm.ruptures(component="crustal")
        .set_index("fault_rupture_id")["rate"]
        .to_dict()
    )
    assert api == pytest.approx(sql)


@pytest.mark.parametrize(
    ("tag", "expected"),
    [
        (CRU_TAG, {CRU: 1e-3, CRU + 3: 2e-3}),
        (CRU_TAG_TD, {CRU: 1e-3, CRU + 2: 5e-4}),
        (CRU_TAG_GEOLOGIC, {CRU: 1e-3}),
    ],
)
def test_ruptures_branch(nshm: NSHMDB, tag: str, expected: dict[int, float]) -> None:
    # The component comes from the branch.
    ruptures = nshm.ruptures(branch_id=branch_id(nshm, tag))
    assert ruptures.set_index("fault_rupture_id")["rate"].to_dict() == pytest.approx(
        expected
    )


def ruptures_indices(frame: pd.DataFrame) -> list[int]:
    return list(frame["nshm_rupture_index"])


def test_ruptures_component_and_branch(nshm: NSHMDB) -> None:
    tag_id = branch_id(nshm, CRU_TAG)
    assert not nshm.ruptures(branch_id=tag_id).empty
    assert not nshm.ruptures(component=Component.crustal).empty
    with pytest.raises(ValueError, match="exactly one of branch_id and component"):
        nshm.ruptures()
    with pytest.raises(ValueError, match="exactly one of branch_id and component"):
        nshm.ruptures(branch_id=tag_id, component="crustal")
    with pytest.raises(KeyError):
        nshm.ruptures(branch_id=999)


def test_ruptures_magnitude_filters(nshm: NSHMDB) -> None:
    assert ruptures_indices(nshm.ruptures(component="crustal", min_magnitude=7.2)) == [
        2,
        3,
    ]
    assert ruptures_indices(nshm.ruptures(component="crustal", max_magnitude=7.2)) == [
        0,
        2,
    ]
    assert ruptures_indices(
        nshm.ruptures(component="crustal", min_magnitude=7.1, max_magnitude=7.2)
    ) == [2]
    assert nshm.ruptures(component="crustal", min_magnitude=8).empty


def test_ruptures_fault_name_filter(nshm: NSHMDB) -> None:
    assert ruptures_indices(
        nshm.ruptures(component="crustal", fault_name="fault 11")
    ) == [2]
    assert ruptures_indices(
        nshm.ruptures(component="crustal", fault_name="fault 10")
    ) == [
        0,
        2,
        3,
    ]
    # The rate is still the mean over all branches.
    assert nshm.ruptures(component="crustal", fault_name="fault 11")["rate"].iloc[
        0
    ] == pytest.approx(1.5e-4)
    assert nshm.ruptures(component="crustal", fault_name="no fault").empty


def test_ruptures_hikurangi_mean(nshm: NSHMDB) -> None:
    # Both hikurangi branches have rates 1e-3 and 2e-3 for ruptures 0 and 3.
    ruptures = nshm.ruptures(component="hikurangi")
    assert list(ruptures["fault_rupture_id"]) == [HIK, HIK + 3]
    assert list(ruptures["rate"]) == pytest.approx([1e-3, 2e-3])


# rupture


def test_rupture_fields_and_sections(nshm: NSHMDB) -> None:
    rupture = nshm.rupture(CRU + 2)
    assert (rupture.component, rupture.fault_rupture_id) == ("crustal", CRU + 2)
    assert rupture.nshm_rupture_index == 2
    assert (rupture.magnitude, rupture.rake) == (7.2, 92.0)
    assert (rupture.area, rupture.length) == pytest.approx((4.0, 5.0))
    # Rupture order is 2, 0, 1, not ascending.
    assert [s.nshm_fault_id for s in rupture.sections] == [2, 0, 1]
    assert [s.fault_section_id for s in rupture.sections] == [CRU + 2, CRU, CRU + 1]
    assert [s.name for s in rupture.sections] == ["section 2", "section 0", "section 1"]
    assert [s.fault_name for s in rupture.sections] == [
        "fault 11",
        "fault 10",
        "fault 10",
    ]


def test_rupture_unknown(nshm: NSHMDB) -> None:
    with pytest.raises(KeyError):
        nshm.rupture(CRU + 1)  # a rupture without a rate is not stored
    with pytest.raises(KeyError):
        nshm.rupture(CRU + 99)


def test_rupture_crustal_faults(nshm: NSHMDB) -> None:
    faults = nshm.rupture(CRU + 2).faults
    assert list(faults) == ["fault 11", "fault 10"]
    assert all(isinstance(f, Fault) for f in faults.values())
    assert [len(f.planes) for f in faults.values()] == [1, 2]


def test_rupture_fault_parts(nshm: NSHMDB) -> None:
    rupture = nshm.rupture(CRU + 2)
    parts = rupture.fault_parts
    assert list(parts) == list(rupture.faults)
    assert sorted(s.nshm_fault_id for s in parts["fault 10"]) == [0, 1]
    assert [s.nshm_fault_id for s in parts["fault 11"]] == [2]


def test_rupture_subduction_faults(nshm: NSHMDB) -> None:
    faults = nshm.rupture(HIK).faults
    # Rupture 0 has no sections of fault 11 and lists section 1 before section 0.
    assert list(faults) == ["fault 10: section 1", "fault 10: section 0"]
    assert all(len(f.planes) == 1 for f in faults.values())


# fault sections


def test_fault_sections(nshm: NSHMDB) -> None:
    sections = nshm.fault_sections("crustal")
    assert list(sections["fault_section_id"]) == [CRU, CRU + 1, CRU + 2]
    assert list(sections["nshm_fault_id"]) == [0, 1, 2]
    assert list(sections["fault_name"]) == ["fault 10", "fault 10", "fault 11"]
    assert list(sections["dip"]) == [60.0] * 3
    assert list(sections["dip_direction"]) == [100.0] * 3
    assert list(sections["upper_depth"]) == [0.0] * 3
    assert list(sections["lower_depth"]) == [15.0] * 3
    assert sections["trace"].iloc[1].shape == (2, 2)
    np.testing.assert_allclose(
        sections["trace"].iloc[1], [[172.5, -43.5], [173.0, -44.0]]
    )


def test_fault_section_planes(nshm: NSHMDB) -> None:
    section = nshm.rupture(CRU).sections[0]
    assert section.trace.shape == (2, 2)
    assert len(section.planes) == 1


def test_fault_section_three_point_trace_has_two_planes() -> None:
    trace = np.array([[172.0, -43.0], [172.5, -43.5], [173.0, -43.5]])
    section = FaultSection(1, 0, "f", "s", trace, 60.0, 180.0, 90.0, 0.0, 15.0)
    assert len(section.planes) == 2


@pytest.mark.parametrize(
    "trace, dip_direction",
    [
        ([[172.0, -43.0], [172.5, -43.5], [173.0, -43.5]], 180.0),
        ([[172.5, -43.5], [173.0, -44.0]], 100.0),
        ([[176.0, -39.0], [175.5, -40.0]], 300.0),
    ],
)
def test_fault_section_planes_follow_trace(
    trace: list[list[float]], dip_direction: float
) -> None:
    trace_array = np.array(trace)
    section = FaultSection(
        1, 0, "f", "s", trace_array, 60.0, dip_direction, 90.0, 2.0, 15.0
    )
    for i, plane in enumerate(section.planes):
        assert plane.crs.to_epsg() == 2193
        # The top edge is the trace segment, as (lat, lon). The plane orders
        # its corners by strike and not by trace order, so sort by longitude.
        top = plane.corners[:2, :2]
        segment = trace_array[i : i + 2, ::-1]
        assert top[np.argsort(top[:, 1])] == pytest.approx(
            segment[np.argsort(segment[:, 1])], abs=1e-9
        )
        assert plane.corners[:, 2] == pytest.approx([2000.0, 2000.0, 15000.0, 15000.0])
        # Plane.dip_dir is the true bearing at one corner of the plane. True
        # north turns by 0.35 degrees against the grid along a segment of 0.5
        # degrees of longitude, so the corners agree only to that.
        assert plane.dip_dir == pytest.approx(dip_direction, abs=0.5)


def test_fault_section_planes_in_default_is_nztm(nshm: NSHMDB) -> None:
    rupture = nshm.rupture(CRU + 2)
    for section in rupture.sections:
        for default, nztm, explicit in zip(
            section.planes, section.planes_in(), section.planes_in(NZTM), strict=True
        ):
            assert default.crs == nztm.crs == explicit.crs == NZTM
            np.testing.assert_array_equal(default.bounds, nztm.bounds)
            np.testing.assert_array_equal(default.bounds, explicit.bounds)
    faults, faults_in = rupture.faults, rupture.faults_in()
    assert list(faults) == list(faults_in)
    for name, fault in faults.items():
        np.testing.assert_array_equal(fault.bounds, faults_in[name].bounds)


def local_tm(lon: float, lat: float) -> pyproj.CRS:
    return pyproj.CRS.from_proj4(
        f"+proj=tmerc +lat_0={lat} +lon_0={lon} +k=1 +x_0=0 +y_0=0 +ellps=GRS80 +units=m"
    )


# East Cape, 5.5 degrees east of the NZTM central meridian (k = 1.0035).
FAR_EAST_TRACE = np.array([[178.3, -38.0], [178.6, -38.4], [178.7, -38.9]])
FAR_EAST_SITE = (177.9, -38.6)  # (lon, lat)


def test_fault_section_planes_in_local_crs_keeps_geodesic_distances() -> None:
    section = FaultSection(1, 0, "f", "s", FAR_EAST_TRACE, 30.0, 120.0, 90.0, 2.0, 20.0)
    crs = local_tm(*FAR_EAST_TRACE.mean(axis=0))
    nztm_planes, local_planes = section.planes, section.planes_in(crs)
    assert all(plane.crs == crs for plane in local_planes)
    geod = pyproj.Geod(ellps="GRS80")

    def errors(planes: list) -> np.ndarray:
        # Relative errors of the top edge lengths, the down-dip widths and the
        # distances from a site to each corner, against the geodesic values.
        site = pyproj.Transformer.from_crs(4326, planes[0].crs, always_xy=True)
        site_xy = np.array(site.transform(*FAR_EAST_SITE))
        out = []
        for plane in planes:
            lat_lon = plane.corners[:, :2]
            top = geod.line_length(lat_lon[:2, 1], lat_lon[:2, 0])
            out.append(plane.length_m / top - 1)
            out.append(plane.width / ((20.0 - 2.0) / np.sin(np.radians(30.0))) - 1)
            for (lat, lon), corner in zip(lat_lon, plane.bounds[:, :2], strict=True):
                true = geod.inv(*FAR_EAST_SITE, lon, lat)[2]
                out.append(np.linalg.norm(corner - site_xy) / true - 1)
        return np.abs(out)

    nztm_errors, local_errors = errors(nztm_planes), errors(local_planes)
    assert nztm_errors.max() > 2e-3  # NZTM stretches by about 0.35 % here
    assert local_errors.max() < 1e-4
    # The corners are in the same place, whatever the CRS.
    for nztm, local in zip(nztm_planes, local_planes, strict=True):
        np.testing.assert_allclose(nztm.corners[:2], local.corners[:2], atol=1e-9)


def test_rupture_faults_in_local_crs() -> None:
    sections = [
        FaultSection(
            i, i, "A", f"A {i}", FAR_EAST_TRACE[i : i + 2], 60.0, 120.0, 90.0, 0.0, 15.0
        )  # fmt: skip
        for i in range(2)
    ]
    rupture = Rupture("crustal", CRU, 0, 7.0, 90.0, 1.0, 1.0, sections)
    crs = local_tm(178.5, -38.5)
    faults = rupture.faults_in(crs)
    assert list(faults) == list(rupture.faults) == ["A"]
    assert all(plane.crs == crs for plane in faults["A"].planes)
    # Grid lengths in NZTM are stretched by k > 1 here, not in the local CRS.
    assert faults["A"].length < rupture.faults["A"].length / 1.002


def test_fault_section_null_dip_direction(db_path: Path) -> None:

    connection = sqlite3.connect(db_path)
    connection.execute("UPDATE fault_section SET dip_direction = NULL")
    connection.commit()
    connection.close()
    with NSHMDB(db_path) as nshm:
        section = nshm.fault_sections("hikurangi").iloc[0]
        # The trace runs from (172, -43) to (172.5, -43.5), bearing about 144 degrees.
        # The dip direction is 90 degrees clockwise from that.
        assert section["dip_direction"] == pytest.approx(234.0, abs=1.0)
        assert len(nshm.rupture(HIK).sections[0].planes) == 1


# DS sources


# mfds


def mfd_dict(frame: pd.DataFrame) -> dict:
    return frame.set_index(["ds_source_id", frame["magnitude"].round(6)])[
        "rate"
    ].to_dict()


def test_mfds_mean(nshm: NSHMDB) -> None:
    mfds = nshm.mfds(component="crustal")
    assert list(mfds.columns) == ["ds_source_id", "magnitude", "rate"]
    # Branches 1 and 2 (weight 0.8) use nrmlA, branch 3 (weight 0.2) uses nrmlB. Zero bins are absent.
    assert mfd_dict(mfds) == pytest.approx(
        {
            (CRU + 1, 5.0): 0.8 * 1e-3 + 0.2 * 2e-3,
            (CRU + 1, 5.2): 0.8 * 5e-4 + 0.2 * 1e-3,
            (CRU + 2, 5.0): 0.8 * 1e-4 + 0.2 * 2e-4,
        }
    )


def query_plan(nshm: NSHMDB, call: Callable[[], object]) -> str:
    """Return the query plan of the last statement that `call` runs."""
    statements: list[str] = []
    nshm.connection.set_trace_callback(statements.append)
    try:
        call()
    finally:
        nshm.connection.set_trace_callback(None)
    plan = nshm.connection.execute("EXPLAIN QUERY PLAN " + statements[-1])
    return "\n".join(row[3] for row in plan)


def test_mfds_mean_equals_sql(nshm: NSHMDB) -> None:
    # Branches share rate sets: the SQL sums the branch weights of a rate set once.
    sql = {
        (ds_source_id, round(magnitude, 6)): rate
        for ds_source_id, magnitude, rate in sql_rows(
            nshm,
            """SELECT ds_source.ds_source_id, ds_mfd_bin.magnitude,
                SUM(ds_rate_set.weight * ds_mfd_bin.rate)
            FROM ds_mfd_bin
            JOIN (
                SELECT ds_rate_set_id, SUM(weight) AS weight
                FROM branch GROUP BY ds_rate_set_id
            ) AS ds_rate_set USING (ds_rate_set_id)
            JOIN ds_source USING (ds_source_id)
            WHERE ds_source.component_id = 1
            GROUP BY ds_source.ds_source_id, ds_mfd_bin.magnitude""",
        )
    }
    assert mfd_dict(nshm.mfds(component="crustal")) == pytest.approx(sql)


@pytest.mark.parametrize(
    ("tag", "expected"),
    [
        (
            CRU_TAG,
            {
                (CRU + 1, 5.0): 1e-3,
                (CRU + 1, 5.2): 5e-4,
                (CRU + 2, 5.0): 1e-4,
            },
        ),
        (
            CRU_TAG_GEOLOGIC,
            {
                (CRU + 1, 5.0): 2e-3,
                (CRU + 1, 5.2): 1e-3,
                (CRU + 2, 5.0): 2e-4,
            },
        ),
    ],
)
def test_mfds_branch(nshm: NSHMDB, tag: str, expected: dict) -> None:
    mfds = nshm.mfds(branch_id=branch_id(nshm, tag))
    assert mfd_dict(mfds) == pytest.approx(expected)


def test_mfds_branch_xor_component(nshm: NSHMDB) -> None:
    branch = branch_id(nshm, CRU_TAG)
    with pytest.raises(ValueError, match="exactly one"):
        nshm.mfds()
    with pytest.raises(ValueError, match="exactly one"):
        nshm.mfds(branch_id=branch, component="crustal")
    with pytest.raises(KeyError):
        nshm.mfds(branch_id=999)


# DS ruptures


def edit_db(db_path: Path, *statements: str) -> None:
    with closing(sqlite3.connect(db_path)) as connection, connection:
        for statement in statements:
            connection.execute(statement)


def test_ds_ruptures_id_and_rate(db_path: Path) -> None:
    # DS source CRU + 1 gets a second plane that sorts first and a second depth.
    edit_db(
        db_path,
        f"INSERT INTO ds_nodal_plane VALUES ({CRU + 1}, 10, 80, 100, 0.25)",
        f"UPDATE ds_nodal_plane SET weight = 0.75 WHERE ds_source_id = {CRU + 1} AND strike = 18",
        f"INSERT INTO ds_hypocentre_depth VALUES ({CRU + 1}, 10, 0.4)",
        f"UPDATE ds_hypocentre_depth SET weight = 0.6 WHERE ds_source_id = {CRU + 1} AND depth = 5",
    )
    with NSHMDB(db_path) as nshm:
        ruptures = nshm.ds_ruptures(component="crustal")
        assert list(ruptures.columns) == [
            "ds_rupture_id",
            "ds_source_id",
            "lon",
            "lat",
            "upper_seismogenic_depth",
            "lower_seismogenic_depth",
            "magnitude",
            "strike",
            "dip",
            "rake",
            "hypocentre_depth",
            "rate",
        ]
        assert ruptures["ds_rupture_id"].dtype == np.int64
        assert ruptures["ds_source_id"].dtype == np.int64
        assert ruptures["ds_rupture_id"].is_unique
        assert ruptures["ds_rupture_id"].is_monotonic_increasing
        assert len(ruptures) == 2 * 2 * 2 + 1
        # M5.2, plane rank 2 (strike 18), depth rank 1 (5 km).
        expected_id = ids.ds_rupture_id(
            pd.Series([CRU + 1]), pd.Series([5.2]), pd.Series([2]), pd.Series([1])
        ).iloc[0]
        row = ruptures.set_index("ds_rupture_id").loc[expected_id]
        assert (row["strike"], row["hypocentre_depth"]) == (18, 5)
        assert row["rate"] == pytest.approx((0.8 * 5e-4 + 0.2 * 1e-3) * 0.75 * 0.6)
        mfds = nshm.mfds(component="crustal")
        assert ruptures["rate"].sum() == pytest.approx(mfds["rate"].sum())
        by_source = ruptures.groupby("ds_source_id")["rate"].sum()
        assert by_source.to_dict() == pytest.approx(
            mfds.groupby("ds_source_id")["rate"].sum().to_dict()
        )


def test_ds_ruptures_location(db_path: Path) -> None:
    with closing(sqlite3.connect(db_path)) as connection:
        locations = pd.read_sql(
            "SELECT ds_source_id, lon, lat FROM ds_source", connection
        ).set_index("ds_source_id")
    with NSHMDB(db_path) as nshm:
        for component in ("crustal", "slab"):
            ruptures = nshm.ds_ruptures(component=component)
            expected = locations.loc[ruptures["ds_source_id"]]
            assert ruptures["lon"].tolist() == expected["lon"].tolist()
            assert ruptures["lat"].tolist() == expected["lat"].tolist()
        assert (nshm.ds_ruptures(component="crustal")["lon"] == 172.0).any()
        one = nshm.ds_ruptures(component="crustal")
        one = one[one["ds_source_id"] == CRU + 1]
        assert set(zip(one["lon"], one["lat"])) == {(172.0, -43.0)}


def test_ds_ruptures_known_id(nshm: NSHMDB) -> None:
    ruptures = nshm.ds_ruptures(component="crustal")
    ruptures = ruptures[ruptures["ds_source_id"] == CRU + 2]
    assert ruptures["ds_rupture_id"].tolist() == [100000250011]
    assert ruptures["rate"].iloc[0] == pytest.approx(0.8 * 1e-4 + 0.2 * 2e-4)
    assert (
        ruptures[["strike", "dip", "rake", "hypocentre_depth"]].iloc[0]
    ).tolist() == [
        18,
        75,
        165,
        5,
    ]


def test_ds_rupture_equals_ds_ruptures(db_path: Path) -> None:
    edit_db(
        db_path,
        f"INSERT INTO ds_nodal_plane VALUES ({CRU + 1}, 10, 80, 100, 0.25)",
        f"INSERT INTO ds_hypocentre_depth VALUES ({CRU + 1}, 10, 0.4)",
    )
    with NSHMDB(db_path) as nshm:
        for component in ("crustal", "hikurangi", "slab"):
            ruptures = nshm.ds_ruptures(component=component)
            for row in ruptures.to_dict("records"):
                rupture = nshm.ds_rupture(row["ds_rupture_id"])
                assert isinstance(rupture, DSRupture)
                assert type(rupture.ds_rupture_id) is int
                assert rupture.component == component
                for column, value in row.items():
                    if column != "rate":
                        assert getattr(rupture, str(column)) == value, column


def test_ds_rupture_uses_indexes(nshm: NSHMDB) -> None:
    ds_rupture_id = int(nshm.ds_ruptures(component="crustal")["ds_rupture_id"].iloc[0])
    nshm.connection.set_trace_callback((plans := []).append)
    try:
        nshm.ds_rupture(ds_rupture_id)
    finally:
        nshm.connection.set_trace_callback(None)
    assert len(plans) == 4
    for statement in plans:
        plan = "\n".join(
            row[3] for row in nshm.connection.execute("EXPLAIN QUERY PLAN " + statement)
        )
        # The scan of the subquery runs over the few rate sets of the component.
        assert "SCAN " not in plan.replace("SCAN (subquery", ""), plan


@pytest.mark.parametrize(
    "ds_rupture_id",
    [
        100000250011 + 100_000_000_000,  # unknown DS source
        100000250021,  # depth rank above the count
        100000250010,  # depth rank 0
        100000250001,  # plane rank 0
        100000250211,  # plane rank 2 is above the count
    ],
)
def test_ds_rupture_unknown(nshm: NSHMDB, ds_rupture_id: int) -> None:
    with pytest.raises(KeyError):
        nshm.ds_rupture(ds_rupture_id)


def test_ds_rupture_magnitude_is_not_a_bin(nshm: NSHMDB) -> None:
    ds_rupture_id = int(nshm.ds_ruptures(component="crustal")["ds_rupture_id"].iloc[0])
    with pytest.raises(KeyError):
        nshm.ds_rupture(ds_rupture_id + 100)


def test_ds_ruptures_branch(nshm: NSHMDB) -> None:
    branch = branch_id(nshm, CRU_TAG_GEOLOGIC)
    ruptures = nshm.ds_ruptures(branch_id=branch)
    mfds = nshm.mfds(branch_id=branch)
    assert ruptures["rate"].tolist() == pytest.approx(mfds["rate"].tolist())
    assert ruptures["rate"].sum() != pytest.approx(
        nshm.ds_ruptures(component="crustal")["rate"].sum()
    )
    with pytest.raises(ValueError, match="exactly one"):
        nshm.ds_ruptures()
    with pytest.raises(ValueError, match="exactly one"):
        nshm.ds_ruptures(branch_id=branch, component="crustal")
    with pytest.raises(KeyError):
        nshm.ds_ruptures(branch_id=999)


def test_ds_ruptures_too_many_planes(db_path: Path) -> None:
    edit_db(
        db_path,
        *(
            f"INSERT INTO ds_nodal_plane VALUES ({CRU + 1}, {i}, 80, 100, 0.1)"
            for i in range(9)
        ),
    )
    with NSHMDB(db_path) as nshm, pytest.raises(ValueError, match="10 or more"):
        nshm.ds_ruptures(component="crustal")


def test_ds_ruptures_too_many_depths(db_path: Path) -> None:
    edit_db(
        db_path,
        *(
            f"INSERT INTO ds_hypocentre_depth VALUES ({CRU + 2}, {i + 10}, 0.1)"
            for i in range(9)
        ),
    )
    with NSHMDB(db_path) as nshm, pytest.raises(ValueError, match="10 or more"):
        nshm.ds_ruptures(component="crustal")


def test_ds_ruptures_magnitude_not_in_hundredths(db_path: Path) -> None:
    edit_db(db_path, "UPDATE ds_mfd_bin SET magnitude = 5.005 WHERE magnitude = 5.2")
    with NSHMDB(db_path) as nshm, pytest.raises(ValueError, match="hundredths"):
        nshm.ds_ruptures(component="crustal")


def test_ds_ruptures_seismogenic_depths(db_path: Path) -> None:
    edit_db(
        db_path,
        f"UPDATE ds_source SET upper_seismogenic_depth = 1, lower_seismogenic_depth = 23 WHERE ds_source_id = {CRU + 2}",
    )
    with NSHMDB(db_path) as nshm:
        for ruptures in (
            nshm.ds_ruptures(component="crustal"),
            nshm.ds_ruptures(branch_id=branch_id(nshm, CRU_TAG)),
        ):
            one = ruptures[ruptures["ds_source_id"] == CRU + 2]
            assert set(
                zip(one["upper_seismogenic_depth"], one["lower_seismogenic_depth"])
            ) == {(1.0, 23.0)}


# read-only


def test_read_only(nshm: NSHMDB) -> None:
    with pytest.raises(sqlite3.OperationalError):
        nshm.connection.execute("DELETE FROM metadata")
    with pytest.raises(sqlite3.OperationalError):
        nshm.connection.execute("CREATE TABLE x (a)")


def test_missing_file_is_not_created(tmp_path: Path) -> None:
    path = tmp_path / "missing.db"
    with pytest.raises(sqlite3.OperationalError):
        NSHMDB(path)
    assert not path.exists()


@pytest.mark.parametrize(
    ("used", "expected"),
    [((0, 1, 2), ["A"]), ((2, 0), ["A (1)", "A (2)"]), ((1, 0, 3), ["A (1)", "A (2)"])],
)
def test_rupture_faults_split_where_sections_are_skipped(
    used: tuple[int, ...], expected: list[str]
) -> None:
    # Four chained sections of fault A. Skipping a section splits the fault.
    sections = [
        FaultSection(
            i,
            i,
            "A",
            f"A {i}",
            np.array([[172 + 0.1 * i, -43.0], [172.1 + 0.1 * i, -43.0]]),
            60,
            0,
            90,
            0,
            10,
        )
        for i in range(4)
    ]
    rupture = Rupture("crustal", CRU, 0, 7, 90, 1, 1, [sections[i] for i in used])
    faults = rupture.faults
    assert sorted(faults) == expected
    assert sum(len(fault.planes) for fault in faults.values()) == len(used)


# schema version


def test_schema_version_is_checked_on_open(db_path: Path) -> None:
    with NSHMDB(db_path) as nshm:
        assert nshm.connection.execute(
            "SELECT value FROM metadata WHERE key = 'schema_version'"
        ).fetchone()[0] == str(constants.SCHEMA_VERSION)


def test_schema_version_mismatch_raises(db_path: Path) -> None:
    with closing(sqlite3.connect(db_path)) as connection, connection:
        connection.execute(
            "UPDATE metadata SET value = '999' WHERE key = 'schema_version'"
        )
    with pytest.raises(
        ValueError,
        match=rf"schema version 999.*schema version {constants.SCHEMA_VERSION}",
    ):
        NSHMDB(db_path)


def test_schema_version_missing_raises(db_path: Path) -> None:
    with closing(sqlite3.connect(db_path)) as connection, connection:
        connection.execute("DELETE FROM metadata WHERE key = 'schema_version'")
    with pytest.raises(ValueError, match="schema version none"):
        NSHMDB(db_path)


def test_schema_version_no_metadata_table_raises(tmp_path: Path) -> None:
    path = tmp_path / "other.db"
    sqlite3.connect(path).close()
    with pytest.raises(ValueError, match="schema version none"):
        NSHMDB(path)


def test_ds_rupture_seismogenic_depths(nshm: NSHMDB) -> None:
    ds_rupture_id = int(nshm.ds_ruptures(component="crustal")["ds_rupture_id"].iloc[0])
    rupture = nshm.ds_rupture(ds_rupture_id)
    upper, lower = nshm.connection.execute(
        "SELECT upper_seismogenic_depth, lower_seismogenic_depth FROM ds_source WHERE ds_source_id = ?",
        (rupture.ds_source_id,),
    ).fetchone()
    assert (rupture.upper_seismogenic_depth, rupture.lower_seismogenic_depth) == (
        upper,
        lower,
    )


# DS rupture planes


def ds_frame(**columns: object) -> pd.DataFrame:
    """DS ruptures of one source at East Cape, with the given columns changed."""
    defaults: dict[str, object] = {
        "ds_rupture_id": 1,
        "ds_source_id": 1,
        "lon": 178.3,
        "lat": -38.0,
        "upper_seismogenic_depth": 0.0,
        "lower_seismogenic_depth": 30.0,
        "magnitude": 6.5,
        "strike": 40.0,
        "dip": 60.0,
        "rake": 90.0,
        "hypocentre_depth": 15.0,
        "rate": 1e-4,
    }
    rows = max((len(v) for v in columns.values() if isinstance(v, list)), default=1)
    return pd.DataFrame({**defaults, **columns}, index=range(rows))


def ds_true_geometry(corners: np.ndarray, crs: pyproj.CRS) -> tuple:
    """Geodesic top edge length (km) and azimuth, and down-dip offset (km)."""
    to_wgs = pyproj.Transformer.from_crs(crs, 4326, always_xy=True)
    lon, lat = to_wgs.transform(corners[..., 0], corners[..., 1])
    geod = pyproj.Geod(ellps="GRS80")
    azimuth, _, top = geod.inv(lon[:, 0], lat[:, 0], lon[:, 1], lat[:, 1])
    _, _, horizontal = geod.inv(lon[:, 0], lat[:, 0], lon[:, 3], lat[:, 3])
    return top / 1000.0, azimuth % 360, horizontal / 1000.0


@pytest.mark.parametrize("crs", [NZTM, local_tm(178.3, -38.0)])
def test_ds_rupture_planes_cscaling(crs: pyproj.CRS) -> None:
    frame = ds_frame(magnitude=[6.0, 6.5], ds_rupture_id=[1, 2])
    planes = ds_rupture_planes(frame, "crustal", crs)
    assert planes.corners.shape == (2, 4, 3)
    area = 10.0 ** (frame["magnitude"] - DS_SCALING_CONSTANT["crustal"])
    width = np.sqrt(area / DS_ASPECT_RATIO)
    np.testing.assert_allclose(planes.width, width)
    # The plane has the scaled length, width, strike and dip on the ellipsoid,
    # up to the tangent-plane approximation: the azimuth is measured at a
    # corner, km away from the source, where true north turns a little.
    length, azimuth, horizontal = ds_true_geometry(planes.corners, crs)
    np.testing.assert_allclose(length, area / width, rtol=1e-4)
    np.testing.assert_allclose(azimuth, 40.0, atol=0.1)
    depth = planes.corners[..., 2] / 1000.0
    dz = depth[:, 3] - depth[:, 0]
    np.testing.assert_allclose(np.degrees(np.arctan2(dz, horizontal)), 60.0, atol=0.01)
    # Centred on the hypocentre depth, which the layer allows here.
    np.testing.assert_allclose(depth.mean(axis=1), 15.0)
    # The grid length is the true length times the scale factor.
    scale = pyproj.Proj(crs).get_factors(178.3, -38.0).meridional_scale
    np.testing.assert_allclose(planes.length, area / width * scale)


def test_ds_rupture_planes_crs_agree_on_the_ellipsoid() -> None:
    frame = ds_frame(magnitude=[6.0, 7.5], ds_rupture_id=[1, 2])
    crs = local_tm(178.3, -38.0)
    nztm = ds_rupture_planes(frame, "crustal")
    local = ds_rupture_planes(frame, "crustal", crs)
    np.testing.assert_array_equal(nztm.width, local.width)

    def lon_lat(corners: np.ndarray, planes_crs: pyproj.CRS) -> tuple:
        to_wgs = pyproj.Transformer.from_crs(planes_crs, 4326, always_xy=True)
        return to_wgs.transform(corners[..., 0], corners[..., 1])

    geod = pyproj.Geod(ellps="GRS80")
    distance = geod.inv(*lon_lat(nztm.corners, NZTM), *lon_lat(local.corners, crs))[2]
    # The tangent planes of the two CRSs agree to about 1e-4 of the plane
    # size: 0.14 m for M 6 (9 km long), 5 m for M 7.5 (58 km long).
    assert (distance.max(axis=1) < [0.2, 6.0]).all()


def test_ds_rupture_planes_point_msr() -> None:
    # The source's magnitudes start at 5.0, so every one of them uses PointMSR.
    frame = ds_frame(magnitude=[5.0, 7.0], ds_rupture_id=[1, 2])
    planes = ds_rupture_planes(frame, "slab")
    np.testing.assert_allclose(planes.width, np.sqrt(POINT_MSR_AREA))
    depth = planes.corners[..., 2] / 1000.0
    np.testing.assert_allclose(depth.mean(axis=1), 15.0)


def test_ds_rupture_planes_width_cap_keeps_area() -> None:
    frame = ds_frame(magnitude=7.0, upper_seismogenic_depth=5.0,
                     lower_seismogenic_depth=15.0)  # fmt: skip
    planes = ds_rupture_planes(frame, "hikurangi")
    max_width = 10.0 / np.sin(np.radians(60.0))
    np.testing.assert_allclose(planes.width, max_width)
    area = 10.0 ** (7.0 - DS_SCALING_CONSTANT["hikurangi"])
    length, _, _ = ds_true_geometry(planes.corners, NZTM)
    np.testing.assert_allclose(length * planes.width, area, rtol=1e-4)
    depth = planes.corners[0, :, 2] / 1000.0
    np.testing.assert_allclose(depth, [5.0, 5.0, 15.0, 15.0])


@pytest.mark.parametrize(
    ("hypocentre_depth", "top", "bottom"), [(1.0, 0.0, 8.0), (29.0, 22.0, 30.0)]
)
def test_ds_rupture_planes_shift_into_the_layer(
    hypocentre_depth: float, top: float, bottom: float
) -> None:
    # Width 8 / sin(90) = 8 km: magnitude 4.2 + log10(8 * 8 * 1.3).
    magnitude = DS_SCALING_CONSTANT["crustal"] + np.log10(64 * DS_ASPECT_RATIO)
    frame = ds_frame(magnitude=magnitude, dip=90.0, hypocentre_depth=hypocentre_depth)
    planes = ds_rupture_planes(frame, "crustal")
    depth = planes.corners[0, :, 2] / 1000.0
    np.testing.assert_allclose(depth, [top, top, bottom, bottom])


def test_ds_rupture_planes_shift_moves_down_dip() -> None:
    # A shallow hypocentre moves the plane down until its top is at the top of
    # the layer and, at 45 degrees, as far horizontally towards strike + 90.
    centred = ds_rupture_planes(ds_frame(dip=45.0), "crustal")
    shifted = ds_rupture_planes(ds_frame(dip=45.0, hypocentre_depth=0.5), "crustal")
    assert shifted.corners[0, :, 2].min() == pytest.approx(0.0, abs=1e-9)
    down = shifted.corners[0, :, 2].mean() - 500.0
    assert down > 0
    move = shifted.corners.mean(axis=1)[0, :2] - centred.corners.mean(axis=1)[0, :2]
    factors = pyproj.Proj(NZTM).get_factors(178.3, -38.0)
    direction = np.degrees(np.arctan2(move[0], move[1])) + factors.meridian_convergence
    assert direction % 360 == pytest.approx(130.0, abs=1e-6)
    assert np.hypot(*move) == pytest.approx(down * factors.meridional_scale)


def test_ds_rupture_planes_of_database(nshm: NSHMDB) -> None:
    for component in Component:
        ds = nshm.ds_ruptures(component=component)
        planes = ds_rupture_planes(ds, component)
        assert planes.corners.shape == (len(ds), 4, 3)
        depth = planes.corners[..., 2] / 1000.0
        upper = ds["upper_seismogenic_depth"].to_numpy()[:, None]
        lower = ds["lower_seismogenic_depth"].to_numpy()[:, None]
        assert (depth >= upper - 1e-9).all() and (depth <= lower + 1e-9).all()


def test_ds_rupture_planes_unknown_component() -> None:
    with pytest.raises(KeyError):
        ds_rupture_planes(ds_frame(), "nothing")
