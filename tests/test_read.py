import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from test_build import (  # noqa: F401
    CRU_TAG,
    CRU_TAG_GEOLOGIC,
    CRU_TAG_TD,
    branch_sets,
    files,
    run_build,
)

from nshmdb import constants
from nshmdb.read import NSHMDB, Component, FaultSection, Rupture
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
            component_id * 100 + rank for rank in range(1, len(group) + 1)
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
CRU = 1_000_000  # crustal ids are 1_000_000 + the NSHM number
HIK = 2_000_000


def test_ruptures_mean(nshm: NSHMDB) -> None:
    ruptures = nshm.ruptures("crustal")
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
    api = nshm.ruptures("crustal").set_index("fault_rupture_id")["rate"].to_dict()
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
    assert nshm.ruptures("crustal", branch_id=tag_id).equals(
        nshm.ruptures(branch_id=tag_id)
    )
    assert nshm.ruptures(Component.crustal, branch_id=tag_id).equals(
        nshm.ruptures(branch_id=tag_id)
    )
    with pytest.raises(ValueError, match="component or a branch_id"):
        nshm.ruptures()
    with pytest.raises(ValueError, match="not a hikurangi branch"):
        nshm.ruptures("hikurangi", branch_id=tag_id)
    with pytest.raises(KeyError):
        nshm.ruptures(branch_id=999)


def test_ruptures_magnitude_filters(nshm: NSHMDB) -> None:
    assert ruptures_indices(nshm.ruptures("crustal", min_magnitude=7.2)) == [2, 3]
    assert ruptures_indices(nshm.ruptures("crustal", max_magnitude=7.2)) == [0, 2]
    assert ruptures_indices(
        nshm.ruptures("crustal", min_magnitude=7.1, max_magnitude=7.2)
    ) == [2]
    assert nshm.ruptures("crustal", min_magnitude=8).empty


def test_ruptures_fault_name_filter(nshm: NSHMDB) -> None:
    assert ruptures_indices(nshm.ruptures("crustal", fault_name="fault 11")) == [2]
    assert ruptures_indices(nshm.ruptures("crustal", fault_name="fault 10")) == [
        0,
        2,
        3,
    ]
    # The rate is still the mean over all branches.
    assert nshm.ruptures("crustal", fault_name="fault 11")["rate"].iloc[
        0
    ] == pytest.approx(1.5e-4)
    assert nshm.ruptures("crustal", fault_name="no fault").empty


def test_ruptures_hikurangi_mean(nshm: NSHMDB) -> None:
    # Both hikurangi branches have rates 1e-3 and 2e-3 for ruptures 0 and 3.
    ruptures = nshm.ruptures("hikurangi")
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


# point sources


def test_point_source(nshm: NSHMDB) -> None:
    source = nshm.point_source(CRU + 1)
    assert (source.component, source.point_source_id) == ("crustal", CRU + 1)
    assert source.nshm_source_id == "cru000001"
    assert (source.lon, source.lat) == (172.0, -43.0)
    assert (source.upper_seismogenic_depth, source.lower_seismogenic_depth) == (
        0.0,
        40.0,
    )
    assert source.nodal_planes.to_dict("records") == [
        {"strike": 18.0, "dip": 75.0, "rake": 165.0, "weight": 1.0}
    ]
    assert source.hypocentre_depths.to_dict("records") == [
        {"depth": 5.0, "weight": 1.0}
    ]
    assert source.dispersion == 1.0
    assert nshm.point_source(CRU + 2).dispersion is None


def test_point_source_unknown(nshm: NSHMDB) -> None:
    with pytest.raises(KeyError):
        nshm.point_source(CRU + 999_999)
    with pytest.raises(KeyError):
        nshm.point_source(HIK + 1_000_000)


def test_point_sources(nshm: NSHMDB) -> None:
    sources = nshm.point_sources("crustal")
    assert list(sources.columns) == [
        "point_source_id",
        "nshm_source_id",
        "lon",
        "lat",
        "upper_seismogenic_depth",
        "lower_seismogenic_depth",
        "dispersion",
    ]
    assert list(sources["point_source_id"]) == [CRU + 1, CRU + 2]
    assert list(sources["nshm_source_id"]) == ["cru000001", "cru000002"]
    assert sources["dispersion"].iloc[0] == 1.0
    assert pd.isna(sources["dispersion"].iloc[1])
    assert list(nshm.point_sources("slab")["point_source_id"]) == [4_000_001]


# mfds


def mfd_dict(frame: pd.DataFrame) -> dict:
    return frame.set_index(["point_source_id", frame["magnitude"].round(6)])[
        "rate"
    ].to_dict()


def test_mfds_mean(nshm: NSHMDB) -> None:
    mfds = nshm.mfds("crustal")
    assert list(mfds.columns) == ["point_source_id", "magnitude", "rate"]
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


@pytest.mark.parametrize("use_branch", [False, True])
def test_mfds_point_source_uses_primary_key(nshm: NSHMDB, use_branch: bool) -> None:
    branch = branch_id(nshm, CRU_TAG) if use_branch else None
    plan = query_plan(
        nshm,
        lambda: nshm.mfds("crustal", branch_id=branch, point_source_id=CRU + 1),
    )
    assert "SCAN mfd_bin" not in plan
    assert (
        "SEARCH mfd_bin USING PRIMARY KEY (point_source_rate_set_id=? AND point_source_id"
        in plan
    )


def test_mfds_mean_equals_sql(nshm: NSHMDB) -> None:
    # Branches share rate sets: the SQL sums the branch weights of a rate set once.
    sql = {
        (point_source_id, round(magnitude, 6)): rate
        for point_source_id, magnitude, rate in sql_rows(
            nshm,
            """SELECT point_source.point_source_id, mfd_bin.magnitude,
                SUM(rate_set.weight * mfd_bin.rate)
            FROM mfd_bin
            JOIN (
                SELECT point_source_rate_set_id, SUM(weight) AS weight
                FROM branch GROUP BY point_source_rate_set_id
            ) AS rate_set USING (point_source_rate_set_id)
            JOIN point_source USING (point_source_id)
            WHERE point_source.component_id = 1
            GROUP BY point_source.point_source_id, mfd_bin.magnitude""",
        )
    }
    assert mfd_dict(nshm.mfds("crustal")) == pytest.approx(sql)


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
    assert mfd_dict(nshm.mfds("crustal", branch_id=branch_id(nshm, tag))) == (
        pytest.approx(expected)
    )


def test_mfds_component_and_branch(nshm: NSHMDB) -> None:
    with pytest.raises(ValueError, match="component or a branch_id"):
        nshm.mfds()
    with pytest.raises(ValueError, match="not a slab branch"):
        nshm.mfds("slab", branch_id=branch_id(nshm, CRU_TAG))
    with pytest.raises(KeyError):
        nshm.mfds(branch_id=999)


def test_mfds_point_source_filter(nshm: NSHMDB) -> None:
    mfds = nshm.mfds("crustal", point_source_id=CRU + 2)
    assert mfd_dict(mfds) == pytest.approx({(CRU + 2, 5.0): 0.8 * 1e-4 + 0.2 * 2e-4})
    assert nshm.mfds("crustal", point_source_id=CRU + 999_999).empty


# point source ruptures


def edit_db(db_path: Path, *statements: str) -> None:
    with closing(sqlite3.connect(db_path)) as connection, connection:
        for statement in statements:
            connection.execute(statement)


def test_point_source_ruptures_id_and_rate(db_path: Path) -> None:
    # Point source CRU + 1 gets a second plane that sorts first and a second depth.
    edit_db(
        db_path,
        f"INSERT INTO nodal_plane VALUES ({CRU + 1}, 10, 80, 100, 0.25)",
        f"UPDATE nodal_plane SET weight = 0.75 WHERE point_source_id = {CRU + 1} AND strike = 18",
        f"INSERT INTO hypocentre_depth VALUES ({CRU + 1}, 10, 0.4)",
        f"UPDATE hypocentre_depth SET weight = 0.6 WHERE point_source_id = {CRU + 1} AND depth = 5",
    )
    with NSHMDB(db_path) as nshm:
        ruptures = nshm.point_source_ruptures("crustal")
        assert list(ruptures.columns) == [
            "point_source_rupture_id",
            "point_source_id",
            "magnitude",
            "strike",
            "dip",
            "rake",
            "hypocentre_depth",
            "rate",
        ]
        assert ruptures["point_source_rupture_id"].dtype == np.int64
        assert ruptures["point_source_id"].dtype == np.int64
        assert ruptures["point_source_rupture_id"].is_unique
        assert ruptures["point_source_rupture_id"].is_monotonic_increasing
        assert len(ruptures) == 2 * 2 * 2 + 1
        # M5.2, plane rank 2 (strike 18), depth rank 1 (5 km).
        row = ruptures.set_index("point_source_rupture_id").loc[
            (CRU + 1) * 100_000 + 520 * 100 + 2 * 10 + 1
        ]
        assert (row["strike"], row["hypocentre_depth"]) == (18, 5)
        assert row["rate"] == pytest.approx((0.8 * 5e-4 + 0.2 * 1e-3) * 0.75 * 0.6)
        mfds = nshm.mfds("crustal")
        assert ruptures["rate"].sum() == pytest.approx(mfds["rate"].sum())
        by_source = ruptures.groupby("point_source_id")["rate"].sum()
        assert by_source.to_dict() == pytest.approx(
            mfds.groupby("point_source_id")["rate"].sum().to_dict()
        )
        one = nshm.point_source_ruptures("crustal", point_source_id=CRU + 1)
        assert one.equals(
            ruptures[ruptures["point_source_id"] == CRU + 1].reset_index(drop=True)
        )


def test_point_source_ruptures_known_id(nshm: NSHMDB) -> None:
    ruptures = nshm.point_source_ruptures(point_source_id=CRU + 2, component="crustal")
    assert ruptures["point_source_rupture_id"].tolist() == [100000250011]
    assert ruptures["rate"].iloc[0] == pytest.approx(0.8 * 1e-4 + 0.2 * 2e-4)
    assert (
        ruptures[["strike", "dip", "rake", "hypocentre_depth"]].iloc[0]
    ).tolist() == [
        18,
        75,
        165,
        5,
    ]


def test_point_source_ruptures_branch(nshm: NSHMDB) -> None:
    branch = branch_id(nshm, CRU_TAG_GEOLOGIC)
    ruptures = nshm.point_source_ruptures(branch_id=branch)
    mfds = nshm.mfds(branch_id=branch)
    assert ruptures["rate"].tolist() == pytest.approx(mfds["rate"].tolist())
    assert ruptures["rate"].sum() != pytest.approx(
        nshm.point_source_ruptures("crustal")["rate"].sum()
    )
    with pytest.raises(ValueError, match="component or a branch_id"):
        nshm.point_source_ruptures()
    with pytest.raises(ValueError, match="not a slab branch"):
        nshm.point_source_ruptures("slab", branch_id=branch)
    with pytest.raises(KeyError):
        nshm.point_source_ruptures(branch_id=999)


def test_point_source_ruptures_too_many_planes(db_path: Path) -> None:
    edit_db(
        db_path,
        *(
            f"INSERT INTO nodal_plane VALUES ({CRU + 1}, {i}, 80, 100, 0.1)"
            for i in range(9)
        ),
    )
    with NSHMDB(db_path) as nshm, pytest.raises(ValueError, match="10 or more"):
        nshm.point_source_ruptures("crustal")
    with NSHMDB(db_path) as nshm:
        assert not nshm.point_source_ruptures("crustal", point_source_id=CRU + 2).empty


def test_point_source_ruptures_too_many_depths(db_path: Path) -> None:
    edit_db(
        db_path,
        *(
            f"INSERT INTO hypocentre_depth VALUES ({CRU + 2}, {i + 10}, 0.1)"
            for i in range(9)
        ),
    )
    with NSHMDB(db_path) as nshm, pytest.raises(ValueError, match="10 or more"):
        nshm.point_source_ruptures("crustal")


def test_point_source_ruptures_magnitude_not_in_hundredths(db_path: Path) -> None:
    edit_db(db_path, "UPDATE mfd_bin SET magnitude = 5.005 WHERE magnitude = 5.2")
    with NSHMDB(db_path) as nshm, pytest.raises(ValueError, match="hundredths"):
        nshm.point_source_ruptures("crustal")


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
