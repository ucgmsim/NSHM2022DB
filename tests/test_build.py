import io
import json
import sqlite3
import zipfile
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from nshmdb import constants, ids
from nshmdb.builder import build, ds_sources, logic_tree, weka

# Fixture builders


def zip_bytes(files: dict[str, str]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return buffer.getvalue()


PROPERTIES = (
    "Rupture Index,Magnitude,Average Rake (degrees),Area (m^2),Length (m)\n"
    "0,7.0,90.0,2000000,3000\n"
    "1,7.1,91.0,3000000,4000\n"
    "2,7.2,92.0,4000000,5000\n"
    "3,7.3,93.0,5000000,6000\n"
)
# Rows are shorter than the header, and the section order is not ascending.
INDICES = "Rupture Index,Num Sections,# 1,# 2,# 3\n0,2,1,0\n1,1,2\n2,3,2,0,1\n3,1,0\n"


def inversion_zip(
    rates: list[float],
    slip: tuple[float, ...] = (1.0, 2.0, 3.0),
    properties: str = PROPERTIES,
    parents: tuple[int, int, int] = (10, 10, 11),
) -> bytes:
    """Three fault sections (two faults) and four ruptures."""
    features = [
        {
            "type": "Feature",
            "geometry": {
                "type": "LineString",
                "coordinates": [
                    [172.0 + 0.5 * i, -43.0 - 0.5 * i],
                    [172.5 + 0.5 * i, -43.5 - 0.5 * i],
                ],
            },
            "properties": {
                "FaultID": i,
                "FaultName": f"section {i}",
                "DipDeg": 60.0,
                "Rake": 90.0,
                "LowDepth": 15.0,
                "UpDepth": 0.0,
                "DipDir": 100.0,
                "AseismicSlipFactor": 0.0,
                "CouplingCoeff": 1.0,
                "SlipRate": slip[i],
                "SlipRateStdDev": 0.1,
                "ParentID": parents[i],
                "ParentName": f"fault {parents[i]}",
            },
        }
        for i in range(3)
    ]
    return zip_bytes(
        {
            "ruptures/fault_sections.geojson": json.dumps(
                {"type": "FeatureCollection", "features": features}
            ),
            "ruptures/properties.csv": properties,
            "ruptures/indices.csv": INDICES,
            "solution/rates.csv": "Rupture Index,Annual Rate\n"
            + "".join(f"{i},{r}\n" for i, r in enumerate(rates)),
        }
    )


INCREMENTAL = '<incrementalMFD minMag="5.0" binWidth="0.1"><occurRates>{}</occurRates></incrementalMFD>'
TRUNC_GR = (
    '<truncGutenbergRichterMFD aValue="2.5" bValue="1.06" minMag="6.6" maxMag="8.15"/>'
)
TOM = ' tom="NegativeBinomialTOM" alpha="1.0" mu="1e-4"'


def ds_source(source_id: str, mfd: str, tom: str = "") -> str:
    return (
        f'<pointSource id="{source_id}" name="p" tectonicRegion="Active Shallow Crust"{tom}>'
        "<pointGeometry><gml:Point><gml:pos>172.0 -43.0</gml:pos></gml:Point>"
        "<upperSeismoDepth>0.0</upperSeismoDepth><lowerSeismoDepth>40.0</lowerSeismoDepth></pointGeometry>"
        '<hypoDepthDist><hypoDepth probability="1.0" depth="5"/></hypoDepthDist>'
        "<magScaleRel>PointMSR</magScaleRel><ruptAspectRatio>1.0</ruptAspectRatio>"
        f"{mfd}"
        '<nodalPlaneDist><nodalPlane probability="1.0" strike="18" dip="75" rake="165"/></nodalPlaneDist>'
        "</pointSource>"
    )


def nrml_zip(*sources: str) -> bytes:
    xml = (
        '<nrml xmlns:gml="http://www.opengis.net/gml" xmlns="http://openquake.org/xmlns/nrml/0.4">'
        f'<sourceModel name="x">{"".join(sources)}</sourceModel></nrml>'
    )
    return zip_bytes({"source_model.xml": xml})


def simple_nrml(prefix: str, rate: str = "1e-3") -> bytes:
    return nrml_zip(ds_source(f"{prefix}000001", INCREMENTAL.format(rate)))


def branch(
    tag: str,
    weight: float,
    inversion_id: str | None,
    nrml_id: str,
    rupture_set_id: str | None,
) -> dict:
    sources: list[dict] = [
        {"__typename": "BranchDistributedSource", "nrml_id": nrml_id}
    ]
    if inversion_id:
        sources.append(
            {
                "__typename": "BranchInversionSource",
                "inversion_id": inversion_id,
                "rupture_set_id": rupture_set_id,
            }
        )
    return {"tag": tag, "weight": weight, "sources": sources}


CRU_TAG = "[dmgeodetic, tdFalse, bN[0.823, 2.7], C4.2, s0.66]"
CRU_TAG_TD = "[dmgeodetic, tdTrue, bN[0.823, 2.7], C4.2, s0.66]"
CRU_TAG_GEOLOGIC = "[dmgeologic, tdFalse, bN[0.823, 2.7], C4.2, s1.0]"


def crustal_set():
    return {
        "short_name": "CRU",
        "branches": [
            branch(CRU_TAG, 0.5, "inv1", "nrmlA", "rs_cru"),
            branch(CRU_TAG_TD, 0.3, "inv2", "nrmlA", "rs_cru"),
            branch(CRU_TAG_GEOLOGIC, 0.2, "inv3", "nrmlB", "rs_cru"),
        ],
    }


def branch_sets():
    return [
        crustal_set(),
        {
            "short_name": "HIK",
            "branches": [
                branch(
                    "[dmTL, bN[0.95, 16.5], C4.0, s0.42]",
                    0.6,
                    "hik1",
                    "hikN1",
                    "rs_hik",
                ),
                branch(
                    "[dmTL, bN[0.95, 16.5], C4.0, s1.0]", 0.4, "hik2", "hikN2", "rs_hik"
                ),
            ],
        },
        {
            "short_name": "PUY",
            "branches": [
                # Listed in the opposite order to HIK: the coupling is by rank, not by position.
                branch(
                    "[dm0.7, bN[0.902, 4.6], C4.0, s1.0]",
                    0.5,
                    "puy2",
                    "puyN2",
                    "rs_puy",
                ),
                branch(
                    "[dm0.7, bN[0.902, 4.6], C4.0, s0.28]",
                    0.5,
                    "puy1",
                    "puyN1",
                    "rs_puy",
                ),
            ],
        },
        {
            "short_name": "SLAB",
            "branches": [branch("[runiform, d1]", 1.0, None, "slabN", None)],
        },
    ]


def files():
    """Toshi ID to file content. Rupture 1 has no rate anywhere, rupture 2 only in inv2."""
    simple_rates = [1e-3, 0, 0, 2e-3]
    return {
        "inv1": inversion_zip([1e-3, 0, 0, 2e-3]),
        "inv2": inversion_zip([1e-3, 0, 5e-4, 0]),
        # A different deformation model: different slip rates, same geometry.
        "inv3": inversion_zip([1e-3, 0, 0, 0], slip=(4.0, 5.0, 6.0)),
        "hik1": inversion_zip(simple_rates),
        "hik2": inversion_zip(simple_rates, slip=(7.0, 8.0, 9.0)),
        "puy1": inversion_zip(simple_rates),
        "puy2": inversion_zip(simple_rates),
        "nrmlA": nrml_zip(
            ds_source("cru000001", INCREMENTAL.format("1e-3 0 5e-4"), TOM),
            ds_source("cru000002", INCREMENTAL.format("1e-4")),
        ),
        "nrmlB": nrml_zip(
            ds_source("cru000001", INCREMENTAL.format("2e-3 0 1e-3"), TOM),
            ds_source("cru000002", INCREMENTAL.format("2e-4")),
        ),
        "hikN1": simple_nrml("hik"),
        "hikN2": simple_nrml("hik", "2e-3"),
        "puyN1": simple_nrml("puy"),
        "puyN2": simple_nrml("puy", "2e-3"),
        "slabN": nrml_zip(ds_source("sla000001", TRUNC_GR)),
    }


@pytest.fixture
def run_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Callable:
    """Build with the given files and branch sets (None: from the API). Returns the database path."""

    def run(file_map: dict[str, bytes], sets: list[dict] | None) -> Path:
        monkeypatch.setattr(
            weka, "download", lambda api_key, toshi_id, cache_dir: file_map[toshi_id]
        )
        db_path = tmp_path / "nshm.db"
        build("key", "1.0.4", db_path, branch_sets=sets)
        return db_path

    return run


@pytest.fixture
def db(run_build: Callable) -> Iterator[sqlite3.Connection]:
    with closing(sqlite3.connect(run_build(files(), branch_sets()))) as connection:
        yield connection


# Tests


def test_parse_tag() -> None:
    assert logic_tree.parse_tag(CRU_TAG) == {
        "deformation_model": "geodetic",
        "time_dependent": 0,
        "b_value": 0.823,
        "m5_rate": 2.7,
        "scaling_constant": 4.2,
        "rate_scaling": 0.66,
    }
    assert logic_tree.parse_tag("[dm0.7, bN[0.902, 4.6], C4.0, s0.28]") == {
        "deformation_model": "0.7",
        "b_value": 0.902,
        "m5_rate": 4.6,
        "scaling_constant": 4.0,
        "rate_scaling": 0.28,
    }
    assert logic_tree.parse_tag("[runiform, d1]") == {
        "slab_rate_model": "uniform",
        "slab_depth_surfaces": 1,
    }


def test_parse_tag_unknown_token() -> None:
    with pytest.raises(ValueError, match="Unknown branch tag token"):
        logic_tree.parse_tag("[dmTL, xyz1]")


@pytest.mark.parametrize(
    ("limits", "count", "first", "last"),
    [((6.6, 8.15), 16, 6.65, 8.15), ((5.0, 6.5), 15, 5.05, 6.45)],
)
def test_truncated_gr_bins(
    limits: tuple[float, float], count: int, first: float, last: float
) -> None:
    bins = ds_sources.truncated_gr_bins(2.5, 1.06, *limits)
    assert len(bins) == count
    assert bins[0][0] == pytest.approx(first)
    assert bins[-1][0] == pytest.approx(last)
    assert bins[0][1] == pytest.approx(
        10 ** (2.5 - 1.06 * limits[0]) - 10 ** (2.5 - 1.06 * (limits[0] + 0.1))
    )


def test_build_ruptures(db: sqlite3.Connection) -> None:
    # Rupture 1 has a zero rate in all branches, rupture 2 has a rate in inv2 only.
    crustal = "SELECT nshm_rupture_index FROM fault_rupture WHERE component_id = (SELECT component_id FROM component WHERE name = 'crustal')"
    assert [r[0] for r in db.execute(crustal + " ORDER BY nshm_rupture_index")] == [
        0,
        2,
        3,
    ]
    assert (
        db.execute(
            "SELECT COUNT(*) FROM fault_rupture_rate WHERE rate <= 0"
        ).fetchone()[0]
        == 0
    )
    # inv1: ruptures 0, 3. inv2: ruptures 0, 2. inv3: rupture 0.
    assert db.execute(
        "SELECT r.nshm_rupture_index FROM fault_rupture_rate rr JOIN fault_rupture r USING (fault_rupture_id) "
        "JOIN branch b USING (branch_id) WHERE b.nshm_tag = ? ORDER BY 1",
        (CRU_TAG_TD,),
    ).fetchall() == [(0,), (2,)]
    assert db.execute(
        "SELECT COUNT(*) FROM fault_rupture_rate JOIN branch USING (branch_id) WHERE component_id = 1"
    ).fetchone() == (5,)
    # m^2 to km^2 and m to km.
    assert db.execute(
        "SELECT magnitude, rake, area, length FROM fault_rupture WHERE nshm_rupture_index = 3 AND component_id = 1"
    ).fetchone() == pytest.approx((7.3, 93.0, 5.0, 6.0))


def test_build_hikurangi_rake(db: sqlite3.Connection) -> None:
    # The hikurangi rakes are 90, in place of the file rakes. Crustal keeps the file rakes.
    def rakes(component: str) -> list[tuple]:
        return db.execute(
            "SELECT DISTINCT rake FROM fault_rupture JOIN component USING (component_id) "
            "WHERE component.name = ? UNION SELECT DISTINCT rake FROM fault_section "
            "JOIN fault USING (fault_id) JOIN component USING (component_id) "
            "WHERE component.name = ? ORDER BY 1",
            (component, component),
        ).fetchall()

    assert rakes("hikurangi") == [(90.0,)]
    assert rakes("crustal") == [(90.0,), (92.0,), (93.0,)]


def test_build_rupture_sections(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT r.nshm_rupture_index, fs.nshm_fault_id FROM fault_rupture_section rs JOIN fault_rupture r USING (fault_rupture_id) "
        "JOIN fault_section fs USING (fault_section_id) WHERE r.component_id = 1 "
        "ORDER BY r.nshm_rupture_index, rs.position"
    ).fetchall()
    assert rows == [(0, 1), (0, 0), (2, 2), (2, 0), (2, 1), (3, 0)]
    assert (
        db.execute("SELECT COUNT(*) FROM fault").fetchone()[0] == 6
    )  # 2 faults in each of 3 components


def test_build_ds_sources(db: sqlite3.Connection) -> None:
    # Branches 1 and 2 share nrmlA.
    assert db.execute(
        "SELECT COUNT(*), COUNT(DISTINCT ds_rate_set_id) FROM branch WHERE component_id = 1"
    ).fetchone() == (3, 2)
    # The zero bin (5.1) is not stored.
    assert db.execute(
        "SELECT m.magnitude FROM ds_mfd_bin m JOIN ds_source USING (ds_source_id) "
        "WHERE m.ds_rate_set_id = (SELECT ds_rate_set_id FROM branch WHERE nshm_tag = ?) AND nshm_source_id = 'cru000001' ORDER BY 1",
        (CRU_TAG,),
    ).fetchall() == [(5.0,), (5.2,)]
    assert (
        db.execute("SELECT COUNT(*) FROM ds_mfd_bin WHERE rate <= 0").fetchone()[0] == 0
    )
    # Only the source with a tom has a dispersion. The others are Poisson.
    assert db.execute(
        "SELECT nshm_source_id, dispersion FROM ds_source WHERE component_id = 1 ORDER BY 1"
    ).fetchall() == [("cru000001", 1.0), ("cru000002", None)]
    assert db.execute(
        "SELECT COUNT(*) FROM ds_source WHERE component_id != 1 AND dispersion IS NOT NULL"
    ).fetchone() == (0,)
    # The rate set keys are unique across components.
    assert (
        db.execute("SELECT COUNT(DISTINCT ds_rate_set_id) FROM branch").fetchone()
        == db.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT ds_rate_set_id, component_id FROM branch)"
        ).fetchone()
    )
    # The slab Gutenberg-Richter MFD is binned.
    assert db.execute(
        "SELECT COUNT(*) FROM ds_mfd_bin JOIN ds_source USING (ds_source_id) WHERE nshm_source_id = 'sla000001'"
    ).fetchone() == (16,)


def test_build_branch_columns(db: sqlite3.Connection) -> None:
    columns = (
        "time_dependent, b_value, m5_rate, scaling_constant, rate_scaling, slab_rate_model, slab_depth_surfaces, "
        "deformation_model"
    )

    def row(tag: str) -> tuple:
        return db.execute(
            f"SELECT {columns} FROM branch WHERE nshm_tag = ?", (tag,)
        ).fetchone()

    assert row(CRU_TAG) == (0, 0.823, 2.7, 4.2, 0.66, None, None, "geodetic")
    assert row(CRU_TAG_TD)[0] == 1
    assert row("[dmTL, bN[0.95, 16.5], C4.0, s0.42]") == (
        None,
        0.95,
        16.5,
        4.0,
        0.42,
        None,
        None,
        "TL",
    )
    assert row("[runiform, d1]") == (None, None, None, None, None, "uniform", 1, None)


def test_build_coupled_branches(db: sqlite3.Connection) -> None:
    pairs = db.execute(
        "SELECT p.rate_scaling, s.rate_scaling FROM branch p "
        "JOIN branch s ON s.branch_id = p.coupled_branch_id ORDER BY 1"
    ).fetchall()
    assert pairs == [(0.42, 0.28), (1.0, 1.0)]
    components = db.execute(
        "SELECT name FROM branch JOIN component USING (component_id) WHERE coupled_branch_id IS NOT NULL"
    ).fetchall()
    assert components == [("hikurangi",)] * 2


def test_build_path_weights_sum_to_one(db: sqlite3.Connection) -> None:
    weights = [w for (w,) in db.execute("SELECT weight FROM logic_tree_path")]
    assert len(weights) == 3 * 2
    assert sum(weights) == pytest.approx(1.0)


def test_build_metadata(db: sqlite3.Connection) -> None:
    metadata = dict(db.execute("SELECT key, value FROM metadata"))
    assert set(metadata) == {
        "nshm_version",
        "schema_version",
        "nshmdb_version",
        "built_at",
        "mfd_bin_width",
    }
    assert metadata["nshm_version"] == "1.0.4"
    assert float(metadata["mfd_bin_width"]) == 0.1
    assert metadata["schema_version"] == str(constants.SCHEMA_VERSION)


def test_geometry_mismatch_removes_db(run_build: Callable, tmp_path: Path) -> None:
    file_map = files()
    file_map["inv2"] = inversion_zip(
        [1e-3, 0, 5e-4, 0], properties=PROPERTIES.replace("7.0", "7.5")
    )
    with pytest.raises(ValueError, match="Fault geometry differs"):
        run_build(file_map, [crustal_set()])
    assert not (tmp_path / "nshm.db").exists()


def test_dispersion_mismatch_raises(db: sqlite3.Connection) -> None:
    db.execute("INSERT INTO component VALUES (9, 'x', 'x')")
    files = (
        (name, i, nrml_zip(ds_source("cru000001", INCREMENTAL.format("1e-3"), tom)))
        for i, (name, tom) in enumerate((("a", TOM), ("b", "")))
    )
    with pytest.raises(ValueError, match="geometry differs in b"):
        ds_sources.insert_ds_sources(db, 9, files)


@pytest.mark.parametrize(
    ("source", "message"),
    [
        (ds_source("p1", "<otherMFD/>"), "has no known MFD"),
        (
            ds_source("p1", INCREMENTAL.format("1e-3"), ' tom="PoissonTOM"'),
            "unknown occurrence model PoissonTOM",
        ),
    ],
)
def test_read_ds_sources_unknown(source: str, message: str) -> None:
    with zipfile.ZipFile(io.BytesIO(nrml_zip(source))) as archive:
        nrml = archive.read("source_model.xml")
    with pytest.raises(ValueError, match=message):
        list(ds_sources.read_ds_sources(nrml))


def test_weights_must_sum_to_one(run_build: Callable) -> None:
    sets = [crustal_set()]
    sets[0]["branches"][0]["weight"] = 0.6
    with pytest.raises(ValueError, match="do not sum to 1"):
        run_build(files(), sets)


def response(**fields: object) -> SimpleNamespace:
    return SimpleNamespace(raise_for_status=lambda: None, **fields)


def test_download_uses_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def post(url: str, **kwargs: object) -> SimpleNamespace:
        calls.append(kwargs)
        return response(json=lambda: {"data": {"node": {"file_url": "u"}}})

    monkeypatch.setattr(weka.requests, "post", post)
    monkeypatch.setattr(
        weka.requests, "get", lambda url, timeout: response(content=b"zip")
    )
    assert weka.download("key", "File:1", tmp_path) == b"zip"
    assert weka.download("key", "File:1", tmp_path) == b"zip"
    assert len(calls) == 1
    assert calls[0]["headers"] == {"X-API-KEY": "key"}


def test_graphql_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        weka.requests,
        "post",
        lambda url, **kwargs: response(json=lambda: {"errors": ["bad"]}),
    )
    with pytest.raises(RuntimeError, match="Weka API error"):
        weka.graphql("key", "query")


def test_build_fetches_logic_tree(
    run_build: Callable, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        weka,
        "graphql",
        lambda api_key, query, **variables: {
            "get_model": {"source_logic_tree": {"branch_sets": branch_sets()}}
        },
    )
    run_build(files(), None)
    with pytest.raises(FileExistsError):
        run_build(files(), None)


# Ids


def test_component_ids(db: sqlite3.Connection) -> None:
    assert dict(db.execute("SELECT name, component_id FROM component")) == {
        "crustal": 1,
        "hikurangi": 2,
        "puysegur": 3,
        "slab": 4,
    }


def test_id_formulas(db: sqlite3.Connection) -> None:
    for table, number, block in (
        ("fault", "nshm_parent_id", constants.OBJECT_BLOCK),
        ("fault_rupture", "nshm_rupture_index", constants.OBJECT_BLOCK),
        (
            "ds_source",
            "CAST(substr(nshm_source_id, 4) AS INTEGER)",
            constants.OBJECT_BLOCK,
        ),
    ):
        assert db.execute(
            f"SELECT COUNT(*) FROM {table} WHERE {table}_id != component_id * {block} + {number}"
        ).fetchone() == (0,)
    # A fault section has no component_id: it follows from the fault.
    assert db.execute(
        "SELECT COUNT(*) FROM fault_section JOIN fault USING (fault_id) "
        f"WHERE fault_section_id != component_id * {constants.OBJECT_BLOCK} + fault_section.nshm_fault_id"
    ).fetchone() == (0,)
    assert db.execute(
        "SELECT fault_rupture_id, nshm_rupture_index FROM fault_rupture WHERE component_id = 1 AND nshm_rupture_index = 3"
    ).fetchone() == (1_000_003, 3)
    assert db.execute(
        "SELECT ds_source_id FROM ds_source WHERE nshm_source_id = 'sla000001'"
    ).fetchone() == (4_000_001,)


def test_branch_and_ds_rate_set_ids_follow_tag_rank(db: sqlite3.Connection) -> None:
    # Crustal tags sort as geodetic/tdFalse, geodetic/tdTrue, geologic.
    assert dict(
        db.execute(
            "SELECT nshm_tag, branch_id FROM branch WHERE component_id = 1",
        )
    ) == {CRU_TAG: 101, CRU_TAG_TD: 102, CRU_TAG_GEOLOGIC: 103}
    # Rate sets are ranked by their smallest tag: nrmlA (used by the first two branches), then nrmlB.
    assert dict(
        db.execute("SELECT nshm_tag, ds_rate_set_id FROM branch WHERE component_id = 1")
    ) == {CRU_TAG: 101, CRU_TAG_TD: 101, CRU_TAG_GEOLOGIC: 102}
    assert db.execute(
        "SELECT COUNT(*) FROM branch WHERE branch_id / 100 != component_id "
        "OR ds_rate_set_id / 100 != component_id"
    ).fetchone() == (0,)
    # The hikurangi tags sort as s0.42, s1.0 and the puysegur tags as s0.28, s1.0.
    assert db.execute(
        "SELECT branch_id, coupled_branch_id FROM branch WHERE component_id = 2 ORDER BY 1"
    ).fetchall() == [(201, 301), (202, 302)]


def id_columns(path: Path) -> dict[str, list[tuple]]:
    queries = {
        "branch": "SELECT nshm_tag, branch_id, ds_rate_set_id, coupled_branch_id FROM branch",
        "fault": "SELECT component_id, nshm_parent_id, fault_id FROM fault",
        "fault_section": "SELECT fault_id, nshm_fault_id, fault_section_id FROM fault_section",
        "fault_rupture": "SELECT component_id, nshm_rupture_index, fault_rupture_id FROM fault_rupture",
        "ds_source": "SELECT component_id, nshm_source_id, ds_source_id FROM ds_source",
        "fault_rupture_rate": "SELECT branch_id, fault_rupture_id FROM fault_rupture_rate",
        "ds_mfd_bin": "SELECT ds_rate_set_id, ds_source_id, magnitude FROM ds_mfd_bin",
    }
    with closing(sqlite3.connect(path)) as connection:
        return {
            name: sorted(connection.execute(sql).fetchall(), key=repr)
            for name, sql in queries.items()
        }


def test_ids_do_not_depend_on_input_order(run_build: Callable) -> None:
    path = run_build(files(), branch_sets())
    expected = id_columns(path)
    path.unlink()
    # Reverse the component order and the branch order in each component.
    reversed_sets = [
        {**s, "branches": s["branches"][::-1]} for s in branch_sets()[::-1]
    ]
    path = run_build(files(), reversed_sets)
    assert id_columns(path) == expected


@pytest.mark.parametrize(
    ("function", "args"),
    [
        (ids.object_id, (1, -1, "x")),
        (ids.object_id, (1, constants.OBJECT_BLOCK, "x")),
        (ids.rank_id, (1, constants.RANK_BLOCK, "x")),
    ],
)
def test_id_out_of_range(function: Callable, args: tuple) -> None:
    with pytest.raises(ValueError, match="x"):
        function(*args)


def test_id_limits() -> None:
    assert ids.object_id(4, 999_999, "x") == 4_999_999
    assert ids.rank_id(4, 99, "x") == 499


def test_ds_rupture_id() -> None:
    result = ids.ds_rupture_id(
        pd.Series([1_000_001, 1_000_001]),
        pd.Series([5.05, 5.2]),
        pd.Series([1, 2]),
        pd.Series([2, 1]),
    )
    assert list(result) == [100_000_150_512, 100_000_152_021]
    assert result.dtype == np.int64


def test_split_ds_rupture_id() -> None:
    assert ids.split_ds_rupture_id(100_000_150_512) == (1_000_001, 505, 1, 2)
    ds_rupture_id = ids.ds_rupture_id(
        pd.Series([2_000_042]), pd.Series([7.95]), pd.Series([9]), pd.Series([3])
    ).iloc[0]
    assert ids.split_ds_rupture_id(ds_rupture_id) == (2_000_042, 795, 9, 3)


@pytest.mark.parametrize(
    ("magnitude", "plane_rank", "message"),
    [
        (5.0, 10, "10 or more"),
        (5.004, 1, "whole number of hundredths"),
    ],
)
def test_ds_rupture_id_out_of_range(
    magnitude: float, plane_rank: int, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        ids.ds_rupture_id(
            pd.Series([1_000_001]),
            pd.Series([magnitude]),
            pd.Series([plane_rank]),
            pd.Series([1]),
        )


@pytest.mark.parametrize("parent", [-1, 1_000_000])
def test_build_rejects_nshm_number_out_of_range(
    run_build: Callable, tmp_path: Path, parent: int
) -> None:
    file_map = files()
    file_map["inv1"] = inversion_zip([1e-3, 0, 0, 2e-3], parents=(parent, parent, 11))
    file_map["inv2"] = inversion_zip([1e-3, 0, 5e-4, 0], parents=(parent, parent, 11))
    file_map["inv3"] = inversion_zip([1e-3, 0, 0, 0], parents=(parent, parent, 11))
    with pytest.raises(ValueError, match="ParentID"):
        run_build(file_map, [crustal_set()])
    assert not (tmp_path / "nshm.db").exists()


def test_build_rejects_rank_of_100(run_build: Callable) -> None:
    tags = [f"[dm{i:03d}, tdFalse]" for i in range(100)]
    crustal = {
        "short_name": "CRU",
        "branches": [branch(tag, 0.01, "inv1", "nrmlA", "rs_cru") for tag in tags],
    }
    with pytest.raises(ValueError, match="Branch rank 100"):
        run_build(files(), [crustal])


@pytest.mark.parametrize("source_id", ["p1", "cru", "cru00001x", "12345678"])
def test_build_rejects_bad_ds_source_id(run_build: Callable, source_id: str) -> None:
    file_map = files()
    file_map["nrmlA"] = nrml_zip(ds_source(source_id, INCREMENTAL.format("1e-3")))
    with pytest.raises(ValueError, match="3-letter prefix"):
        run_build(file_map, [crustal_set()])


def test_build_rejects_ds_source_number_out_of_range(run_build: Callable) -> None:
    file_map = files()
    file_map["nrmlA"] = nrml_zip(ds_source("cru1000000", INCREMENTAL.format("1e-3")))
    with pytest.raises(ValueError, match="DS source number"):
        run_build(file_map, [crustal_set()])
