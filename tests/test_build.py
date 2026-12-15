import io
import json
import sqlite3
import zipfile
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from nshmdb.builder import build, logic_tree, point_sources, weka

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
    deformation_model: str = "GEOD",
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
                "ParentID": (10, 10, 11)[i],
                "ParentName": f"fault {(10, 10, 11)[i]}",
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
            "ruptures/logic_tree_branch.json": json.dumps(
                {
                    "values": [
                        {
                            "level": {"name": "NZSHM22_DeformationModel"},
                            "value": {"name": deformation_model},
                        }
                    ]
                }
            ),
            "solution/rates.csv": "Rupture Index,Annual Rate\n"
            + "".join(f"{i},{r}\n" for i, r in enumerate(rates)),
        }
    )


INCREMENTAL = '<incrementalMFD minMag="5.0" binWidth="0.1"><occurRates>{}</occurRates></incrementalMFD>'
TRUNC_GR = (
    '<truncGutenbergRichterMFD aValue="2.5" bValue="1.06" minMag="6.6" maxMag="8.15"/>'
)
TOM = ' tom="NegativeBinomialTOM" alpha="1.0" mu="1e-4"'


def point_source(nshm_id: str, mfd: str, tom: str = "") -> str:
    return (
        f'<pointSource id="{nshm_id}" name="p" tectonicRegion="Active Shallow Crust"{tom}>'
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
    return nrml_zip(point_source(f"{prefix}000001", INCREMENTAL.format(rate)))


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
        # A different deformation model: different slip rates.
        "inv3": inversion_zip(
            [1e-3, 0, 0, 0], slip=(4.0, 5.0, 6.0), deformation_model="GEOL"
        ),
        "hik1": inversion_zip(simple_rates),
        # The same tag deformation model name, but a different deformation model in the file.
        "hik2": inversion_zip(
            simple_rates, slip=(7.0, 8.0, 9.0), deformation_model="HIK_B"
        ),
        "puy1": inversion_zip(simple_rates),
        "puy2": inversion_zip(simple_rates),
        "nrmlA": nrml_zip(
            point_source("cru000001", INCREMENTAL.format("1e-3 0 5e-4"), TOM),
            point_source("cru000002", INCREMENTAL.format("1e-4")),
        ),
        "nrmlB": nrml_zip(
            point_source("cru000001", INCREMENTAL.format("2e-3 0 1e-3"), TOM),
            point_source("cru000002", INCREMENTAL.format("2e-4")),
        ),
        "hikN1": simple_nrml("hik"),
        "hikN2": simple_nrml("hik", "2e-3"),
        "puyN1": simple_nrml("puy"),
        "puyN2": simple_nrml("puy", "2e-3"),
        "slabN": nrml_zip(point_source("slab000001", TRUNC_GR)),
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
    bins = point_sources.truncated_gr_bins(2.5, 1.06, *limits)
    assert len(bins) == count
    assert bins[0][0] == pytest.approx(first)
    assert bins[-1][0] == pytest.approx(last)
    assert bins[0][1] == pytest.approx(
        10 ** (2.5 - 1.06 * limits[0]) - 10 ** (2.5 - 1.06 * (limits[0] + 0.1))
    )


def test_build_ruptures(db: sqlite3.Connection) -> None:
    # Rupture 1 has a zero rate in all branches, rupture 2 has a rate in inv2 only.
    crustal = "SELECT nshm_id FROM rupture WHERE component_id = (SELECT component_id FROM component WHERE name = 'crustal')"
    assert [r[0] for r in db.execute(crustal + " ORDER BY nshm_id")] == [0, 2, 3]
    assert (
        db.execute("SELECT COUNT(*) FROM rupture_rate WHERE rate <= 0").fetchone()[0]
        == 0
    )
    # inv1: ruptures 0, 3. inv2: ruptures 0, 2. inv3: rupture 0.
    assert db.execute(
        "SELECT r.nshm_id FROM rupture_rate rr JOIN rupture r USING (rupture_id) "
        "JOIN fault_rate_set f USING (fault_rate_set_id) WHERE f.toshi_id = 'inv2' ORDER BY 1"
    ).fetchall() == [(0,), (2,)]
    assert db.execute(
        "SELECT COUNT(*) FROM rupture_rate JOIN fault_rate_set USING (fault_rate_set_id) WHERE toshi_id LIKE 'inv%'"
    ).fetchone() == (5,)
    # m^2 to km^2 and m to km.
    assert db.execute(
        "SELECT magnitude, rake, area, length FROM rupture WHERE nshm_id = 3 AND component_id = 1"
    ).fetchone() == pytest.approx((7.3, 93.0, 5.0, 6.0))


def test_build_hikurangi_rake(db: sqlite3.Connection) -> None:
    # The hikurangi rakes are 90, in place of the file rakes. Crustal keeps the file rakes.
    def rakes(component: str) -> list[tuple]:
        return db.execute(
            "SELECT DISTINCT rake FROM rupture JOIN component USING (component_id) "
            "WHERE component.name = ? UNION SELECT DISTINCT rake FROM fault_section "
            "JOIN fault USING (fault_id) JOIN component USING (component_id) "
            "WHERE component.name = ? ORDER BY 1",
            (component, component),
        ).fetchall()

    assert rakes("hikurangi") == [(90.0,)]
    assert rakes("crustal") == [(90.0,), (92.0,), (93.0,)]


def test_build_rupture_sections(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT r.nshm_id, fs.nshm_id FROM rupture_section rs JOIN rupture r USING (rupture_id) "
        "JOIN fault_section fs USING (fault_section_id) WHERE r.component_id = 1 "
        "ORDER BY r.nshm_id, rs.position"
    ).fetchall()
    assert rows == [(0, 1), (0, 0), (2, 2), (2, 0), (2, 1), (3, 0)]
    assert (
        db.execute("SELECT COUNT(*) FROM fault").fetchone()[0] == 6
    )  # 2 faults in each of 3 components


def test_build_slip_rates(db: sqlite3.Connection) -> None:
    # Two crustal deformation models, 3 sections each. The two geodetic branches share one.
    assert db.execute(
        "SELECT name FROM deformation_model WHERE component_id = 1 ORDER BY name"
    ).fetchall() == [
        ("geodetic",),
        ("geologic",),
    ]
    assert (
        db.execute(
            "SELECT COUNT(*) FROM slip_rate JOIN deformation_model USING (deformation_model_id) WHERE component_id = 1"
        ).fetchone()[0]
        == 6
    )
    assert db.execute(
        "SELECT d.name, slip_rate FROM slip_rate JOIN deformation_model d USING (deformation_model_id) "
        "JOIN fault_section USING (fault_section_id) WHERE d.component_id = 1 AND fault_section.nshm_id = 0 ORDER BY 1"
    ).fetchall() == [("geodetic", 1.0), ("geologic", 4.0)]
    assert (
        db.execute("SELECT COUNT(*) FROM slip_rate").fetchone()[0] == 15
    )  # crustal 2, hikurangi 2, puysegur 1 deformation models


def test_build_point_sources(db: sqlite3.Connection) -> None:
    # Branches 1 and 2 share nrmlA.
    assert db.execute(
        "SELECT COUNT(*), COUNT(DISTINCT point_source_rate_set_id) FROM branch WHERE component_id = 1"
    ).fetchone() == (3, 2)
    assert (
        db.execute(
            "SELECT COUNT(*) FROM point_source_rate_set WHERE toshi_id = 'nrmlA'"
        ).fetchone()[0]
        == 1
    )
    # The zero bin (5.1) is not stored.
    assert db.execute(
        "SELECT m.magnitude FROM mfd_bin m JOIN point_source_rate_set USING (point_source_rate_set_id) "
        "JOIN point_source USING (point_source_id) WHERE toshi_id = 'nrmlA' AND nshm_id = 'cru000001' ORDER BY 1"
    ).fetchall() == [(5.0,), (5.2,)]
    assert db.execute("SELECT COUNT(*) FROM mfd_bin WHERE rate <= 0").fetchone()[0] == 0
    # Only the source with a tom has an occurrence row, in each of the two rate sets.
    assert db.execute(
        "SELECT nshm_id, COUNT(*) FROM negative_binomial_occurrence JOIN point_source USING (point_source_id) GROUP BY 1"
    ).fetchall() == [("cru000001", 2)]
    assert db.execute(
        "SELECT dispersion, mean_rate FROM negative_binomial_occurrence"
    ).fetchone() == (1.0, 1e-4)
    # The slab Gutenberg-Richter MFD is binned.
    assert db.execute(
        "SELECT COUNT(*) FROM mfd_bin JOIN point_source USING (point_source_id) WHERE nshm_id = 'slab000001'"
    ).fetchone() == (16,)


def test_build_branch_columns(db: sqlite3.Connection) -> None:
    columns = (
        "time_dependent, b_value, m5_rate, scaling_constant, rate_scaling, slab_rate_model, slab_depth_surfaces, "
        "deformation_model_id IS NULL, fault_rate_set_id IS NULL"
    )

    def row(tag: str) -> tuple:
        return db.execute(
            f"SELECT {columns} FROM branch WHERE nshm_tag = ?", (tag,)
        ).fetchone()

    assert row(CRU_TAG) == (0, 0.823, 2.7, 4.2, 0.66, None, None, 0, 0)
    assert row(CRU_TAG_TD)[0] == 1
    assert row("[dmTL, bN[0.95, 16.5], C4.0, s0.42]") == (
        None,
        0.95,
        16.5,
        4.0,
        0.42,
        None,
        None,
        0,
        0,
    )
    assert row("[runiform, d1]") == (None, None, None, None, None, "uniform", 1, 1, 1)
    assert db.execute(
        "SELECT rupture_set_toshi_id FROM component ORDER BY component_id"
    ).fetchall() == [
        ("rs_cru",),
        ("rs_hik",),
        ("rs_puy",),
        (None,),
    ]


def test_build_coupled_branches(db: sqlite3.Connection) -> None:
    pairs = db.execute(
        "SELECT p.rate_scaling, s.rate_scaling FROM coupled_branch c "
        "JOIN branch p ON p.branch_id = c.primary_branch_id JOIN branch s ON s.branch_id = c.secondary_branch_id "
        "ORDER BY 1"
    ).fetchall()
    assert pairs == [(0.42, 0.28), (1.0, 1.0)]


def test_build_path_weights_sum_to_one(db: sqlite3.Connection) -> None:
    path_query = """
        SELECT cru.weight * hik.weight * slab.weight AS weight
        FROM branch cru
        JOIN component ccru ON ccru.component_id = cru.component_id AND ccru.name = 'crustal'
        CROSS JOIN coupled_branch cb
        JOIN branch hik ON hik.branch_id = cb.primary_branch_id
        CROSS JOIN branch slab
        JOIN component cslab ON cslab.component_id = slab.component_id AND cslab.name = 'slab'
    """
    weights = [w for (w,) in db.execute(path_query)]
    assert len(weights) == 3 * 2
    assert sum(weights) == pytest.approx(1.0)


def test_build_metadata(db: sqlite3.Connection) -> None:
    metadata = dict(db.execute("SELECT key, value FROM metadata"))
    assert set(metadata) == {
        "nshm_version",
        "nshmdb_version",
        "built_at",
        "mfd_bin_width",
    }
    assert metadata["nshm_version"] == "1.0.4"
    assert float(metadata["mfd_bin_width"]) == 0.1


def test_geometry_mismatch_removes_db(run_build: Callable, tmp_path: Path) -> None:
    file_map = files()
    file_map["inv2"] = inversion_zip(
        [1e-3, 0, 5e-4, 0], properties=PROPERTIES.replace("7.0", "7.5")
    )
    with pytest.raises(ValueError, match="Fault geometry differs"):
        run_build(file_map, [crustal_set()])
    assert not (tmp_path / "nshm.db").exists()


def test_slip_rate_mismatch_in_deformation_model(run_build: Callable) -> None:
    file_map = files()
    file_map["inv2"] = inversion_zip([1e-3, 0, 5e-4, 0], slip=(9.0, 2.0, 3.0))
    with pytest.raises(ValueError, match="Slip rates of deformation model GEOD differ"):
        run_build(file_map, [crustal_set()])


def test_deformation_model_from_file(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT d.nshm_id, d.name, COUNT(*) FROM deformation_model d "
        "JOIN component c USING (component_id) JOIN slip_rate USING (deformation_model_id) "
        "WHERE c.name = 'hikurangi' GROUP BY d.deformation_model_id ORDER BY d.nshm_id"
    ).fetchall()
    assert [(nshm_id, count) for nshm_id, _, count in rows] == [
        ("GEOD", 3),
        ("HIK_B", 3),
    ]
    assert len({name for _, name, _ in rows}) == 1


@pytest.mark.parametrize(
    ("source", "message"),
    [
        (point_source("p1", "<otherMFD/>"), "has no known MFD"),
        (
            point_source("p1", INCREMENTAL.format("1e-3"), ' tom="PoissonTOM"'),
            "unknown occurrence model PoissonTOM",
        ),
    ],
)
def test_read_point_sources_unknown(source: str, message: str) -> None:
    with zipfile.ZipFile(io.BytesIO(nrml_zip(source))) as archive:
        nrml = archive.read("source_model.xml")
    with pytest.raises(ValueError, match=message):
        list(point_sources.read_point_sources(nrml))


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
