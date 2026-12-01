from collections.abc import Callable
from types import SimpleNamespace

import pytest
from test_build import branch_sets, files, run_build  # noqa: F401

pytest.importorskip("panel")
pytest.importorskip("pydeck")

from nshmdb.explorer.app import Data, Explorer  # noqa: E402
from nshmdb.nshmdb import NSHMDB  # noqa: E402


@pytest.fixture
def explorer(run_build: Callable) -> Explorer:  # noqa: F811
    return Explorer(Data(run_build(files(), branch_sets())))


def test_participation_rate(explorer: Explorer) -> None:
    assert set(explorer.layer_data) == {"crustal_faults", "subduction_faults"}
    with NSHMDB(explorer.data.db_path) as db:
        ruptures = db.ruptures("crustal").set_index("nshm_id")["rate"]
        section_ruptures = [
            row[0]
            for row in db.connection.execute(
                """SELECT rupture.nshm_id FROM rupture_section
                JOIN rupture USING (rupture_id)
                JOIN fault_section USING (fault_section_id)
                WHERE fault_section.nshm_id = 0 AND rupture.component_id =
                    (SELECT component_id FROM component WHERE name = 'crustal')"""
            )
        ]
    expected = ruptures.loc[section_ruptures].sum()
    assert expected > 0
    assert explorer.layer_data["crustal_faults"]["label"][0] == (
        f"Participation rate {expected:.2e} /yr"
    )


def test_click_show_and_branch(explorer: Explorer) -> None:
    explorer.on_click(
        SimpleNamespace(
            new={"layer": "crustal_faults", "index": 0, "coordinate": [0, 0]}
        )
    )
    assert explorer.selected == ("section", "crustal", 0)
    explorer.select_rupture("crustal", 2)
    assert explorer.rupture == ("crustal", 2)
    assert explorer.tabs.active == 2
    branches = explorer.data.branches
    branch_id = int(
        branches.loc[branches["component"] == "crustal", "branch_id"].iloc[0]
    )
    explorer.branch["crustal"].value = branch_id
    assert explorer.rupture_detail.objects[0].object == "## crustal rupture 2"


def test_site_query_and_click(explorer: Explorer) -> None:
    # Section 0 and 1 are 9.6 and 6.1 km from the site, section 2 is 60 km away.
    explorer.distance.value = 5
    assert explorer.site.objects[2][0][1].value.empty
    explorer.distance.value = 10
    table = explorer.site.objects[2][0][1].value
    assert len(table) == 7
    assert set(table["component"]) == {"crustal", "hikurangi", "puysegur"}
    explorer.on_site_click(SimpleNamespace(new={"coordinate": [170.0, -40.0]}))
    assert (explorer.lon.value, explorer.lat.value) == (170.0, -40.0)
