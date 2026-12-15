"""Insert the logic tree: the components, their branches and the coupled branches."""

import math
import re
import sqlite3
from typing import Any

from .. import constants
from . import fault_sources, point_sources

COMPONENTS = {
    "CRU": (constants.Component.crustal, "Active Shallow Crust"),
    "HIK": (constants.Component.hikurangi, "Subduction Interface"),
    "PUY": (constants.Component.puysegur, "Subduction Interface"),
    "SLAB": (constants.Component.slab, "Subduction Intraslab"),
}
"""Weka branch set short name: (component name, tectonic region type)."""

RAKES = {constants.Component.hikurangi: 90.0}
"""Component name to the rake of all its fault sections and ruptures. The NSHM
files give the hikurangi interface a rake of 0, but it is a thrust (rake 90)."""

TAG_TOKENS = {
    "dm": ("deformation_model", str),
    "td": ("time_dependent", lambda value: {"True": 1, "False": 0}[value]),
    "C": ("scaling_constant", float),
    "s": ("rate_scaling", float),
    "r": ("slab_rate_model", str),
    "d": ("slab_depth_surfaces", int),
}
"""NSHM tag token prefix: (branch column, conversion). `bN` is parsed separately."""


def parse_tag(tag: str) -> dict[str, Any]:
    """Parse an NSHM branch tag into branch columns.

    Parameters
    ----------
    tag : str
        The tag, e.g. ``[dmgeodetic, tdFalse, bN[0.823, 2.7], C4.2, s0.66]``.

    Returns
    -------
    dict[str, Any]
        Branch column name to value.

    Raises
    ------
    ValueError
        If the tag has a token that is not known.
    """
    parameters: dict[str, Any] = {}
    if match := re.search(r"bN\[([\d.]+),\s*([\d.]+)\]", tag):
        parameters["b_value"], parameters["m5_rate"] = map(float, match.groups())
        tag = tag.replace(match[0], "")
    for token in filter(None, (t.strip() for t in tag.strip("[]").split(","))):
        prefix = next((p for p in TAG_TOKENS if token.startswith(p)), None)
        if prefix is None:
            raise ValueError(f"Unknown branch tag token {token!r}")
        name, convert = TAG_TOKENS[prefix]
        parameters[name] = convert(token.removeprefix(prefix))
    return parameters


def insert_component(
    db: sqlite3.Connection,
    branch_set: dict[str, Any],
    download: Any,
) -> None:
    """Insert one component: its geometry, rate sets and branches.

    Parameters
    ----------
    db : sqlite3.Connection
        Database.
    branch_set : dict[str, Any]
        The Weka branch set.
    download : Callable[[str], bytes]
        Returns the content of a Toshi file.

    Raises
    ------
    ValueError
        If the weights do not sum to 1 or the component has more than one
        rupture set.
    """
    name, tectonic_region_type = COMPONENTS[branch_set["short_name"]]
    branches = branch_set["branches"]
    if not math.isclose(sum(b["weight"] for b in branches), 1.0):
        raise ValueError(f"The branch weights of {name} do not sum to 1")
    for branch in branches:
        branch["parameters"] = parse_tag(branch["tag"])
        sources = {s["__typename"]: s for s in branch["sources"]}
        branch["inversion"] = sources.get("BranchInversionSource")
        branch["distributed"] = sources["BranchDistributedSource"]
    rupture_sets = {
        b["inversion"]["rupture_set_id"] for b in branches if b["inversion"]
    }
    if len(rupture_sets) > 1:
        raise ValueError(f"{name} has more than one rupture set")

    component_id = db.execute(
        "INSERT INTO component (name, tectonic_region_type, rupture_set_toshi_id) VALUES (?, ?, ?) RETURNING component_id",
        (name, tectonic_region_type, next(iter(rupture_sets), None)),
    ).fetchone()[0]

    fault_branches = [b for b in branches if b["inversion"]]
    deformation_model_ids, fault_rate_set_ids = (
        fault_sources.insert_fault_sources(
            db,
            component_id,
            fault_branches,
            (download(b["inversion"]["inversion_id"]) for b in fault_branches),
            rake=RAKES.get(name),
        )
        if fault_branches
        else ({}, {})
    )
    point_source_files = dict.fromkeys(b["distributed"]["nrml_id"] for b in branches)
    point_source_rate_set_ids = point_sources.insert_point_sources(
        db,
        component_id,
        ((toshi_id, download(toshi_id)) for toshi_id in point_source_files),
    )

    columns = [
        "component_id",
        "weight",
        "deformation_model_id",
        "fault_rate_set_id",
        "point_source_rate_set_id",
        "nshm_tag",
        *(column for column, _ in TAG_TOKENS.values() if column != "deformation_model"),
        "b_value",
        "m5_rate",
    ]
    db.executemany(
        f"INSERT INTO branch ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})",
        (
            (
                component_id,
                b["weight"],
                deformation_model_ids.get(b["tag"]),
                fault_rate_set_ids.get(b["tag"]),
                point_source_rate_set_ids[b["distributed"]["nrml_id"]],
                b["tag"],
                *(b["parameters"].get(column) for column in columns[6:]),
            )
            for b in branches
        ),
    )


def insert_coupled_branches(db: sqlite3.Connection) -> None:
    """Couple each hikurangi branch to the puysegur branch with the same rate_scaling rank.

    Parameters
    ----------
    db : sqlite3.Connection
        Database.

    Raises
    ------
    ValueError
        If the two components do not have the same number of rate_scaling
        values, or puysegur has more than one branch per value.
    """
    ranks = {}
    for name in ("hikurangi", "puysegur"):
        rows = db.execute(
            "SELECT branch_id, rate_scaling FROM branch JOIN component USING (component_id) WHERE name = ?",
            (name,),
        ).fetchall()
        levels = sorted({rate_scaling for _, rate_scaling in rows})
        ranks[name] = [
            (branch_id, levels.index(rate_scaling)) for branch_id, rate_scaling in rows
        ]
    puysegur = {rank: branch_id for branch_id, rank in ranks["puysegur"]}
    if len(puysegur) != len(ranks["puysegur"]) or set(puysegur) != {
        r for _, r in ranks["hikurangi"]
    }:
        raise ValueError("hikurangi and puysegur rate_scaling levels do not match")
    db.executemany(
        "INSERT INTO coupled_branch VALUES (?, ?)",
        ((branch_id, puysegur[rank]) for branch_id, rank in ranks["hikurangi"]),
    )
