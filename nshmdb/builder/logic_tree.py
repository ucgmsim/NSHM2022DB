"""Insert the logic tree: the components, their branches and the coupled branches."""

import math
import re
import sqlite3
from typing import Any

from .. import constants, ids
from . import ds_sources, fault_sources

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
    """Insert one component: its branches, geometry and rates.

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
        If the weights do not sum to 1, the component has more than one
        rupture set, or an id is out of range.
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

    component_id = constants.COMPONENT_IDS[name]
    db.execute(
        "INSERT INTO component VALUES (?, ?, ?)",
        (component_id, name, tectonic_region_type),
    )
    # The ids follow the rank of the tag, so they do not depend on the API order.
    by_tag = sorted(branches, key=lambda b: b["tag"])
    branch_ids = {
        b["tag"]: ids.rank_id(component_id, rank, "Branch")
        for rank, b in enumerate(by_tag, 1)
    }
    # Rate sets: one per NRML file, ranked by the smallest tag of the branches that use it.
    first_tag: dict[str, str] = {}
    for branch in by_tag:
        first_tag.setdefault(branch["distributed"]["nrml_id"], branch["tag"])
    ds_rate_set_ids = {
        toshi_id: ids.rank_id(component_id, rank, "DS rate set")
        for rank, toshi_id in enumerate(first_tag, 1)
    }

    fault_branches = [b for b in branches if b["inversion"]]
    if fault_branches:
        fault_sources.insert_fault_sources(
            db,
            component_id,
            (
                (
                    branch_ids[b["tag"]],
                    b["tag"],
                    download(b["inversion"]["inversion_id"]),
                )
                for b in fault_branches
            ),
            rake=RAKES.get(name),
        )
    ds_sources.insert_ds_sources(
        db,
        component_id,
        (
            (toshi_id, ds_rate_set_id, download(toshi_id))
            for toshi_id, ds_rate_set_id in ds_rate_set_ids.items()
        ),
    )

    fixed_columns = [
        "branch_id",
        "component_id",
        "weight",
        "ds_rate_set_id",
        "nshm_tag",
    ]
    parameter_columns = [
        *(column for column, _ in TAG_TOKENS.values()),
        "b_value",
        "m5_rate",
    ]
    columns = fixed_columns + parameter_columns
    db.executemany(
        f"INSERT INTO branch ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})",
        (
            (
                branch_ids[b["tag"]],
                component_id,
                b["weight"],
                ds_rate_set_ids[b["distributed"]["nrml_id"]],
                b["tag"],
                *(b["parameters"].get(column) for column in parameter_columns),
            )
            for b in branches
        ),
    )


def insert_coupled_branches(db: sqlite3.Connection) -> None:
    """Set branch.coupled_branch_id on each hikurangi branch.

    The value is the puysegur branch with the same rate_scaling rank.
    Call this after all components are inserted.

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
        "UPDATE branch SET coupled_branch_id = ? WHERE branch_id = ?",
        ((puysegur[rank], branch_id) for branch_id, rank in ranks["hikurangi"]),
    )
