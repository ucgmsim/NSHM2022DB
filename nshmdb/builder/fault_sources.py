"""Insert the fault source geometry and rates from the inversion solution files."""

import csv
import hashlib
import io
import json
import sqlite3
import zipfile
from collections.abc import Iterator
from typing import Any

import numpy as np
import pandas as pd

from . import ids

# Slip rates differ between deformation models, so they are not part of the geometry.
SLIP_RATE_KEYS = ("SlipRate", "SlipRateStdDev")


def insert_fault_sources(
    db: sqlite3.Connection,
    component_id: int,
    branches: list[dict[str, Any]],
    solutions: Iterator[bytes],
    rake: float | None = None,
) -> None:
    """Insert the fault source geometry and rates of a component.

    Parameters
    ----------
    db : sqlite3.Connection
        Database.
    component_id : int
        Component key. The ids of the faults, fault sections and fault
        ruptures derive from it and from the NSHM numbers.
    branches : list[dict[str, Any]]
        The Weka branches of the component, each with its parsed
        ``parameters``, its ``inversion`` source and its ``branch_id``.
    solutions : Iterator[bytes]
        The inversion solution zips, in the order of `branches`.
    rake : float | None
        If given, the rake of every fault section and rupture, in place of
        the rakes in the solution files.

    Raises
    ------
    ValueError
        If the geometry differs between the solution files, a solution file is
        inconsistent, or an NSHM number is outside 0 to 999,999.
    """
    rates: dict[int, np.ndarray] = {}
    reference_hash, reference = None, b""

    for branch, solution in zip(branches, solutions, strict=True):
        with zipfile.ZipFile(io.BytesIO(solution)) as archive:
            features = json.loads(archive.read("ruptures/fault_sections.geojson"))[
                "features"
            ]
            geometry_hash = hashlib.sha256(archive.read("ruptures/properties.csv"))
            geometry_hash.update(archive.read("ruptures/indices.csv"))
            geometry_hash.update(
                json.dumps(
                    [
                        {
                            **f,
                            "properties": {
                                k: v
                                for k, v in f["properties"].items()
                                if k not in SLIP_RATE_KEYS
                            },
                        }
                        for f in features
                    ],
                    sort_keys=True,
                ).encode()
            )
            if reference_hash is None:
                reference_hash, reference = geometry_hash.digest(), solution
            elif geometry_hash.digest() != reference_hash:
                raise ValueError(f"Fault geometry differs in branch {branch['tag']}")

            rupture_rates = pd.read_csv(archive.open("solution/rates.csv"))
            if not np.array_equal(
                rupture_rates["Rupture Index"], np.arange(len(rupture_rates))
            ):
                raise ValueError("rates.csv is not in rupture index order")
            rates[branch["branch_id"]] = rupture_rates["Annual Rate"].to_numpy()

    with zipfile.ZipFile(io.BytesIO(reference)) as archive:
        features = json.loads(archive.read("ruptures/fault_sections.geojson"))[
            "features"
        ]
        properties = pd.read_csv(archive.open("ruptures/properties.csv"))
        indices = archive.read("ruptures/indices.csv").decode()

    # Fault sections: the FaultIDs must be 0, 1, 2, ... as the rupture indices refer to them.
    if [f["properties"]["FaultID"] for f in features] != list(range(len(features))):
        raise ValueError("fault_sections.geojson is not in FaultID order")
    fault_ids = {}
    for f in features:
        parent = f["properties"]["ParentID"]
        if parent not in fault_ids:
            fault_ids[parent] = db.execute(
                "INSERT INTO fault VALUES (?, ?, ?, ?) RETURNING fault_id",
                (
                    ids.object_id(component_id, parent, "ParentID"),
                    component_id,
                    parent,
                    f["properties"]["ParentName"],
                ),
            ).fetchone()[0]
    section_ids = [
        ids.object_id(component_id, p["FaultID"], "FaultID")
        for f in features
        if (p := f["properties"])
    ]
    db.executemany(
        "INSERT INTO fault_section VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            (
                section_ids[i],
                fault_ids[p["ParentID"]],
                p["FaultID"],
                p["FaultName"],
                json.dumps(f["geometry"]["coordinates"]),
                p["DipDeg"],
                p.get("DipDir"),
                p["Rake"] if rake is None else rake,
                p["UpDepth"],
                p["LowDepth"],
            )
            for i, f in enumerate(features)
            if (p := f["properties"])
        ),
    )

    # Ruptures: only those with a rate in at least one branch.
    if not np.array_equal(properties["Rupture Index"], np.arange(len(properties))):
        raise ValueError("properties.csv is not in rupture index order")
    used = np.flatnonzero(np.any(np.array(list(rates.values())) > 0, axis=0))
    rupture_ids = np.full(len(properties), -1)
    rupture_ids[used] = [ids.object_id(component_id, i, "Rupture Index") for i in used]
    if rake is not None:
        properties["Average Rake (degrees)"] = rake
    db.executemany(
        "INSERT INTO fault_rupture VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            (int(rupture_ids[i]), component_id, int(i), *map(float, row))
            for i, row in zip(
                used,
                properties.loc[
                    used,
                    ["Magnitude", "Average Rake (degrees)", "Area (m^2)", "Length (m)"],
                ].to_numpy()
                / [1, 1, 1e6, 1e3],
                strict=True,
            )
        ),
    )
    # indices.csv rows: rupture index, number of sections, then the FaultIDs in order.
    rows = csv.reader(io.StringIO(indices))
    next(rows)
    db.executemany(
        "INSERT INTO fault_rupture_section VALUES (?, ?, ?)",
        (
            (int(rupture_ids[int(row[0])]), position, section_ids[int(section)])
            for row in rows
            if rupture_ids[int(row[0])] >= 0
            for position, section in enumerate(row[2 : 2 + int(row[1])])
        ),
    )
    if db.execute(
        "SELECT COUNT(DISTINCT fault_rupture_id) FROM fault_rupture_section JOIN fault_rupture USING (fault_rupture_id) WHERE component_id = ?",
        (component_id,),
    ).fetchone()[0] != len(used):
        raise ValueError("indices.csv does not list every rupture with a rate")
    db.executemany(
        "INSERT INTO fault_rupture_rate VALUES (?, ?, ?)",
        (
            (branch_id, int(rupture_ids[i]), float(branch_rates[i]))
            for branch_id, branch_rates in rates.items()
            for i in np.flatnonzero(branch_rates > 0)
        ),
    )
