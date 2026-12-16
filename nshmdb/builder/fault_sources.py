"""Insert the fault source geometry and rates from the inversion solution files."""

import csv
import hashlib
import io
import json
import sqlite3
import zipfile
from collections.abc import Iterable

import numpy as np
import pandas as pd

from .. import ids

# Slip rates differ between deformation models, so they are not part of the geometry.
SLIP_RATE_KEYS = ("SlipRate", "SlipRateStdDev")


def insert_fault_sources(
    db: sqlite3.Connection,
    component_id: int,
    solutions: Iterable[tuple[int, str, bytes]],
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
    solutions : Iterable[tuple[int, str, bytes]]
        (branch id, branch tag, inversion solution zip) of each branch with a
        fault source.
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
    reference_hash = None

    for branch_id, tag, solution in solutions:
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
                # The first solution is the reference geometry.
                reference_hash = geometry_hash.digest()
                reference_features = features
                properties = pd.read_csv(archive.open("ruptures/properties.csv"))
                indices = archive.read("ruptures/indices.csv").decode()
            elif geometry_hash.digest() != reference_hash:
                raise ValueError(f"Fault geometry differs in branch {tag}")

            rupture_rates = pd.read_csv(archive.open("solution/rates.csv"))
            if not np.array_equal(
                rupture_rates["Rupture Index"], np.arange(len(rupture_rates))
            ):
                raise ValueError("rates.csv is not in rupture index order")
            rates[branch_id] = rupture_rates["Annual Rate"].to_numpy()

    # Fault sections: the FaultIDs must be 0, 1, 2, ... as the rupture indices refer to them.
    features = reference_features
    if [f["properties"]["FaultID"] for f in features] != list(range(len(features))):
        raise ValueError("fault_sections.geojson is not in FaultID order")
    fault_rows = {}
    section_rows = []
    for f in features:
        p = f["properties"]
        fault_id = ids.object_id(component_id, p["ParentID"], "ParentID")
        fault_rows.setdefault(
            fault_id, (fault_id, component_id, p["ParentID"], p["ParentName"])
        )
        section_rows.append(
            (
                ids.object_id(component_id, p["FaultID"], "FaultID"),
                fault_id,
                p["FaultID"],
                p["FaultName"],
                json.dumps(f["geometry"]["coordinates"]),
                p["DipDeg"],
                p.get("DipDir"),
                p["Rake"] if rake is None else rake,
                p["UpDepth"],
                p["LowDepth"],
            )
        )
    db.executemany("INSERT INTO fault VALUES (?, ?, ?, ?)", fault_rows.values())
    db.executemany(
        "INSERT INTO fault_section VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", section_rows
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
            (
                int(rupture_ids[int(row[0])]),
                position,
                ids.object_id(component_id, int(section), "FaultID"),
            )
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
