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

SLIP_RATE_KEYS = ("SlipRate", "SlipRateStdDev")


def insert_fault_sources(
    db: sqlite3.Connection,
    component_id: int,
    branches: list[dict[str, Any]],
    solutions: Iterator[bytes],
    rake: float | None = None,
) -> tuple[dict[str, int], dict[str, int]]:
    """Insert the fault source geometry and rates of a component.

    Parameters
    ----------
    db : sqlite3.Connection
        Database.
    component_id : int
        Component key.
    branches : list[dict[str, Any]]
        The Weka branches of the component, each with its parsed
        ``parameters`` and its ``inversion`` source.
    solutions : Iterator[bytes]
        The inversion solution zips, in the order of `branches`.
    rake : float | None
        If given, the rake of every fault section and rupture, in place of
        the rakes in the solution files.

    Returns
    -------
    tuple[dict[str, int], dict[str, int]]
        Branch tag to deformation model key, and branch tag to fault rate set key.

    Raises
    ------
    ValueError
        If the geometry or the slip rates differ where they must be the same.
    """
    deformation_model_ids: dict[str, int] = {}
    branch_deformation_model_ids: dict[str, int] = {}
    fault_rate_set_ids: dict[str, int] = {}
    slip_rates: dict[int, np.ndarray] = {}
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

            # The deformation model that the inversion used. The NSHM tag can give
            # the same name to different deformation models (hikurangi).
            nshm_id = next(
                level["value"]["name"]
                for level in json.loads(
                    archive.read("ruptures/logic_tree_branch.json")
                )["values"]
                if level["level"]["name"] == "NZSHM22_DeformationModel"
            )
            if nshm_id not in deformation_model_ids:
                deformation_model_ids[nshm_id] = db.execute(
                    "INSERT INTO deformation_model (component_id, nshm_id, name) VALUES (?, ?, ?) RETURNING deformation_model_id",
                    (component_id, nshm_id, branch["parameters"]["deformation_model"]),
                ).fetchone()[0]
            deformation_model_id = deformation_model_ids[nshm_id]
            branch_deformation_model_ids[branch["tag"]] = deformation_model_id
            section_slip_rates = np.array(
                [[f["properties"][k] for k in SLIP_RATE_KEYS] for f in features]
            )
            if deformation_model_id not in slip_rates:
                slip_rates[deformation_model_id] = section_slip_rates
            elif not np.array_equal(
                slip_rates[deformation_model_id], section_slip_rates
            ):
                raise ValueError(
                    f"Slip rates of deformation model {nshm_id} differ in branch {branch['tag']}"
                )

            fault_rate_set_id = db.execute(
                "INSERT INTO fault_rate_set (component_id, toshi_id) VALUES (?, ?) RETURNING fault_rate_set_id",
                (component_id, branch["inversion"]["inversion_id"]),
            ).fetchone()[0]
            fault_rate_set_ids[branch["tag"]] = fault_rate_set_id
            rupture_rates = pd.read_csv(archive.open("solution/rates.csv"))
            if not np.array_equal(
                rupture_rates["Rupture Index"], np.arange(len(rupture_rates))
            ):
                raise ValueError("rates.csv is not in rupture index order")
            rates[fault_rate_set_id] = rupture_rates["Annual Rate"].to_numpy()

    with zipfile.ZipFile(io.BytesIO(reference)) as archive:
        features = json.loads(archive.read("ruptures/fault_sections.geojson"))[
            "features"
        ]
        properties = pd.read_csv(archive.open("ruptures/properties.csv"))
        indices = archive.read("ruptures/indices.csv").decode()

    # Fault sections: the arrays above are in feature order, so feature i must be FaultID i.
    if [f["properties"]["FaultID"] for f in features] != list(range(len(features))):
        raise ValueError("fault_sections.geojson is not in FaultID order")
    fault_ids = {}
    for f in features:
        parent = f["properties"]["ParentID"]
        if parent not in fault_ids:
            fault_ids[parent] = db.execute(
                "INSERT INTO fault (component_id, nshm_id, name) VALUES (?, ?, ?) RETURNING fault_id",
                (component_id, parent, f["properties"]["ParentName"]),
            ).fetchone()[0]
    first_section_id = db.execute(
        "SELECT COALESCE(MAX(fault_section_id), 0) + 1 FROM fault_section"
    ).fetchone()[0]
    db.executemany(
        "INSERT INTO fault_section VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            (
                first_section_id + i,
                fault_ids[p["ParentID"]],
                p["FaultID"],
                p["FaultName"],
                json.dumps(f["geometry"]["coordinates"]),
                p["DipDeg"],
                p.get("DipDir"),
                p["Rake"] if rake is None else rake,
                p["UpDepth"],
                p["LowDepth"],
                p["AseismicSlipFactor"],
                p["CouplingCoeff"],
            )
            for i, f in enumerate(features)
            if (p := f["properties"])
        ),
    )
    db.executemany(
        "INSERT INTO slip_rate VALUES (?, ?, ?, ?)",
        (
            (deformation_model_id, first_section_id + i, float(rate), float(std))
            for deformation_model_id, section_rates in slip_rates.items()
            for i, (rate, std) in enumerate(section_rates)
        ),
    )

    # Ruptures: only those with a rate in at least one branch.
    if not np.array_equal(properties["Rupture Index"], np.arange(len(properties))):
        raise ValueError("properties.csv is not in rupture index order")
    used = np.flatnonzero(np.any(np.array(list(rates.values())) > 0, axis=0))
    rupture_ids = np.full(len(properties), -1)
    rupture_ids[used] = db.execute(
        "SELECT COALESCE(MAX(rupture_id), 0) + 1 FROM rupture"
    ).fetchone()[0] + np.arange(len(used))
    if rake is not None:
        properties["Average Rake (degrees)"] = rake
    db.executemany(
        "INSERT INTO rupture VALUES (?, ?, ?, ?, ?, ?, ?)",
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
        "INSERT INTO rupture_section VALUES (?, ?, ?)",
        (
            (int(rupture_ids[int(row[0])]), position, first_section_id + int(section))
            for row in rows
            if rupture_ids[int(row[0])] >= 0
            for position, section in enumerate(row[2 : 2 + int(row[1])])
        ),
    )
    if db.execute(
        "SELECT COUNT(DISTINCT rupture_id) FROM rupture_section JOIN rupture USING (rupture_id) WHERE component_id = ?",
        (component_id,),
    ).fetchone()[0] != len(used):
        raise ValueError("indices.csv does not list every rupture with a rate")
    db.executemany(
        "INSERT INTO rupture_rate VALUES (?, ?, ?)",
        (
            (fault_rate_set_id, int(rupture_ids[i]), float(set_rates[i]))
            for fault_rate_set_id, set_rates in rates.items()
            for i in np.flatnonzero(set_rates > 0)
        ),
    )
    return branch_deformation_model_ids, fault_rate_set_ids
