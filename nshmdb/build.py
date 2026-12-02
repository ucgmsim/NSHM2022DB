"""Build the NSHM 2022 source model database from the GNS Weka API.

The terms, the structure and the tables are defined in the ``wiki/`` folder. The build
downloads every source file of the logic tree, checks that the geometry is
the same in all branches of a component, and writes the database.
"""

import csv
import hashlib
import importlib.metadata
import importlib.resources
import io
import json
import math
import re
import sqlite3
import zipfile
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

import numpy as np
import pandas as pd
import requests

API_URL = "https://nshm-api.gns.cri.nz/weka-app-api/graphql"

MFD_BIN_WIDTH = 0.1
"""Bin width for Gutenberg-Richter MFDs: `width_of_mfd_bin` of the NSHM v1.0.4
OpenQuake configuration (nzshm-model, oq_config_nshm_v1.0.4.json)."""

COMPONENTS = {
    "CRU": ("crustal", "Active Shallow Crust"),
    "HIK": ("hikurangi", "Subduction Interface"),
    "PUY": ("puysegur", "Subduction Interface"),
    "SLAB": ("slab", "Subduction Intraslab"),
}
"""Weka branch set short name: (component name, tectonic region type)."""

TAG_TOKENS = {
    "dm": ("deformation_model", str),
    "td": ("time_dependent", lambda value: {"True": 1, "False": 0}[value]),
    "C": ("scaling_constant", float),
    "s": ("rate_scaling", float),
    "r": ("slab_rate_model", str),
    "d": ("slab_depth_surfaces", int),
}
"""NSHM tag token prefix: (branch column, conversion). `bN` is parsed separately."""

LOGIC_TREE_QUERY = """query ($version: String!) {
  get_model(version: $version) {
    source_logic_tree { branch_sets {
      short_name
      branches { tag weight sources {
        __typename
        ... on BranchInversionSource { inversion_id rupture_set_id }
        ... on BranchDistributedSource { nrml_id }
      } }
    } }
  }
}"""

FILE_QUERY = """query ($id: ID!) {
  node(id: $id) { ... on FileInterface { file_url } }
}"""

NRML = "{http://openquake.org/xmlns/nrml/0.4}"
GML = "{http://www.opengis.net/gml}"

SLIP_RATE_KEYS = ("SlipRate", "SlipRateStdDev")


def _graphql(api_key: str, query: str, **variables: str) -> dict[str, Any]:
    """Run a Weka GraphQL query.

    Parameters
    ----------
    api_key : str
        Weka API key.
    query : str
        GraphQL query.
    **variables : str
        Query variables.

    Returns
    -------
    dict[str, Any]
        The `data` of the response.

    Raises
    ------
    RuntimeError
        If the response has errors.
    """
    response = requests.post(
        API_URL,
        json={"query": query, "variables": variables},
        headers={"X-API-KEY": api_key},
        timeout=60,
    )
    response.raise_for_status()
    body = response.json()
    if body.get("errors"):
        raise RuntimeError(f"Weka API error: {body['errors']}")
    return body["data"]


def _download(api_key: str, toshi_id: str, cache_dir: Path | None) -> bytes:
    """Download a Toshi file, or read it from the cache.

    Parameters
    ----------
    api_key : str
        Weka API key.
    toshi_id : str
        Toshi ID of the file.
    cache_dir : Path | None
        Directory to keep downloaded files in. No cache if None.

    Returns
    -------
    bytes
        The file content (a zip file).
    """
    cached = cache_dir / toshi_id.replace("/", "_") if cache_dir else None
    if cached and cached.exists():
        return cached.read_bytes()
    url = _graphql(api_key, FILE_QUERY, id=toshi_id)["node"]["file_url"]
    response = requests.get(url, timeout=600)
    response.raise_for_status()
    if cached:
        cached.parent.mkdir(parents=True, exist_ok=True)
        cached.write_bytes(response.content)
    return response.content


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


def truncated_gr_bins(
    a_value: float, b_value: float, min_magnitude: float, max_magnitude: float
) -> list[tuple[float, float]]:
    """Bin a truncated Gutenberg-Richter MFD as OpenQuake `TruncatedGRMFD` does.

    The limits are rounded to the bin width. The bin rate is the GR rate
    between the bin edges.

    Parameters
    ----------
    a_value : float
        GR a-value (annual rate of M >= 0, log10).
    b_value : float
        GR b-value.
    min_magnitude : float
        Lower magnitude limit.
    max_magnitude : float
        Upper magnitude limit.

    Returns
    -------
    list[tuple[float, float]]
        (bin centre magnitude, annual rate) for each bin.
    """
    low = round(min_magnitude / MFD_BIN_WIDTH) * MFD_BIN_WIDTH
    high = round(max_magnitude / MFD_BIN_WIDTH) * MFD_BIN_WIDTH
    if low != high:
        low += MFD_BIN_WIDTH / 2
        high -= MFD_BIN_WIDTH / 2
    centres = (
        low + np.arange(int(round((high - low) / MFD_BIN_WIDTH)) + 1) * MFD_BIN_WIDTH
    )
    return [
        (
            round(float(m), 6),
            10 ** (a_value - b_value * (m - MFD_BIN_WIDTH / 2))
            - 10 ** (a_value - b_value * (m + MFD_BIN_WIDTH / 2)),
        )
        for m in centres
    ]


def read_point_sources(
    nrml: bytes,
) -> Iterator[tuple[str, tuple, list[tuple[float, float]], tuple[float, float] | None]]:
    """Read the point sources of an NRML 0.4 source model.

    Parameters
    ----------
    nrml : bytes
        The NRML XML.

    Yields
    ------
    tuple[str, tuple, list[tuple[float, float]], tuple[float, float] | None]
        For each point source: the NSHM ID; the geometry (lon, lat, upper and
        lower seismogenic depth, magnitude scaling relation, rupture aspect
        ratio, nodal planes, hypocentre depths); the MFD bins (magnitude,
        rate); and the negative binomial (dispersion, mean rate) or None.

    Raises
    ------
    ValueError
        If a point source has an MFD or occurrence model that is not known.
    """
    for source in ElementTree.fromstring(nrml).iter(f"{NRML}pointSource"):
        nshm_id = source.attrib["id"]
        lon, lat = map(float, source.findtext(f".//{GML}pos", "").split())
        geometry = (
            lon,
            lat,
            float(source.findtext(f"{NRML}pointGeometry/{NRML}upperSeismoDepth", "")),
            float(source.findtext(f"{NRML}pointGeometry/{NRML}lowerSeismoDepth", "")),
            source.findtext(f"{NRML}magScaleRel", "").strip(),
            float(source.findtext(f"{NRML}ruptAspectRatio", "")),
            tuple(
                (
                    float(p.attrib["strike"]),
                    float(p.attrib["dip"]),
                    float(p.attrib["rake"]),
                    float(p.attrib["probability"]),
                )
                for p in source.iter(f"{NRML}nodalPlane")
            ),
            tuple(
                (float(h.attrib["depth"]), float(h.attrib["probability"]))
                for h in source.iter(f"{NRML}hypoDepth")
            ),
        )
        if (mfd := source.find(f"{NRML}incrementalMFD")) is not None:
            min_magnitude, width = (
                float(mfd.attrib["minMag"]),
                float(mfd.attrib["binWidth"]),
            )
            bins = [
                (round(min_magnitude + i * width, 6), float(rate))
                for i, rate in enumerate(mfd.findtext(f"{NRML}occurRates", "").split())
            ]
        elif (mfd := source.find(f"{NRML}truncGutenbergRichterMFD")) is not None:
            bins = truncated_gr_bins(
                *(
                    float(mfd.attrib[key])
                    for key in ("aValue", "bValue", "minMag", "maxMag")
                )
            )
        else:
            raise ValueError(f"Point source {nshm_id} has no known MFD")
        match source.get("tom"):
            case None:
                occurrence = None
            case "NegativeBinomialTOM":
                occurrence = (float(source.attrib["alpha"]), float(source.attrib["mu"]))
            case tom:
                raise ValueError(
                    f"Point source {nshm_id} has unknown occurrence model {tom}"
                )
        yield nshm_id, geometry, bins, occurrence


def _next_id(db: sqlite3.Connection, table: str) -> int:
    """Return the next free integer key of a table.

    Parameters
    ----------
    db : sqlite3.Connection
        Database.
    table : str
        Table name; the key is ``<table>_id``.

    Returns
    -------
    int
        One more than the largest key.
    """
    return db.execute(
        f"SELECT COALESCE(MAX({table}_id), 0) + 1 FROM {table}"
    ).fetchone()[0]


def _insert_fault_sources(
    db: sqlite3.Connection,
    component_id: int,
    branches: list[dict[str, Any]],
    solutions: Iterator[bytes],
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
    first_section_id = _next_id(db, "fault_section")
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
                p["Rake"],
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
    rupture_ids[used] = _next_id(db, "rupture") + np.arange(len(used))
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


def _insert_point_sources(
    db: sqlite3.Connection,
    component_id: int,
    source_models: Iterator[tuple[str, bytes]],
) -> dict[str, int]:
    """Insert the point source geometry and rates of a component.

    Parameters
    ----------
    db : sqlite3.Connection
        Database.
    component_id : int
        Component key.
    source_models : Iterator[tuple[str, bytes]]
        (Toshi ID, NRML zip) of each distinct point source file of the component.

    Returns
    -------
    dict[str, int]
        Toshi ID to point source rate set key.

    Raises
    ------
    ValueError
        If the point source geometry differs between files.
    """
    rate_set_ids: dict[str, int] = {}
    reference = None
    for toshi_id, data in source_models:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            (name,) = (n for n in archive.namelist() if n.endswith(".xml"))
            sources = list(read_point_sources(archive.read(name)))
        geometry = {
            nshm_id: source_geometry for nshm_id, source_geometry, _, _ in sources
        }
        if reference is None:
            reference = geometry
            first_id = _next_id(db, "point_source")
            point_source_ids = {
                nshm_id: first_id + i for i, nshm_id in enumerate(geometry)
            }
            db.executemany(
                "INSERT INTO point_source VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    (point_source_ids[n], component_id, n, *g[:6])
                    for n, g in geometry.items()
                ),
            )
            db.executemany(
                "INSERT INTO nodal_plane VALUES (?, ?, ?, ?, ?)",
                (
                    (point_source_ids[n], *plane)
                    for n, g in geometry.items()
                    for plane in g[6]
                ),
            )
            db.executemany(
                "INSERT INTO hypocentre_depth VALUES (?, ?, ?)",
                (
                    (point_source_ids[n], *depth)
                    for n, g in geometry.items()
                    for depth in g[7]
                ),
            )
        elif geometry != reference:
            raise ValueError(f"Point source geometry differs in {toshi_id}")

        rate_set_id = db.execute(
            "INSERT INTO point_source_rate_set (component_id, toshi_id) VALUES (?, ?) RETURNING point_source_rate_set_id",
            (component_id, toshi_id),
        ).fetchone()[0]
        rate_set_ids[toshi_id] = rate_set_id
        db.executemany(
            "INSERT INTO mfd_bin VALUES (?, ?, ?, ?)",
            (
                (rate_set_id, point_source_ids[nshm_id], magnitude, rate)
                for nshm_id, _, bins, _ in sources
                for magnitude, rate in bins
                if rate > 0
            ),
        )
        db.executemany(
            "INSERT INTO negative_binomial_occurrence VALUES (?, ?, ?, ?)",
            (
                (rate_set_id, point_source_ids[nshm_id], *occurrence)
                for nshm_id, _, _, occurrence in sources
                if occurrence
            ),
        )
    return rate_set_ids


def _insert_component(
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
        _insert_fault_sources(
            db,
            component_id,
            fault_branches,
            (download(b["inversion"]["inversion_id"]) for b in fault_branches),
        )
        if fault_branches
        else ({}, {})
    )
    point_source_files = dict.fromkeys(b["distributed"]["nrml_id"] for b in branches)
    point_source_rate_set_ids = _insert_point_sources(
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


def _insert_coupled_branches(db: sqlite3.Connection) -> None:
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


def build(
    api_key: str,
    version: str,
    db_path: Path,
    cache_dir: Path | None = None,
    branch_sets: list[dict[str, Any]] | None = None,
) -> None:
    """Build the database.

    Parameters
    ----------
    api_key : str
        Weka API key.
    version : str
        NSHM model version, e.g. ``1.0.4``.
    db_path : Path
        Output database. It must not exist.
    cache_dir : Path | None
        Directory to keep downloaded files in. No cache if None.
    branch_sets : list[dict[str, Any]] | None
        The Weka branch sets. Fetched from the API if None.

    Raises
    ------
    FileExistsError
        If `db_path` exists.
    """
    if db_path.exists():
        raise FileExistsError(db_path)
    if branch_sets is None:
        branch_sets = _graphql(api_key, LOGIC_TREE_QUERY, version=f"NSHM_v{version}")[
            "get_model"
        ]["source_logic_tree"]["branch_sets"]
    schema = (importlib.resources.files("nshmdb.schema") / "schema.sql").read_text()
    try:
        with closing(sqlite3.connect(db_path)) as db, db:
            db.executescript(schema)
            db.executemany(
                "INSERT INTO metadata VALUES (?, ?)",
                [
                    ("nshm_version", version),
                    ("nshmdb_version", importlib.metadata.version("nshmdb")),
                    ("built_at", datetime.now(UTC).isoformat(timespec="seconds")),
                    ("mfd_bin_width", str(MFD_BIN_WIDTH)),
                ],
            )
            for branch_set in branch_sets:
                _insert_component(
                    db,
                    branch_set,
                    lambda toshi_id: _download(api_key, toshi_id, cache_dir),
                )
            _insert_coupled_branches(db)
            if db.execute("PRAGMA foreign_key_check").fetchall():
                raise ValueError("Foreign key check failed")
    except BaseException:
        db_path.unlink(missing_ok=True)
        raise
