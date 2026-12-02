"""Read the point sources of the NRML files and insert their geometry and rates."""

import io
import sqlite3
import zipfile
from collections.abc import Iterator
from xml.etree import ElementTree

import numpy as np

MFD_BIN_WIDTH = 0.1
"""Bin width for Gutenberg-Richter MFDs: `width_of_mfd_bin` of the NSHM v1.0.4
OpenQuake configuration (nzshm-model, oq_config_nshm_v1.0.4.json)."""

NRML = "{http://openquake.org/xmlns/nrml/0.4}"
GML = "{http://www.opengis.net/gml}"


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


def insert_point_sources(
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
            first_id = db.execute(
                "SELECT COALESCE(MAX(point_source_id), 0) + 1 FROM point_source"
            ).fetchone()[0]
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
