"""Read the DS sources of the NRML files and insert their geometry and rates."""

import io
import sqlite3
import zipfile
from collections.abc import Iterator
from typing import NamedTuple
from xml.etree import ElementTree

import numpy as np

from .. import ids

MFD_BIN_WIDTH = 0.1
"""Bin width for Gutenberg-Richter MFDs: `width_of_mfd_bin` of the NSHM v1.0.4
OpenQuake configuration (nzshm-model, oq_config_nshm_v1.0.4.json)."""

NRML = "{http://openquake.org/xmlns/nrml/0.4}"
GML = "{http://www.opengis.net/gml}"


class Geometry(NamedTuple):
    """The geometry of a DS source.

    Attributes
    ----------
    lon, lat : float
        The location, in degrees.
    upper_depth, lower_depth : float
        The seismogenic depth range, in km.
    dispersion : float | None
        The negative binomial dispersion. None means Poisson.
    nodal_planes : tuple[tuple[float, float, float, float], ...]
        (strike, dip, rake, weight) of each nodal plane.
    hypocentre_depths : tuple[tuple[float, float], ...]
        (depth, weight) of each hypocentre depth.
    """

    lon: float
    lat: float
    upper_depth: float
    lower_depth: float
    dispersion: float | None
    nodal_planes: tuple[tuple[float, float, float, float], ...]
    hypocentre_depths: tuple[tuple[float, float], ...]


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


def read_ds_sources(
    nrml: bytes,
) -> Iterator[tuple[str, Geometry, list[tuple[float, float]]]]:
    """Read the DS sources of an NRML 0.4 source model.

    Parameters
    ----------
    nrml : bytes
        The NRML XML.

    Yields
    ------
    tuple[str, Geometry, list[tuple[float, float]]]
        For each DS source: the NRML source id, the geometry and the MFD bins
        (magnitude, rate). The dispersion is None for a Poisson DS source.

    Raises
    ------
    ValueError
        If a DS source has an MFD or occurrence model that is not known.
    """
    for source in ElementTree.fromstring(nrml).iter(f"{NRML}pointSource"):
        nshm_source_id = source.attrib["id"]
        lon, lat = map(float, source.findtext(f".//{GML}pos", "").split())
        match source.get("tom"):
            case None:
                dispersion = None
            case "NegativeBinomialTOM":
                dispersion = float(source.attrib["alpha"])
            case tom:
                raise ValueError(
                    f"DS source {nshm_source_id} has unknown occurrence model {tom}"
                )
        geometry = Geometry(
            lon,
            lat,
            float(source.findtext(f"{NRML}pointGeometry/{NRML}upperSeismoDepth", "")),
            float(source.findtext(f"{NRML}pointGeometry/{NRML}lowerSeismoDepth", "")),
            dispersion,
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
            raise ValueError(f"DS source {nshm_source_id} has no known MFD")
        yield nshm_source_id, geometry, bins


def insert_ds_sources(
    db: sqlite3.Connection,
    component_id: int,
    source_models: Iterator[tuple[str, int, bytes]],
) -> None:
    """Insert the DS source geometry and rates of a component.

    Parameters
    ----------
    db : sqlite3.Connection
        Database.
    component_id : int
        Component key. The DS source ids derive from it and from the NSHM
        source ids.
    source_models : Iterator[tuple[str, int, bytes]]
        (Toshi ID, DS rate set key, NRML zip) of each distinct point
        source file of the component.

    Raises
    ------
    ValueError
        If the DS source geometry or dispersion differs between files, or a
        source id is not a 3-letter prefix and digits.
    """
    reference: dict[str, Geometry] | None = None
    for toshi_id, ds_rate_set_id, data in source_models:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            (name,) = (n for n in archive.namelist() if n.endswith(".xml"))
            sources = list(read_ds_sources(archive.read(name)))
        geometry = {
            nshm_source_id: source_geometry
            for nshm_source_id, source_geometry, _ in sources
        }
        if reference is not None and geometry != reference:
            raise ValueError(f"DS source geometry differs in {toshi_id}")
        ds_source_ids = {
            nshm_source_id: ids.object_id(
                component_id, ids.source_number(nshm_source_id), "DS source number"
            )
            for nshm_source_id in geometry
        }
        if reference is None:
            # The first file is the reference geometry.
            reference = geometry
            db.executemany(
                "INSERT INTO ds_source VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    (
                        ds_source_ids[n],
                        component_id,
                        n,
                        g.lon,
                        g.lat,
                        g.upper_depth,
                        g.lower_depth,
                        g.dispersion,
                    )
                    for n, g in geometry.items()
                ),
            )
            db.executemany(
                "INSERT INTO ds_nodal_plane VALUES (?, ?, ?, ?, ?)",
                (
                    (ds_source_ids[n], *plane)
                    for n, g in geometry.items()
                    for plane in g.nodal_planes
                ),
            )
            db.executemany(
                "INSERT INTO ds_hypocentre_depth VALUES (?, ?, ?)",
                (
                    (ds_source_ids[n], *depth)
                    for n, g in geometry.items()
                    for depth in g.hypocentre_depths
                ),
            )

        db.executemany(
            "INSERT INTO ds_mfd_bin VALUES (?, ?, ?, ?)",
            (
                (ds_rate_set_id, ds_source_ids[nshm_source_id], magnitude, rate)
                for nshm_source_id, _, bins in sources
                for magnitude, rate in bins
                if rate > 0
            ),
        )
