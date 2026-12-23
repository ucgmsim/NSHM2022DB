"""Read the DS sources with their MFDs, and build their rupture planes."""

import dataclasses
from typing import NamedTuple

import numpy as np
import pandas as pd
import pyproj

from source_modelling.crs import wgs_depth_to_projected

from .. import ids
from ..constants import Component
from . import connection
from .fault_sources import NZTM

# The magnitude scaling of the DS rupture planes. The database does not store
# it: NSHM v1.0.4 uses the same values for every DS source of a component, and
# storing them would change the schema for four numbers.
DS_SCALING_CONSTANT: dict[str, float] = {
    Component.crustal: 4.20,
    Component.hikurangi: 4.00,
    Component.puysegur: 4.00,
    Component.slab: 4.15,
}
"""The constant C of the OpenQuake ``CScalingMSR`` of the DS sources of each
component, from the NSHM v1.0.4 NRML files: area = 10^(M − C) km²."""

DS_ASPECT_RATIO = 1.3
"""The rupture aspect ratio (length / width) of the ``CScalingMSR`` DS sources."""

POINT_MSR_AREA = 1e-4
"""The area, in km², of OpenQuake ``PointMSR``, with aspect ratio 1."""

POINT_MSR_MIN_MAGNITUDE = 5.0
"""DS sources whose smallest magnitude is at most this use ``PointMSR``: the
NSHM gives the DS magnitude range that starts at M 5.0 a point scaling."""


class DSRupturePlanes(NamedTuple):
    """The rupture planes of DS ruptures.

    Attributes
    ----------
    corners : np.ndarray
        Shape (n, 4, 3): top left, top right, bottom right and bottom left
        corners, as (x, y, depth) in metres, x and y in the CRS. The order and
        units are those of `source_modelling.sources.Plane.bounds`.
    width : np.ndarray
        Shape (n,): the down-dip width, in km.
    length : np.ndarray
        Shape (n,): the along-strike length on the grid of the CRS, in km.
        This is the true length times the scale factor of the CRS at the DS
        source.
    """

    corners: np.ndarray
    width: np.ndarray
    length: np.ndarray


def ds_rupture_planes(
    ds_ruptures: pd.DataFrame, component: str, crs: pyproj.CRS = NZTM
) -> DSRupturePlanes:
    """Build the rupture plane of each DS rupture, as OpenQuake does.

    The planes follow OpenQuake's point-source ruptures
    (``openquake.hazardlib.geo.surface.planar.build_planar`` and
    ``PointSource._build_corners``):

    1. The area and aspect ratio come from the magnitude scaling. A DS source
       whose smallest magnitude in `ds_ruptures` is at most
       `POINT_MSR_MIN_MAGNITUDE` uses ``PointMSR`` (area `POINT_MSR_AREA`,
       aspect ratio 1). Others use ``CScalingMSR``: area 10^(M − C), with C
       from `DS_SCALING_CONSTANT`, and aspect ratio `DS_ASPECT_RATIO`.
    2. The width is capped at the width of the seismogenic layer,
       (lower − upper seismogenic depth) / sin(dip). A capped plane keeps its
       area, so its length grows.
    3. The plane is centred on the DS source at the hypocentre depth. If it
       crosses the top or bottom of the seismogenic layer, it moves down dip
       until it fits (OpenQuake's vertical shift, with the default down-dip
       hypocentre fraction 0.5).

    The planes are built in the tangent plane of `crs` at each DS source:
    directions are grid bearings (true bearing minus the meridian
    convergence) and horizontal lengths are scaled by the point scale factor
    of `crs` there. The planes of two CRSs agree on the ellipsoid to about
    1e-4 of the plane size. The function is vectorised and builds no
    `Plane` objects.

    Parameters
    ----------
    ds_ruptures : pd.DataFrame
        DS ruptures, with the columns of `DSSourceReader.ds_ruptures`. Pass
        every magnitude of each DS source, because the scaling relation is
        chosen from its smallest magnitude in the frame.
    component : str
        The component of the DS ruptures, which sets the scaling constant.
    crs : pyproj.CRS, default NZTM
        A projected CRS with metre units.

    Returns
    -------
    DSRupturePlanes
        The corners, widths and grid lengths of the planes, in the order of
        `ds_ruptures`.

    Raises
    ------
    KeyError
        If `component` is not a component.
    """
    scaling_constant = DS_SCALING_CONSTANT[component]
    magnitude = ds_ruptures["magnitude"].to_numpy()
    point = (
        ds_ruptures.groupby("ds_source_id")["magnitude"].transform("min").to_numpy()
        <= POINT_MSR_MIN_MAGNITUDE + 1e-6
    )
    area = np.where(point, POINT_MSR_AREA, 10.0 ** (magnitude - scaling_constant))
    aspect_ratio = np.where(point, 1.0, DS_ASPECT_RATIO)
    upper = ds_ruptures["upper_seismogenic_depth"].to_numpy()
    lower = ds_ruptures["lower_seismogenic_depth"].to_numpy()
    dip = np.radians(ds_ruptures["dip"].to_numpy())
    max_width = (lower - upper) / np.sin(dip)
    width = np.sqrt(area / aspect_ratio)
    length = area / width
    capped = width > max_width
    width = np.where(capped, max_width, width)
    length = np.where(capped, area / width, length)
    half_length = length / 2
    half_horizontal = width * np.cos(dip) / 2
    half_vertical = width * np.sin(dip) / 2

    # Vertical shift to keep the plane inside the seismogenic layer.
    centre_depth = ds_ruptures["hypocentre_depth"].to_numpy()
    shift = upper - (centre_depth - half_vertical)
    shift = np.where(
        shift < 0, np.minimum(lower - (centre_depth + half_vertical), 0.0), shift
    )
    centre_depth = centre_depth + shift

    # Grid directions: grid bearing = true bearing - meridian convergence. The
    # projection is conformal, so the scale is the same in every direction.
    lon = ds_ruptures["lon"].to_numpy()
    lat = ds_ruptures["lat"].to_numpy()
    factors = pyproj.Proj(crs).get_factors(lon, lat)
    strike = np.radians(ds_ruptures["strike"].to_numpy() - factors.meridian_convergence)
    scale = factors.meridional_scale
    along = np.column_stack([np.sin(strike), np.cos(strike)])
    down = np.column_stack([np.cos(strike), -np.sin(strike)])  # strike + 90
    # The horizontal move of the centre that goes with the vertical shift.
    with np.errstate(divide="ignore", invalid="ignore"):
        move = (
            np.where(half_vertical > 0, shift / half_vertical * half_horizontal, 0.0)
            * scale
        )
    # In km, as (x, y), so that the arithmetic matches OpenQuake's in km.
    centre = (
        wgs_depth_to_projected(np.column_stack([lat, lon]), crs) / 1000.0
        + move[:, None] * down
    )
    along_half = (half_length * scale)[:, None] * along
    down_half = (half_horizontal * scale)[:, None] * down
    xy = np.stack(
        [
            centre - along_half - down_half,
            centre + along_half - down_half,
            centre + along_half + down_half,
            centre - along_half + down_half,
        ],
        axis=1,
    )
    top, bottom = centre_depth - half_vertical, centre_depth + half_vertical
    depth = np.stack([top, top, bottom, bottom], axis=1)
    corners = np.concatenate([xy, depth[:, :, None]], axis=2) * 1000.0
    return DSRupturePlanes(corners, width, length * scale)


@dataclasses.dataclass(frozen=True)
class DSRupture:
    """A DS rupture, without its rate.

    The rate depends on the branch, so use `DSSourceReader.ds_ruptures` for rates.

    Attributes
    ----------
    ds_rupture_id : int
        The database ID of the DS rupture.
    ds_source_id : int
        The database ID of the DS source.
    nshm_source_id : str
        The id of the NRML pointSource. For reference only.
    component : str
        The component.
    lon : float
        The longitude of the DS source, in degrees.
    lat : float
        The latitude of the DS source, in degrees.
    upper_seismogenic_depth : float
        The upper seismogenic depth of the DS source, in km.
    lower_seismogenic_depth : float
        The lower seismogenic depth of the DS source, in km.
    magnitude : float
        The moment magnitude (MFD bin centre).
    strike : float
        The strike, in degrees.
    dip : float
        The dip, in degrees.
    rake : float
        The rake, in degrees.
    hypocentre_depth : float
        The hypocentre depth, in km.
    """

    ds_rupture_id: int
    ds_source_id: int
    nshm_source_id: str
    component: str
    lon: float
    lat: float
    upper_seismogenic_depth: float
    lower_seismogenic_depth: float
    magnitude: float
    strike: float
    dip: float
    rake: float
    hypocentre_depth: float


class DSSourceReader(connection.Connection):
    """Read the DS sources."""

    def ds_rupture(self, ds_rupture_id: int) -> DSRupture:
        """Return one DS rupture, without its rate.

        The method decodes the ranks in `ds_rupture_id` and reads only the rows
        of its DS source. It gives the same values as `ds_ruptures`.

        Parameters
        ----------
        ds_rupture_id : int
            The database ID of the DS rupture.

        Returns
        -------
        DSRupture
            The DS rupture.

        Raises
        ------
        KeyError
            If the database has no such DS rupture.
        """
        ds_source_id, hundredths, plane_rank, depth_rank = ids.split_ds_rupture_id(
            ds_rupture_id
        )
        message = f"No DS rupture with ds_rupture_id {ds_rupture_id}."
        if plane_rank == 0 or depth_rank == 0:
            raise KeyError(message)
        source = self.connection.execute(
            """SELECT ds_source.nshm_source_id, ds_source.component_id, component.name AS component,
                ds_source.lon, ds_source.lat, ds_source.upper_seismogenic_depth,
                ds_source.lower_seismogenic_depth
            FROM ds_source JOIN component USING (component_id)
            WHERE ds_source.ds_source_id = ?""",
            (ds_source_id,),
        ).fetchone()
        # The planes and depths sort as in `ds_ruptures`, so the ranks agree.
        plane = self.connection.execute(
            """SELECT strike, dip, rake FROM ds_nodal_plane
            WHERE ds_source_id = ? ORDER BY strike, dip, rake LIMIT 1 OFFSET ?""",
            (ds_source_id, plane_rank - 1),
        ).fetchone()
        depth = self.connection.execute(
            """SELECT depth FROM ds_hypocentre_depth
            WHERE ds_source_id = ? ORDER BY depth LIMIT 1 OFFSET ?""",
            (ds_source_id, depth_rank - 1),
        ).fetchone()
        magnitude = (
            None
            if source is None
            else self.connection.execute(
                """SELECT magnitude
                FROM (SELECT DISTINCT ds_rate_set_id FROM branch WHERE component_id = ?)
                JOIN ds_mfd_bin USING (ds_rate_set_id)
                WHERE ds_source_id = ?
                  AND magnitude BETWEEN (? - 0.5) / 100.0 AND (? + 0.5) / 100.0
                LIMIT 1""",
                (source["component_id"], ds_source_id, hundredths, hundredths),
            ).fetchone()
        )
        if source is None or plane is None or depth is None or magnitude is None:
            raise KeyError(message)
        return DSRupture(
            int(ds_rupture_id),
            ds_source_id,
            source["nshm_source_id"],
            source["component"],
            source["lon"],
            source["lat"],
            source["upper_seismogenic_depth"],
            source["lower_seismogenic_depth"],
            magnitude["magnitude"],
            plane["strike"],
            plane["dip"],
            plane["rake"],
            depth["depth"],
        )

    def mfds(
        self,
        branch_id: int | None = None,
        component: str | None = None,
    ) -> pd.DataFrame:
        """Return the MFDs of the DS sources of a branch or a component.

        A magnitude bin with a zero rate is not returned.

        Exactly one of `branch_id` and `component` must be given.

        Parameters
        ----------
        branch_id : int, optional
            Return the MFDs of this branch. The component is the component of
            the branch.
        component : str, optional
            Return the weighted mean MFDs over all branches of this component.
            The weighted mean rates give the mean hazard of the component,
            because hazard is linear in the rates.

        Returns
        -------
        pd.DataFrame
            One row per magnitude bin, with the columns ``ds_source_id``,
            ``magnitude`` (bin centre) and ``rate``.

        Raises
        ------
        ValueError
            If both or neither of `branch_id` and `component` are given.
        KeyError
            If `branch_id` is not a branch.
        """
        component = self._component_name(branch_id, component)
        return self._frame(
            """WITH ds_rate_set_weight AS (
                -- Branches share DS rate sets: sum their weights once.
                SELECT ds_rate_set_id,
                    SUM(IIF(:branch_id IS NULL, weight, 1)) AS weight
                FROM branch
                JOIN component USING (component_id)
                WHERE component.name = :component
                  AND (:branch_id IS NULL OR branch_id = :branch_id)
                GROUP BY ds_rate_set_id)
            -- Start from the rate sets so that SQLite searches the ds_mfd_bin primary key.
            -- Rate sets belong to one component, so no filter on the component is needed.
            SELECT ds_mfd_bin.ds_source_id, ds_mfd_bin.magnitude,
                SUM(ds_rate_set_weight.weight * ds_mfd_bin.rate) AS rate
            FROM ds_rate_set_weight
            JOIN ds_mfd_bin USING (ds_rate_set_id)
            GROUP BY ds_mfd_bin.ds_source_id, ds_mfd_bin.magnitude
            ORDER BY ds_mfd_bin.ds_source_id, ds_mfd_bin.magnitude""",
            component=component,
            branch_id=branch_id,
        )

    def ds_ruptures(
        self,
        branch_id: int | None = None,
        component: str | None = None,
    ) -> pd.DataFrame:
        """Return the DS ruptures of a branch or a component.

        A DS rupture (OpenQuake sense) is one combination of an MFD
        bin magnitude, a nodal plane and a hypocentre depth of a DS source.
        Its rate is the MFD rate times the nodal plane weight times the
        hypocentre depth weight.

        The ``ds_rupture_id`` is::

            ds_source_id * 100_000
            + round(magnitude * 100) * 100
            + plane_rank * 10
            + depth_rank

        `plane_rank` is the 1-based rank of the nodal plane in its point
        source, sorted by (strike, dip, rake). `depth_rank` is the 1-based rank
        of the hypocentre depth, sorted by depth. For example, DS source
        1000001 at magnitude 5.05 with plane rank 1 and depth rank 2 has the ID
        100000150512. The ID is stable for a given ``nshm_version`` and
        ``schema_version``.

        Exactly one of `branch_id` and `component` must be given.

        Parameters
        ----------
        branch_id : int, optional
            Use the MFD rates of this branch. The component is the component of
            the branch.
        component : str, optional
            Use the weighted mean MFD rates over all branches of this
            component. The weighted mean rates give the mean hazard of the
            component, because hazard is linear in the rates.

        Returns
        -------
        pd.DataFrame
            One row per DS rupture, sorted by
            ``ds_rupture_id``, with the columns
            ``ds_rupture_id``, ``ds_source_id``, ``lon``, ``lat`` (the location of the
            DS source, in degrees), ``upper_seismogenic_depth``,
            ``lower_seismogenic_depth`` (of the DS source, in km), ``magnitude``,
            ``strike``, ``dip``, ``rake``, ``hypocentre_depth`` and ``rate``.

        Raises
        ------
        ValueError
            If both or neither of `branch_id` and `component` are given. Also
            if a DS source has 10 or more nodal planes or hypocentre depths, or
            a magnitude is not a whole number of hundredths.
        KeyError
            If `branch_id` is not a branch.
        """
        bins = self.mfds(branch_id=branch_id, component=component)
        component = self._component_name(branch_id, component)
        # The ranks come from the sort order: planes by (strike, dip, rake), depths by depth.
        planes = self._ranks(
            "ds_nodal_plane",
            "strike, dip, rake, weight AS plane_weight",
            "strike, dip, rake",
            "plane_rank",
            component,
        )
        depths = self._ranks(
            "ds_hypocentre_depth",
            "depth AS hypocentre_depth, weight AS depth_weight",
            "depth",
            "depth_rank",
            component,
        )
        locations = self._frame(
            """SELECT ds_source_id, lon, lat, upper_seismogenic_depth, lower_seismogenic_depth
            FROM ds_source JOIN component USING (component_id)
            WHERE component.name = :component""",
            component=component,
        )
        ruptures = (
            bins.merge(locations, on="ds_source_id")
            .merge(planes, on="ds_source_id")
            .merge(depths, on="ds_source_id")
        )
        ruptures["rate"] *= ruptures["plane_weight"] * ruptures["depth_weight"]
        ruptures["ds_rupture_id"] = ids.ds_rupture_id(
            ruptures["ds_source_id"],
            ruptures["magnitude"],
            ruptures["plane_rank"],
            ruptures["depth_rank"],
        )
        return ruptures.sort_values("ds_rupture_id", ignore_index=True)[
            [
                "ds_rupture_id",
                "ds_source_id",
                "lon",
                "lat",
                "upper_seismogenic_depth",
                "lower_seismogenic_depth",
                "magnitude",
                "strike",
                "dip",
                "rake",
                "hypocentre_depth",
                "rate",
            ]
        ]

    def _ranks(
        self,
        table: str,
        columns: str,
        order: str,
        rank: str,
        component: str,
    ) -> pd.DataFrame:
        """Return the rows of a DS source child table with their 1-based rank."""
        frame = self._frame(
            f"""SELECT ds_source_id, {columns}
            FROM {table} JOIN ds_source USING (ds_source_id)
            JOIN component USING (component_id)
            WHERE component.name = :component
            ORDER BY ds_source_id, {order}""",
            component=component,
        )
        frame[rank] = frame.groupby("ds_source_id").cumcount() + 1
        return frame
