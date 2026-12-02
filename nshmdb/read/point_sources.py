"""Read the point sources with their MFDs."""

import dataclasses

import pandas as pd

from nshmdb.read.connection import Connection


@dataclasses.dataclass
class PointSource:
    """A point source, without its rates.

    Attributes
    ----------
    component : str
        The component.
    nshm_id : str
        The NSHM ID, for example ``cru000001``.
    lon, lat : float
        The location, in degrees.
    upper_seismogenic_depth, lower_seismogenic_depth : float
        The seismogenic depth range, in km.
    magnitude_scaling_relation : str
        The OpenQuake magnitude scaling relation.
    rupture_aspect_ratio : float
        The length to width ratio of the ruptures.
    nodal_planes : pd.DataFrame
        The columns ``strike``, ``dip``, ``rake`` and ``weight``.
    hypocentre_depths : pd.DataFrame
        The columns ``depth`` (km) and ``weight``.
    """

    component: str
    nshm_id: str
    lon: float
    lat: float
    upper_seismogenic_depth: float
    lower_seismogenic_depth: float
    magnitude_scaling_relation: str
    rupture_aspect_ratio: float
    nodal_planes: pd.DataFrame
    hypocentre_depths: pd.DataFrame


class PointSourceReader(Connection):
    """Read the point sources."""

    def point_source(self, component: str, nshm_id: str) -> PointSource:
        """Return one point source with its nodal planes and hypocentre depths.

        Parameters
        ----------
        component : str
            The component.
        nshm_id : str
            The NSHM ID of the point source.

        Returns
        -------
        PointSource
            The point source.

        Raises
        ------
        KeyError
            If the database has no such point source.
        """
        row = self.connection.execute(
            """SELECT point_source.point_source_id, point_source.lon, point_source.lat,
                point_source.upper_seismogenic_depth, point_source.lower_seismogenic_depth,
                point_source.magnitude_scaling_relation, point_source.rupture_aspect_ratio
            FROM point_source
            JOIN component USING (component_id)
            WHERE component.name = ? AND point_source.nshm_id = ?""",
            (component, nshm_id),
        ).fetchone()
        if row is None:
            raise KeyError(f"No {component} point source with NSHM ID {nshm_id}.")
        return PointSource(
            component,
            nshm_id,
            row["lon"],
            row["lat"],
            row["upper_seismogenic_depth"],
            row["lower_seismogenic_depth"],
            row["magnitude_scaling_relation"],
            row["rupture_aspect_ratio"],
            self._frame(
                """SELECT strike, dip, rake, weight FROM nodal_plane
                WHERE point_source_id = :id ORDER BY strike, dip, rake""",
                id=row["point_source_id"],
            ),
            self._frame(
                """SELECT depth, weight FROM hypocentre_depth
                WHERE point_source_id = :id ORDER BY depth""",
                id=row["point_source_id"],
            ),
        )

    def point_sources(self, component: str) -> pd.DataFrame:
        """Return the point sources of a component, without nodal planes and hypocentre depths.

        Parameters
        ----------
        component : str
            The component.

        Returns
        -------
        pd.DataFrame
            One row per point source, with the columns ``nshm_id``, ``lon``,
            ``lat``, ``upper_seismogenic_depth``, ``lower_seismogenic_depth``,
            ``magnitude_scaling_relation`` and ``rupture_aspect_ratio``.
        """
        return self._frame(
            """SELECT point_source.nshm_id, point_source.lon, point_source.lat,
                point_source.upper_seismogenic_depth, point_source.lower_seismogenic_depth,
                point_source.magnitude_scaling_relation, point_source.rupture_aspect_ratio
            FROM point_source
            JOIN component USING (component_id)
            WHERE component.name = :component
            ORDER BY point_source.nshm_id""",
            component=component,
        )

    def mfds(
        self,
        component: str,
        branch_id: int | None = None,
        nshm_id: str | None = None,
    ) -> pd.DataFrame:
        """Return the MFDs of the point sources of a component.

        A magnitude bin with a zero rate is not returned.

        Parameters
        ----------
        component : str
            The component.
        branch_id : int, optional
            Return the MFDs of this branch. By default, return the weighted
            mean MFDs over all branches of the component.
        nshm_id : str, optional
            Return the MFD of this point source only.

        Returns
        -------
        pd.DataFrame
            One row per magnitude bin, with the columns ``nshm_id``,
            ``magnitude`` (bin centre) and ``rate``.
        """
        return self._frame(
            """WITH rate_set_weight AS (
                -- Branches share point source rate sets: sum their weights once.
                SELECT point_source_rate_set_id,
                    SUM(IIF(:branch_id IS NULL, weight, 1)) AS weight
                FROM branch
                WHERE :branch_id IS NULL OR branch_id = :branch_id
                GROUP BY point_source_rate_set_id)
            SELECT point_source.nshm_id, mfd_bin.magnitude,
                SUM(rate_set_weight.weight * mfd_bin.rate) AS rate
            FROM point_source
            JOIN component USING (component_id)
            JOIN mfd_bin USING (point_source_id)
            JOIN rate_set_weight USING (point_source_rate_set_id)
            WHERE component.name = :component
              AND (:nshm_id IS NULL OR point_source.nshm_id = :nshm_id)
            GROUP BY point_source.point_source_id, mfd_bin.magnitude
            ORDER BY point_source.nshm_id, mfd_bin.magnitude""",
            component=component,
            branch_id=branch_id,
            nshm_id=nshm_id,
        )
