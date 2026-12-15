"""Read the point sources with their MFDs."""

import dataclasses

import pandas as pd

from . import connection


@dataclasses.dataclass
class PointSource:
    """A point source, without its rates.

    Attributes
    ----------
    component : str
        The component.
    point_source_id : int
        The database ID: ``component_id * 1000000`` plus the number in
        ``nshm_source_id``.
    nshm_source_id : str
        The ID of the NRML point source (OpenQuake: source id), for example
        ``cru000001``. For reference only.
    lon, lat : float
        The location, in degrees.
    upper_seismogenic_depth, lower_seismogenic_depth : float
        The seismogenic depth range, in km.
    nodal_planes : pd.DataFrame
        The columns ``strike``, ``dip``, ``rake`` and ``weight``.
    hypocentre_depths : pd.DataFrame
        The columns ``depth`` (km) and ``weight``.
    dispersion : float or None
        The dispersion of the negative binomial occurrence model. None means
        the point source is Poisson.
    """

    component: str
    point_source_id: int
    nshm_source_id: str
    lon: float
    lat: float
    upper_seismogenic_depth: float
    lower_seismogenic_depth: float
    nodal_planes: pd.DataFrame
    hypocentre_depths: pd.DataFrame
    dispersion: float | None


class PointSourceReader(connection.Connection):
    """Read the point sources."""

    def point_source(self, point_source_id: int) -> PointSource:
        """Return one point source with its nodal planes and hypocentre depths.

        Parameters
        ----------
        point_source_id : int
            The database ID of the point source.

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
            """SELECT component.name AS component, point_source.nshm_source_id, point_source.lon,
                point_source.lat, point_source.upper_seismogenic_depth,
                point_source.lower_seismogenic_depth, point_source.dispersion
            FROM point_source
            JOIN component USING (component_id)
            WHERE point_source.point_source_id = ?""",
            (point_source_id,),
        ).fetchone()
        if row is None:
            raise KeyError(f"No point source with point_source_id {point_source_id}.")
        return PointSource(
            row["component"],
            point_source_id,
            row["nshm_source_id"],
            row["lon"],
            row["lat"],
            row["upper_seismogenic_depth"],
            row["lower_seismogenic_depth"],
            self._frame(
                """SELECT strike, dip, rake, weight FROM nodal_plane
                WHERE point_source_id = :id ORDER BY strike, dip, rake""",
                id=point_source_id,
            ),
            self._frame(
                """SELECT depth, weight FROM hypocentre_depth
                WHERE point_source_id = :id ORDER BY depth""",
                id=point_source_id,
            ),
            row["dispersion"],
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
            One row per point source, with the columns ``point_source_id``,
            ``nshm_source_id``, ``lon``,
            ``lat``, ``upper_seismogenic_depth``, ``lower_seismogenic_depth`` and
            ``dispersion`` (None for a Poisson point source).
        """
        return self._frame(
            """SELECT point_source.point_source_id, point_source.nshm_source_id,
                point_source.lon, point_source.lat,
                point_source.upper_seismogenic_depth, point_source.lower_seismogenic_depth,
                point_source.dispersion
            FROM point_source
            JOIN component USING (component_id)
            WHERE component.name = :component
            ORDER BY point_source.point_source_id""",
            component=component,
        )

    def mfds(
        self,
        component: str | None = None,
        branch_id: int | None = None,
        point_source_id: int | None = None,
    ) -> pd.DataFrame:
        """Return the MFDs of the point sources of a component.

        A magnitude bin with a zero rate is not returned.

        Parameters
        ----------
        component : str, optional
            The component. Required if `branch_id` is not given. If both are
            given, they must agree.
        branch_id : int, optional
            Return the MFDs of this branch. The component is the component of
            the branch. By default, return the weighted mean MFDs over all
            branches of `component`.
        point_source_id : int, optional
            Return the MFD of this point source only.

        Returns
        -------
        pd.DataFrame
            One row per magnitude bin, with the columns ``point_source_id``,
            ``magnitude`` (bin centre) and ``rate``.

        Raises
        ------
        ValueError
            If neither `component` nor `branch_id` is given, or the branch is
            not a branch of `component`.
        KeyError
            If `branch_id` is not a branch.
        """
        component = self._component_name(component, branch_id)
        return self._frame(
            """WITH rate_set_weight AS (
                -- Branches share point source rate sets: sum their weights once.
                SELECT point_source_rate_set_id,
                    SUM(IIF(:branch_id IS NULL, weight, 1)) AS weight
                FROM branch
                JOIN component USING (component_id)
                WHERE component.name = :component
                  AND (:branch_id IS NULL OR branch_id = :branch_id)
                GROUP BY point_source_rate_set_id)
            -- Start from the rate sets so that SQLite searches the mfd_bin primary key.
            -- Rate sets belong to one component, so no filter on the component is needed.
            SELECT mfd_bin.point_source_id, mfd_bin.magnitude,
                SUM(rate_set_weight.weight * mfd_bin.rate) AS rate
            FROM rate_set_weight
            JOIN mfd_bin USING (point_source_rate_set_id)
            WHERE mfd_bin.point_source_id
                BETWEEN COALESCE(:point_source_id, 0) AND COALESCE(:point_source_id, 9223372036854775807)
            GROUP BY mfd_bin.point_source_id, mfd_bin.magnitude
            ORDER BY mfd_bin.point_source_id, mfd_bin.magnitude""",
            component=component,
            branch_id=branch_id,
            point_source_id=point_source_id,
        )
