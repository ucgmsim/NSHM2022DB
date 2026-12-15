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

    def point_source_ruptures(
        self,
        component: str | None = None,
        branch_id: int | None = None,
        point_source_id: int | None = None,
    ) -> pd.DataFrame:
        """Return the point source ruptures of a component.

        A point source rupture (OpenQuake sense) is one combination of an MFD
        bin magnitude, a nodal plane and a hypocentre depth of a point source.
        Its rate is the MFD rate times the nodal plane weight times the
        hypocentre depth weight.

        The ``point_source_rupture_id`` is::

            point_source_id * 100_000
            + round(magnitude * 100) * 100
            + plane_rank * 10
            + depth_rank

        `plane_rank` is the 1-based rank of the nodal plane in its point
        source, sorted by (strike, dip, rake). `depth_rank` is the 1-based rank
        of the hypocentre depth, sorted by depth. For example, point source
        1000001 at magnitude 5.05 with plane rank 1 and depth rank 2 has the ID
        100000150512. The ID is stable for a given ``nshm_version`` and
        ``schema_version``.

        Parameters
        ----------
        component : str, optional
            The component. Required if `branch_id` is not given. If both are
            given, they must agree.
        branch_id : int, optional
            Use the MFD rates of this branch. By default, use the weighted mean
            rates over all branches of `component`.
        point_source_id : int, optional
            Return the ruptures of this point source only.

        Returns
        -------
        pd.DataFrame
            One row per point source rupture, sorted by
            ``point_source_rupture_id``, with the columns
            ``point_source_rupture_id``, ``point_source_id``, ``magnitude``,
            ``strike``, ``dip``, ``rake``, ``hypocentre_depth`` and ``rate``.

        Raises
        ------
        ValueError
            If neither `component` nor `branch_id` is given, or the branch is
            not a branch of `component`. Also if a point source has 10 or more
            nodal planes or hypocentre depths, or a magnitude is not a whole
            number of hundredths.
        KeyError
            If `branch_id` is not a branch.
        """
        component = self._component_name(component, branch_id)
        bins = self.mfds(component, branch_id, point_source_id)
        hundredths = bins["magnitude"] * 100
        bins["hundredths"] = hundredths.round().astype("int64")
        if ((hundredths - bins["hundredths"]).abs() > 1e-6).any():
            raise ValueError("A magnitude is not a whole number of hundredths.")
        # The ranks come from the sort order: planes by (strike, dip, rake), depths by depth.
        where = """WHERE component.name = :component
            AND point_source.point_source_id
                BETWEEN COALESCE(:point_source_id, 0) AND COALESCE(:point_source_id, 9223372036854775807)"""
        parameters = {"component": component, "point_source_id": point_source_id}
        planes = self._frame(
            f"""SELECT point_source_id, strike, dip, rake, weight AS plane_weight
            FROM nodal_plane JOIN point_source USING (point_source_id)
            JOIN component USING (component_id) {where}
            ORDER BY point_source_id, strike, dip, rake""",
            **parameters,
        )
        depths = self._frame(
            f"""SELECT point_source_id, depth AS hypocentre_depth, weight AS depth_weight
            FROM hypocentre_depth JOIN point_source USING (point_source_id)
            JOIN component USING (component_id) {where}
            ORDER BY point_source_id, depth""",
            **parameters,
        )
        planes["plane_rank"] = planes.groupby("point_source_id").cumcount() + 1
        depths["depth_rank"] = depths.groupby("point_source_id").cumcount() + 1
        if (planes["plane_rank"] > 9).any() or (depths["depth_rank"] > 9).any():
            raise ValueError("A point source has 10 or more nodal planes or depths.")
        ruptures = bins.merge(planes, on="point_source_id").merge(
            depths, on="point_source_id"
        )
        ruptures["rate"] *= ruptures["plane_weight"] * ruptures["depth_weight"]
        ruptures["point_source_rupture_id"] = (
            ruptures["point_source_id"].astype("int64") * 100_000
            + ruptures["hundredths"] * 100
            + ruptures["plane_rank"] * 10
            + ruptures["depth_rank"]
        )
        return ruptures.sort_values("point_source_rupture_id", ignore_index=True)[
            [
                "point_source_rupture_id",
                "point_source_id",
                "magnitude",
                "strike",
                "dip",
                "rake",
                "hypocentre_depth",
                "rate",
            ]
        ]
