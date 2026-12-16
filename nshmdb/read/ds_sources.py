"""Read the DS sources with their MFDs."""

import dataclasses

import pandas as pd

from . import connection


@dataclasses.dataclass
class DSSource:
    """A DS source, without its rates.

    Attributes
    ----------
    component : str
        The component.
    ds_source_id : int
        The database ID: ``component_id * 1000000`` plus the number in
        ``nshm_source_id``.
    nshm_source_id : str
        The ID of the NRML DS source (OpenQuake: source id), for example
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
        the DS source is Poisson.
    """

    component: str
    ds_source_id: int
    nshm_source_id: str
    lon: float
    lat: float
    upper_seismogenic_depth: float
    lower_seismogenic_depth: float
    nodal_planes: pd.DataFrame
    hypocentre_depths: pd.DataFrame
    dispersion: float | None


class DSSourceReader(connection.Connection):
    """Read the DS sources."""

    def ds_source(self, ds_source_id: int) -> DSSource:
        """Return one DS source with its nodal planes and hypocentre depths.

        Parameters
        ----------
        ds_source_id : int
            The database ID of the DS source.

        Returns
        -------
        DSSource
            The DS source.

        Raises
        ------
        KeyError
            If the database has no such DS source.
        """
        row = self.connection.execute(
            """SELECT component.name AS component, ds_source.nshm_source_id, ds_source.lon,
                ds_source.lat, ds_source.upper_seismogenic_depth,
                ds_source.lower_seismogenic_depth, ds_source.dispersion
            FROM ds_source
            JOIN component USING (component_id)
            WHERE ds_source.ds_source_id = ?""",
            (ds_source_id,),
        ).fetchone()
        if row is None:
            raise KeyError(f"No DS source with ds_source_id {ds_source_id}.")
        return DSSource(
            row["component"],
            ds_source_id,
            row["nshm_source_id"],
            row["lon"],
            row["lat"],
            row["upper_seismogenic_depth"],
            row["lower_seismogenic_depth"],
            self._frame(
                """SELECT strike, dip, rake, weight FROM ds_nodal_plane
                WHERE ds_source_id = :id ORDER BY strike, dip, rake""",
                id=ds_source_id,
            ),
            self._frame(
                """SELECT depth, weight FROM ds_hypocentre_depth
                WHERE ds_source_id = :id ORDER BY depth""",
                id=ds_source_id,
            ),
            row["dispersion"],
        )

    def ds_sources(self, component: str) -> pd.DataFrame:
        """Return the DS sources of a component, without nodal planes and hypocentre depths.

        Parameters
        ----------
        component : str
            The component.

        Returns
        -------
        pd.DataFrame
            One row per DS source, with the columns ``ds_source_id``,
            ``nshm_source_id``, ``lon``,
            ``lat``, ``upper_seismogenic_depth``, ``lower_seismogenic_depth`` and
            ``dispersion`` (None for a Poisson DS source).
        """
        return self._frame(
            """SELECT ds_source.ds_source_id, ds_source.nshm_source_id,
                ds_source.lon, ds_source.lat,
                ds_source.upper_seismogenic_depth, ds_source.lower_seismogenic_depth,
                ds_source.dispersion
            FROM ds_source
            JOIN component USING (component_id)
            WHERE component.name = :component
            ORDER BY ds_source.ds_source_id""",
            component=component,
        )

    def mfds(
        self,
        component: str | None = None,
        branch_id: int | None = None,
        ds_source_id: int | None = None,
    ) -> pd.DataFrame:
        """Return the MFDs of the DS sources of a component.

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
        ds_source_id : int, optional
            Return the MFD of this DS source only.

        Returns
        -------
        pd.DataFrame
            One row per magnitude bin, with the columns ``ds_source_id``,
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
            WHERE ds_mfd_bin.ds_source_id
                BETWEEN COALESCE(:ds_source_id, 0) AND COALESCE(:ds_source_id, 9223372036854775807)
            GROUP BY ds_mfd_bin.ds_source_id, ds_mfd_bin.magnitude
            ORDER BY ds_mfd_bin.ds_source_id, ds_mfd_bin.magnitude""",
            component=component,
            branch_id=branch_id,
            ds_source_id=ds_source_id,
        )

    def ds_ruptures(
        self,
        component: str | None = None,
        branch_id: int | None = None,
        ds_source_id: int | None = None,
    ) -> pd.DataFrame:
        """Return the DS ruptures of a component.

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

        Parameters
        ----------
        component : str, optional
            The component. Required if `branch_id` is not given. If both are
            given, they must agree.
        branch_id : int, optional
            Use the MFD rates of this branch. By default, use the weighted mean
            rates over all branches of `component`.
        ds_source_id : int, optional
            Return the ruptures of this DS source only.

        Returns
        -------
        pd.DataFrame
            One row per DS rupture, sorted by
            ``ds_rupture_id``, with the columns
            ``ds_rupture_id``, ``ds_source_id``, ``magnitude``,
            ``strike``, ``dip``, ``rake``, ``hypocentre_depth`` and ``rate``.

        Raises
        ------
        ValueError
            If neither `component` nor `branch_id` is given, or the branch is
            not a branch of `component`. Also if a DS source has 10 or more
            nodal planes or hypocentre depths, or a magnitude is not a whole
            number of hundredths.
        KeyError
            If `branch_id` is not a branch.
        """
        component = self._component_name(component, branch_id)
        bins = self.mfds(component, branch_id, ds_source_id)
        hundredths = bins["magnitude"] * 100
        bins["hundredths"] = hundredths.round().astype("int64")
        if ((hundredths - bins["hundredths"]).abs() > 1e-6).any():
            raise ValueError("A magnitude is not a whole number of hundredths.")
        # The ranks come from the sort order: planes by (strike, dip, rake), depths by depth.
        where = """WHERE component.name = :component
            AND ds_source.ds_source_id
                BETWEEN COALESCE(:ds_source_id, 0) AND COALESCE(:ds_source_id, 9223372036854775807)"""
        parameters = {"component": component, "ds_source_id": ds_source_id}
        planes = self._frame(
            f"""SELECT ds_source_id, strike, dip, rake, weight AS plane_weight
            FROM ds_nodal_plane JOIN ds_source USING (ds_source_id)
            JOIN component USING (component_id) {where}
            ORDER BY ds_source_id, strike, dip, rake""",
            **parameters,
        )
        depths = self._frame(
            f"""SELECT ds_source_id, depth AS hypocentre_depth, weight AS depth_weight
            FROM ds_hypocentre_depth JOIN ds_source USING (ds_source_id)
            JOIN component USING (component_id) {where}
            ORDER BY ds_source_id, depth""",
            **parameters,
        )
        planes["plane_rank"] = planes.groupby("ds_source_id").cumcount() + 1
        depths["depth_rank"] = depths.groupby("ds_source_id").cumcount() + 1
        if (planes["plane_rank"] > 9).any() or (depths["depth_rank"] > 9).any():
            raise ValueError("A DS source has 10 or more nodal planes or depths.")
        ruptures = bins.merge(planes, on="ds_source_id").merge(
            depths, on="ds_source_id"
        )
        ruptures["rate"] *= ruptures["plane_weight"] * ruptures["depth_weight"]
        ruptures["ds_rupture_id"] = (
            ruptures["ds_source_id"].astype("int64") * 100_000
            + ruptures["hundredths"] * 100
            + ruptures["plane_rank"] * 10
            + ruptures["depth_rank"]
        )
        return ruptures.sort_values("ds_rupture_id", ignore_index=True)[
            [
                "ds_rupture_id",
                "ds_source_id",
                "magnitude",
                "strike",
                "dip",
                "rake",
                "hypocentre_depth",
                "rate",
            ]
        ]
