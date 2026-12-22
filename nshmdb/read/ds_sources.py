"""Read the DS sources with their MFDs."""

import dataclasses

import pandas as pd

from .. import ids
from . import connection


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
