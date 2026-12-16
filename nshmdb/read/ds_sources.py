"""Read the DS sources with their MFDs."""

import pandas as pd

from .. import ids
from . import connection


class DSSourceReader(connection.Connection):
    """Read the DS sources."""

    def mfds(
        self,
        branch_id: int | None = None,
        component: str | None = None,
    ) -> pd.DataFrame:
        """Return the MFDs of the DS sources of a branch or a component.

        A magnitude bin with a zero rate is not returned.

        Parameters
        ----------
        branch_id : int, optional
            Return the MFDs of this branch. The component is the component of
            the branch.
        component : str, optional
            Return the weighted mean MFDs over all branches of this component.
            The weighted mean rates give the mean hazard of the component,
            because hazard is linear in the rates.

        Exactly one of `branch_id` and `component` must be given.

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

        Parameters
        ----------
        branch_id : int, optional
            Use the MFD rates of this branch. The component is the component of
            the branch.
        component : str, optional
            Use the weighted mean MFD rates over all branches of this
            component. The weighted mean rates give the mean hazard of the
            component, because hazard is linear in the rates.

        Exactly one of `branch_id` and `component` must be given.

        Returns
        -------
        pd.DataFrame
            One row per DS rupture, sorted by
            ``ds_rupture_id``, with the columns
            ``ds_rupture_id``, ``ds_source_id``, ``lon``, ``lat`` (the location of the
            DS source, in degrees), ``magnitude``, ``strike``, ``dip``, ``rake``,
            ``hypocentre_depth`` and ``rate``.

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
            """SELECT ds_source_id, lon, lat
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
