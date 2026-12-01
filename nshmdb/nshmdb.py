"""Read the NSHM 2022 source model database.

The terms are defined in ``wiki/Terminology.md`` and the tables in
``wiki/Schema.md``. Objects are identified by their component and their NSHM
ID, because the database IDs change on rebuild. A branch is identified by its
``branch_id`` from `NSHMDB.branches`, which is stable in one database file.

Methods that return one object return a dataclass. Methods that return many
objects return a DataFrame. Rate methods return the weighted mean rates over
the branches of the component, or the rates of one branch.

>>> with NSHMDB("nshmdb.db") as db:
...     rupture = db.rupture("crustal", 71072)
...     faults = rupture.faults
...     rates = db.ruptures("crustal", min_magnitude=7)
"""

import dataclasses
import json
import sqlite3
from pathlib import Path
from types import TracebackType
from typing import Self

import numpy as np
import pandas as pd

from qcore import coordinates, geo
from source_modelling.sources import Fault, Plane

_SECTION_COLUMNS = """fault_section.nshm_id, fault.name AS fault_name, fault_section.name,
    fault_section.trace, fault_section.dip, fault_section.dip_direction, fault_section.rake,
    fault_section.upper_depth, fault_section.lower_depth"""


@dataclasses.dataclass
class FaultSection:
    """A fault section.

    Attributes
    ----------
    nshm_id : int
        The NSHM ID (``FaultID``).
    fault_name : str
        The name of the fault that the fault section is part of.
    name : str
        The name of the fault section.
    trace : np.ndarray
        The top edge of the fault section, as (lon, lat) points, shape (n, 2).
    dip : float
        The dip, in degrees.
    dip_direction : float
        The dip direction, in degrees. Where the NSHM gives none (hikurangi),
        it is 90 degrees clockwise from the direction of the trace.
    rake : float
        The rake, in degrees.
    upper_depth : float
        The depth of the top edge, in km.
    lower_depth : float
        The depth of the bottom edge, in km.
    """

    nshm_id: int
    fault_name: str
    name: str
    trace: np.ndarray
    dip: float
    dip_direction: float
    rake: float
    upper_depth: float
    lower_depth: float

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Self:
        """Create a fault section from a row of ``_SECTION_COLUMNS``.

        Parameters
        ----------
        row : sqlite3.Row
            The row.

        Returns
        -------
        FaultSection
            The fault section.
        """
        trace = np.array(json.loads(row["trace"]))[:, :2]
        dip_direction = row["dip_direction"]
        if dip_direction is None:
            dip_direction = (geo.ll_bearing(*trace[0], *trace[1]) + 90) % 360
        return cls(
            row["nshm_id"],
            row["fault_name"],
            row["name"],
            trace,
            row["dip"],
            dip_direction,
            row["rake"],
            row["upper_depth"],
            row["lower_depth"],
        )

    @property
    def planes(self) -> list[Plane]:
        """Return one plane for each segment of the trace.

        Returns
        -------
        list[Plane]
            The planes, in trace order.
        """
        trace = coordinates.wgs_depth_to_nztm(self.trace[:, ::-1])
        return [
            Plane.from_nztm_trace(
                trace[i : i + 2],
                self.upper_depth,
                self.lower_depth,
                self.dip,
                dip_dir=self.dip_direction,
            )
            for i in range(len(trace) - 1)
        ]


@dataclasses.dataclass
class Rupture:
    """A rupture, without its rates.

    Attributes
    ----------
    component : str
        The component.
    nshm_id : int
        The NSHM ID (``Rupture Index``).
    magnitude : float
        The moment magnitude.
    rake : float
        The rake, in degrees.
    area : float
        The area, in km².
    length : float
        The length, in km.
    sections : list[FaultSection]
        The fault sections, in rupture order.
    """

    component: str
    nshm_id: int
    magnitude: float
    rake: float
    area: float
    length: float
    sections: list[FaultSection]

    @property
    def faults(self) -> dict[str, Fault]:
        """Return the geometry of the rupture, by fault name.

        Crustal: the fault sections of one fault form one `Fault`, with the
        fault name as the key. Some ruptures skip fault sections of a fault.
        Then each connected part of the fault is a `Fault`, with the key
        ``"<fault name> (<n>)"``. Subduction: the fault sections do not
        connect in a line, so each one is a `Fault`, with the key
        ``"<fault name>: <fault section name>"``.

        Returns
        -------
        dict[str, Fault]
            The faults of the rupture, by fault name.
        """
        if self.component != "crustal":
            return {
                f"{section.fault_name}: {section.name}": Fault(section.planes)
                for section in self.sections
            }
        # Fault sections that share a trace end point are in the same part.
        parts: dict[str, list[list[FaultSection]]] = {}
        for section in self.sections:
            fault_parts = parts.setdefault(section.fault_name, [])
            touching = [
                i
                for i, part in enumerate(fault_parts)
                if any(
                    np.isclose(section.trace[[0, -1], None], other.trace[None, [0, -1]])
                    .all(axis=-1)
                    .any()
                    for other in part
                )
            ]
            fault_parts[:] = [
                part for i, part in enumerate(fault_parts) if i not in touching
            ] + [[section, *(other for i in touching for other in fault_parts[i])]]
        return {
            name if len(fault_parts) == 1 else f"{name} ({i + 1})": Fault(
                [plane for section in part for plane in section.planes]
            )
            for name, fault_parts in parts.items()
            for i, part in enumerate(fault_parts)
        }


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


class NSHMDB:
    """A read-only connection to an NSHM database.

    Parameters
    ----------
    db_path : Path or str
        The database file.
    """

    def __init__(self, db_path: Path | str) -> None:
        """Open the database.

        Parameters
        ----------
        db_path : Path or str
            The database file.
        """
        # mode=ro also stops sqlite from creating a missing file.
        self.connection = sqlite3.connect(
            f"{Path(db_path).resolve().as_uri()}?mode=ro", uri=True
        )
        self.connection.row_factory = sqlite3.Row

    def __enter__(self) -> Self:
        """Return the connection.

        Returns
        -------
        NSHMDB
            This connection.
        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the connection.

        Parameters
        ----------
        exc_type : type[BaseException] or None
            The exception type.
        exc_value : BaseException or None
            The exception.
        traceback : TracebackType or None
            The traceback.
        """
        self.close()

    def close(self) -> None:
        """Close the connection."""
        self.connection.close()

    def _frame(self, sql: str, **parameters: str | float | None) -> pd.DataFrame:
        """Run a query and return the result as a DataFrame.

        Parameters
        ----------
        sql : str
            The query, with named parameters.
        **parameters : str, float or None
            The parameter values.

        Returns
        -------
        pd.DataFrame
            The result.
        """
        # pandas-stubs leave out None, but sqlite3 binds it as NULL.
        return pd.read_sql_query(sql, self.connection, params=parameters)  # ty: ignore[invalid-argument-type]

    def branches(self, component: str | None = None) -> pd.DataFrame:
        """Return the branches with their weights and branch parameters.

        Parameters
        ----------
        component : str, optional
            Return the branches of this component only.

        Returns
        -------
        pd.DataFrame
            One row per branch, with the columns ``branch_id``, ``component``,
            ``weight``, ``deformation_model``, ``deformation_model_nshm_id``,
            the other branch parameters and ``nshm_tag``.
        """
        return self._frame(
            """SELECT branch.branch_id, component.name AS component, branch.weight,
                deformation_model.name AS deformation_model,
                deformation_model.nshm_id AS deformation_model_nshm_id,
                branch.time_dependent, branch.b_value, branch.m5_rate,
                branch.scaling_constant, branch.rate_scaling,
                branch.slab_rate_model, branch.slab_depth_surfaces, branch.nshm_tag
            FROM branch
            JOIN component USING (component_id)
            LEFT JOIN deformation_model USING (deformation_model_id)
            WHERE :component IS NULL OR component.name = :component
            ORDER BY branch.branch_id""",
            component=component,
        )

    def paths(self) -> pd.DataFrame:
        """Return the logic tree paths with their weights.

        Returns
        -------
        pd.DataFrame
            One row per path, with the columns ``crustal_branch_id``,
            ``hikurangi_branch_id``, ``puysegur_branch_id``, ``slab_branch_id``
            and ``weight``.
        """
        return self._frame("SELECT * FROM logic_tree_path")

    def rupture(self, component: str, nshm_id: int) -> Rupture:
        """Return one rupture with its fault sections.

        Parameters
        ----------
        component : str
            The component.
        nshm_id : int
            The NSHM ID of the rupture.

        Returns
        -------
        Rupture
            The rupture.

        Raises
        ------
        KeyError
            If the database has no such rupture.
        """
        row = self.connection.execute(
            """SELECT rupture.rupture_id, rupture.magnitude, rupture.rake, rupture.area,
                rupture.length
            FROM rupture
            JOIN component USING (component_id)
            WHERE component.name = ? AND rupture.nshm_id = ?""",
            (component, nshm_id),
        ).fetchone()
        if row is None:
            raise KeyError(f"No {component} rupture with NSHM ID {nshm_id}.")
        sections = self.connection.execute(
            f"""SELECT {_SECTION_COLUMNS}
            FROM rupture_section
            JOIN fault_section USING (fault_section_id)
            JOIN fault USING (fault_id)
            WHERE rupture_section.rupture_id = ?
            ORDER BY rupture_section.position""",
            (row["rupture_id"],),
        )
        return Rupture(
            component,
            nshm_id,
            row["magnitude"],
            row["rake"],
            row["area"],
            row["length"],
            [FaultSection.from_row(section) for section in sections],
        )

    def ruptures(
        self,
        component: str,
        branch_id: int | None = None,
        min_magnitude: float | None = None,
        max_magnitude: float | None = None,
        fault_name: str | None = None,
    ) -> pd.DataFrame:
        """Return the ruptures of a component with their rates.

        A rupture with a zero rate is not returned.

        Parameters
        ----------
        component : str
            The component.
        branch_id : int, optional
            Return the rates of this branch. By default, return the weighted
            mean rates over all branches of the component.
        min_magnitude, max_magnitude : float, optional
            Return the ruptures in this magnitude range only (inclusive).
        fault_name : str, optional
            Return the ruptures that include this fault only.

        Returns
        -------
        pd.DataFrame
            One row per rupture, with the columns ``nshm_id``, ``magnitude``,
            ``rake``, ``area``, ``length`` and ``rate``.
        """
        return self._frame(
            """SELECT rupture.nshm_id, rupture.magnitude, rupture.rake, rupture.area,
                rupture.length, SUM(IIF(:branch_id IS NULL, branch.weight, 1) * rupture_rate.rate) AS rate
            FROM rupture
            JOIN component USING (component_id)
            JOIN rupture_rate USING (rupture_id)
            JOIN branch USING (fault_rate_set_id)
            WHERE component.name = :component
              AND (:branch_id IS NULL OR branch.branch_id = :branch_id)
              AND (:min_magnitude IS NULL OR rupture.magnitude >= :min_magnitude)
              AND (:max_magnitude IS NULL OR rupture.magnitude <= :max_magnitude)
              AND (:fault_name IS NULL OR rupture.rupture_id IN (
                  SELECT rupture_section.rupture_id FROM rupture_section
                  JOIN fault_section USING (fault_section_id)
                  JOIN fault USING (fault_id)
                  WHERE fault.name = :fault_name))
            GROUP BY rupture.rupture_id
            ORDER BY rupture.nshm_id""",
            component=component,
            branch_id=branch_id,
            min_magnitude=min_magnitude,
            max_magnitude=max_magnitude,
            fault_name=fault_name,
        )

    def fault_sections(self, component: str) -> pd.DataFrame:
        """Return the fault sections of a component.

        Parameters
        ----------
        component : str
            The component.

        Returns
        -------
        pd.DataFrame
            One row per fault section, with the columns of `FaultSection`.
        """
        rows = self.connection.execute(
            f"""SELECT {_SECTION_COLUMNS}
            FROM fault_section
            JOIN fault USING (fault_id)
            JOIN component USING (component_id)
            WHERE component.name = ?
            ORDER BY fault_section.nshm_id""",
            (component,),
        )
        return pd.DataFrame(
            [dataclasses.asdict(FaultSection.from_row(row)) for row in rows],
            columns=[field.name for field in dataclasses.fields(FaultSection)],
        )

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
