"""Read the fault sources: the fault sections and the ruptures with their rates."""

import dataclasses
import json
import sqlite3
from typing import Self

import numpy as np
import pandas as pd

from nshmdb.read.connection import Connection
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
    def fault_parts(self) -> dict[str, list[FaultSection]]:
        """Return the fault sections of the rupture, grouped by fault name.

        Crustal: the fault sections of one fault form one part, with the
        fault name as the key. Some ruptures skip fault sections of a fault.
        Then each connected part of the fault is a part, with the key
        ``"<fault name> (<n>)"``. Subduction: the fault sections do not
        connect in a line, so each one is a part, with the key
        ``"<fault name>: <fault section name>"``.

        Returns
        -------
        dict[str, list[FaultSection]]
            The fault sections of each part, by fault name.
        """
        if self.component != "crustal":
            return {
                f"{section.fault_name}: {section.name}": [section]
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
            name if len(fault_parts) == 1 else f"{name} ({i + 1})": part
            for name, fault_parts in parts.items()
            for i, part in enumerate(fault_parts)
        }

    @property
    def faults(self) -> dict[str, Fault]:
        """Return the geometry of the rupture, by fault name.

        The keys are the keys of `fault_parts`.

        Returns
        -------
        dict[str, Fault]
            The faults of the rupture, by fault name.
        """
        return {
            name: Fault([plane for section in part for plane in section.planes])
            for name, part in self.fault_parts.items()
        }


class FaultSourceReader(Connection):
    """Read the fault sources."""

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

    def slip_rates(self, component: str, branch_id: int | None = None) -> pd.DataFrame:
        """Return the slip rates of the fault sections of a component.

        Each branch uses the slip rates of its deformation model.

        Parameters
        ----------
        component : str
            The component.
        branch_id : int, optional
            Return the slip rates of this branch. By default, return the
            weighted mean slip rates over all branches of the component.

        Returns
        -------
        pd.DataFrame
            One row per fault section, with the columns ``nshm_id`` and
            ``slip_rate`` (mm/yr).
        """
        return self._frame(
            """SELECT fault_section.nshm_id,
                SUM(IIF(:branch_id IS NULL, branch.weight, 1) * slip_rate.slip_rate) AS slip_rate
            FROM fault_section
            JOIN fault USING (fault_id)
            JOIN component USING (component_id)
            JOIN slip_rate USING (fault_section_id)
            JOIN branch ON branch.deformation_model_id = slip_rate.deformation_model_id
            WHERE component.name = :component
              AND (:branch_id IS NULL OR branch.branch_id = :branch_id)
            GROUP BY fault_section.fault_section_id
            ORDER BY fault_section.nshm_id""",
            component=component,
            branch_id=branch_id,
        )
