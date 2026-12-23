"""Read the fault sources: the fault sections and the ruptures with their rates."""

import dataclasses
import json
import sqlite3
from collections.abc import Sequence
from typing import Self

import numpy as np
import pandas as pd
import pyproj

from qcore import geo
from source_modelling.crs import validate_crs, wgs_depth_to_projected
from source_modelling.sources import Fault, Plane

from .. import constants
from . import connection

NZTM = validate_crs(2193)
"""NZTM (EPSG:2193), the default CRS of the fault geometry."""

_SECTION_COLUMNS = """fault_section.fault_section_id, fault_section.nshm_fault_id, fault.name AS fault_name, fault_section.name,
    fault_section.trace, fault_section.dip, fault_section.dip_direction, fault_section.rake,
    fault_section.upper_depth, fault_section.lower_depth"""


@dataclasses.dataclass(frozen=True)
class RuptureParameters:
    """The finite-rupture parameters that ground-motion models take.

    Attributes
    ----------
    dip : float
        The dip, in degrees: the mean of the plane dips, weighted by plane
        area.
    width : float
        The down-dip width, in km: the mean of the plane widths, weighted by
        plane area.
    ztor : float
        The depth to the top of the rupture, in km: the least depth of any
        plane corner.
    zbot : float
        The depth to the bottom of the rupture, in km: the greatest depth of
        any plane corner.
    hypocentre_depth : float
        The hypocentre depth, in km. The NSHM gives fault ruptures no
        hypocentre, so this is a convention: the mean of the plane
        mid-depths (the mean depth of the four corners), weighted by plane
        area. For a rupture of planes with the same depth range, it is the
        middle of that range.
    """

    dip: float
    width: float
    ztor: float
    zbot: float
    hypocentre_depth: float


def rupture_parameters(planes: Sequence[Plane]) -> RuptureParameters:
    """Return the ground-motion model parameters of a rupture from its planes.

    The weight of a plane is its length times its width, as measured in the
    CRS of the planes.

    Parameters
    ----------
    planes : Sequence[Plane]
        The planes of the rupture, for example of every fault of
        `Rupture.faults_in`.

    Returns
    -------
    RuptureParameters
        The parameters.

    Raises
    ------
    ValueError
        If `planes` is empty.
    """
    if not planes:
        raise ValueError("A rupture needs at least one plane.")
    depth = np.array([plane.bounds[:, 2] for plane in planes]) / 1000.0  # (P, 4) km
    area = np.array([plane.length * plane.width for plane in planes])
    return RuptureParameters(
        dip=float(np.average([plane.dip for plane in planes], weights=area)),
        width=float(np.average([plane.width for plane in planes], weights=area)),
        ztor=float(depth.min()),
        zbot=float(depth.max()),
        hypocentre_depth=float(np.average(depth.mean(axis=1), weights=area)),
    )


@dataclasses.dataclass
class FaultSection:
    """A fault section.

    Attributes
    ----------
    fault_section_id : int
        The database ID: ``component_id * 1000000`` plus ``nshm_fault_id``.
    nshm_fault_id : int
        The GNS ``FaultID``. GNS calls a fault section a "fault". For
        reference only.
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

    fault_section_id: int
    nshm_fault_id: int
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
            row["fault_section_id"],
            row["nshm_fault_id"],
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
        """Return one plane for each segment of the trace, in NZTM.

        Returns
        -------
        list[Plane]
            The planes, in trace order, in NZTM (EPSG:2193). The same as
            ``planes_in(NZTM)``.
        """
        return self.planes_in(NZTM)

    def planes_in(self, crs: pyproj.CRS = NZTM) -> list[Plane]:
        """Return one plane for each segment of the trace, in a given CRS.

        The trace points are projected to `crs`, and `dip_direction` (a
        true bearing) becomes a grid bearing of `crs` at the first point of
        each trace segment. A projection keeps the lengths near its origin,
        so a transverse Mercator CRS centred on the fault gives plane lengths
        and distances closer to the geodesic ones than NZTM does far from
        173°E.

        Parameters
        ----------
        crs : pyproj.CRS, default NZTM
            A projected CRS with metre units.

        Returns
        -------
        list[Plane]
            The planes, in trace order, in `crs`.
        """
        trace = wgs_depth_to_projected(self.trace[:, ::-1], crs)
        return [
            Plane.from_projected_trace(
                trace[i : i + 2],
                self.upper_depth,
                self.lower_depth,
                self.dip,
                dip_dir=self.dip_direction,
                crs=crs,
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
    fault_rupture_id : int
        The database ID: ``component_id * 1000000`` plus ``nshm_rupture_index``.
    nshm_rupture_index : int
        The GNS ``Rupture Index``. For reference only.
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
    fault_rupture_id: int
    nshm_rupture_index: int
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
        if self.component != constants.Component.crustal:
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
        """Return the geometry of the rupture in NZTM, by fault name.

        The keys are the keys of `fault_parts`. The same as
        ``faults_in(NZTM)``.

        Returns
        -------
        dict[str, Fault]
            The faults of the rupture, by fault name.
        """
        return self.faults_in(NZTM)

    def faults_in(self, crs: pyproj.CRS = NZTM) -> dict[str, Fault]:
        """Return the geometry of the rupture in a given CRS, by fault name.

        The keys are the keys of `fault_parts`. The planes are those of
        `FaultSection.planes_in`.

        Parameters
        ----------
        crs : pyproj.CRS, default NZTM
            A projected CRS with metre units.

        Returns
        -------
        dict[str, Fault]
            The faults of the rupture, by fault name.
        """
        return {
            name: Fault([plane for section in part for plane in section.planes_in(crs)])
            for name, part in self.fault_parts.items()
        }

    def parameters(self, crs: pyproj.CRS = NZTM) -> RuptureParameters:
        """Return the ground-motion model parameters of the rupture.

        See `RuptureParameters` for the definitions, including the
        hypocentre depth convention. The depths do not depend on `crs`; the
        dip and width do slightly, because grid lengths do.

        Parameters
        ----------
        crs : pyproj.CRS, default NZTM
            The projected CRS to build the planes in, as for `faults_in`.

        Returns
        -------
        RuptureParameters
            The parameters.
        """
        return rupture_parameters(
            [plane for fault in self.faults_in(crs).values() for plane in fault.planes]
        )


class FaultSourceReader(connection.Connection):
    """Read the fault sources."""

    def rupture(self, fault_rupture_id: int) -> Rupture:
        """Return one rupture with its fault sections.

        Parameters
        ----------
        fault_rupture_id : int
            The database ID of the rupture.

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
            """SELECT component.name AS component, fault_rupture.nshm_rupture_index, fault_rupture.magnitude,
                fault_rupture.rake, fault_rupture.area, fault_rupture.length
            FROM fault_rupture
            JOIN component USING (component_id)
            WHERE fault_rupture.fault_rupture_id = ?""",
            (fault_rupture_id,),
        ).fetchone()
        if row is None:
            raise KeyError(f"No rupture with fault_rupture_id {fault_rupture_id}.")
        sections = self.connection.execute(
            f"""SELECT {_SECTION_COLUMNS}
            FROM fault_rupture_section
            JOIN fault_section USING (fault_section_id)
            JOIN fault USING (fault_id)
            WHERE fault_rupture_section.fault_rupture_id = ?
            ORDER BY fault_rupture_section.position""",
            (fault_rupture_id,),
        )
        return Rupture(
            row["component"],
            fault_rupture_id,
            row["nshm_rupture_index"],
            row["magnitude"],
            row["rake"],
            row["area"],
            row["length"],
            [FaultSection.from_row(section) for section in sections],
        )

    def ruptures(
        self,
        branch_id: int | None = None,
        component: str | None = None,
        min_magnitude: float | None = None,
        max_magnitude: float | None = None,
        fault_name: str | None = None,
    ) -> pd.DataFrame:
        """Return the ruptures of a branch or a component with their rates.

        A rupture with a zero rate is not returned.

        Exactly one of `branch_id` and `component` must be given.

        Parameters
        ----------
        branch_id : int, optional
            Return the rates of this branch. The component is the component of
            the branch.
        component : str, optional
            Return the weighted mean rates over all branches of this component.
            The weighted mean rates give the mean hazard of the component,
            because hazard is linear in the rates.
        min_magnitude, max_magnitude : float, optional
            Return the ruptures in this magnitude range only (inclusive).
        fault_name : str, optional
            Return the ruptures that include this fault only.

        Returns
        -------
        pd.DataFrame
            One row per rupture, with the columns ``fault_rupture_id``,
            ``nshm_rupture_index``, ``magnitude``, ``rake``, ``area``,
            ``length`` and ``rate``.

        Raises
        ------
        ValueError
            If both or neither of `branch_id` and `component` are given.
        KeyError
            If `branch_id` is not a branch.
        """
        component = self._component_name(branch_id, component)
        return self._frame(
            """SELECT fault_rupture.fault_rupture_id, fault_rupture.nshm_rupture_index, fault_rupture.magnitude, fault_rupture.rake, fault_rupture.area,
                fault_rupture.length, SUM(IIF(:branch_id IS NULL, branch.weight, 1) * fault_rupture_rate.rate) AS rate
            FROM fault_rupture
            JOIN component USING (component_id)
            JOIN fault_rupture_rate USING (fault_rupture_id)
            JOIN branch USING (branch_id)
            WHERE component.name = :component
              AND (:branch_id IS NULL OR branch.branch_id = :branch_id)
              AND (:min_magnitude IS NULL OR fault_rupture.magnitude >= :min_magnitude)
              AND (:max_magnitude IS NULL OR fault_rupture.magnitude <= :max_magnitude)
              AND (:fault_name IS NULL OR fault_rupture.fault_rupture_id IN (
                  SELECT fault_rupture_section.fault_rupture_id FROM fault_rupture_section
                  JOIN fault_section USING (fault_section_id)
                  JOIN fault USING (fault_id)
                  WHERE fault.name = :fault_name))
            GROUP BY fault_rupture.fault_rupture_id
            ORDER BY fault_rupture.fault_rupture_id""",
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
            ORDER BY fault_section.fault_section_id""",
            (component,),
        )
        return pd.DataFrame(
            [dataclasses.asdict(FaultSection.from_row(row)) for row in rows],
            columns=[field.name for field in dataclasses.fields(FaultSection)],
        )
