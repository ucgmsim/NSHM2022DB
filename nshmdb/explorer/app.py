"""An interactive map of an NSHM database.

Run ``nshmdb-explorer nshmdb.db``. ``wiki/Explorer.md`` describes the views.
"""

import functools
from pathlib import Path
from typing import Annotated

import numpy as np
import pandas as pd
import panel as pn
import param
import pydeck as pdk
import typer
from bokeh.models import (
    NumberFormatter,
    PrintfTickFormatter,
    ScientificFormatter,
    Span,
)
from bokeh.palettes import Viridis256
from bokeh.plotting import figure

from nshmdb.nshmdb import NSHMDB, FaultSection
from qcore import coordinates

FAULT_COMPONENTS = ["crustal", "hikurangi", "puysegur"]
COMPONENTS = [*FAULT_COMPONENTS, "slab"]
VIRIDIS = np.array([[int(c[i : i + 2], 16) for i in (1, 3, 5)] for c in Viridis256])
GREY = [170, 170, 170]
# One colour per component (the first four validated categorical slots). Black is the total.
COLOURS = dict(zip(COMPONENTS, ["#257de0", "#f47230", "#00b894", "#f2a600"]))
RGB = {c: [int(h[i : i + 2], 16) for i in (1, 3, 5)] for c, h in COLOURS.items()}
INK = "#191919"
NZ = pdk.ViewState(latitude=-41.5, longitude=174, zoom=4.6)
# Rates in scientific notation, other floats with 2 decimals.
TABLE = dict(
    disabled=True,
    show_index=False,
    sizing_mode="stretch_width",
    formatters={
        "nshm_id": {"type": "plaintext"},
        "rate": ScientificFormatter(precision=2, power_limit_low=0),
    }
    | {
        column: NumberFormatter(format="0.00")
        for column in (
            "magnitude",
            "length",
            "area",
            "rrup",
            "distance",
            "lat",
            "lon",
            "slip_rate",
            "slip_rate_std",
        )
    },
)


def colours(rates: pd.Series) -> tuple[np.ndarray, str]:
    """Colour rates on a log scale, with grey for a zero rate.

    Parameters
    ----------
    rates : pd.Series
        The rates.

    Returns
    -------
    np.ndarray
        The RGB colours, shape (n, 3).
    str
        An HTML legend of the colour scale.
    """
    log = np.log10(rates.where(rates > 0))
    low, high = log.quantile([0.02, 0.98]).fillna(0)
    index = ((log - low) / ((high - low) or 1)).clip(0, 1) * 255
    rgb = np.where(
        index.isna().to_numpy()[:, None], GREY, VIRIDIS[index.fillna(0).astype(int)]
    )
    gradient = ", ".join(Viridis256[::32])
    legend = (
        f"<div style='display:flex;gap:6px;align-items:center'>{10**low:.1e}"
        f"<div style='flex:1;height:10px;background:linear-gradient(to right, {gradient})'></div>"
        f"{10**high:.1e} /yr</div>"
    )
    return rgb, legend


def mfd_figure(
    title: str, faint: pd.DataFrame, bold: pd.DataFrame, cumulative: bool
) -> figure:
    """Plot MFDs on a log scale.

    Parameters
    ----------
    title : str
        The title.
    faint : pd.DataFrame
        MFDs to draw as thin grey lines (for example one per branch), with
        the magnitude as the index and one column per MFD.
    bold : pd.DataFrame
        MFDs to draw as thick lines with a legend, in the same format. A
        column that starts with a component name has the colour of the
        component, and is dashed if it ends with "point sources". Other
        columns are black.
    cumulative : bool
        If True, plot the rate of magnitude M or larger.

    Returns
    -------
    figure
        The plot.
    """
    plot = figure(
        title=title,
        y_axis_type="log",
        height=280,
        sizing_mode="stretch_width",
        x_axis_label="Magnitude",
        y_axis_label="Rate of M or larger (/yr)" if cumulative else "Rate (/yr)",
        toolbar_location=None,
    )
    plot.grid.grid_line_alpha = 0.4
    for frame, faint_lines in ((faint, True), (bold, False)):
        frame = frame.sort_index(ascending=False)
        frame = (frame.cumsum() if cumulative else frame).where(lambda x: x > 0)
        for column in frame.columns:
            if faint_lines:
                plot.line(frame.index, frame[column], color="#d0d0d0")
            else:
                plot.line(
                    frame.index,
                    frame[column],
                    color=COLOURS.get(str(column).split()[0], INK),
                    line_dash="dashed"
                    if str(column).endswith("point sources")
                    else "solid",
                    line_width=2,
                    legend_label=str(column),
                )
    if bold.shape[1] > 1:
        # Below the plot, so that it does not cover the lines.
        plot.add_layout(plot.legend[0], "below")
        plot.legend.ncols = 3
        plot.height += 30 * (bold.shape[1] // 3 + 1)
    elif bold.shape[1]:
        plot.legend.location = "bottom_left"
    return plot


def fault_layers(
    sections: pd.DataFrame, opacity: float
) -> tuple[dict[str, pd.DataFrame], list]:
    """Return the map layers of fault sections.

    Crustal fault sections are lines along the trace. Subduction fault
    sections are the surface projections of their planes.

    Parameters
    ----------
    sections : pd.DataFrame
        The fault sections, with the columns of `Data.sections` and the
        columns name, label, r, g and b.
    opacity : float
        The opacity of the subduction fault sections.

    Returns
    -------
    dict[str, pd.DataFrame]
        The data of each layer, by layer ID. A click on the map gives the
        row index in this data.
    list
        The layers.
    """
    columns = ["component", "nshm_id", "name", "label", "r", "g", "b"]
    frames = {
        "subduction_faults": sections.loc[
            sections["component"] != "crustal", [*columns, "polygons"]
        ].explode("polygons"),
        "crustal_faults": sections.loc[
            sections["component"] == "crustal", [*columns, "path"]
        ],
    }
    return frames, [
        pdk.Layer(
            "PolygonLayer",
            frames["subduction_faults"],
            id="subduction_faults",
            get_polygon="polygons",
            get_fill_color="[r, g, b]",
            position_format="XY",
            opacity=opacity,
            pickable=True,
        ),
        pdk.Layer(
            "PathLayer",
            frames["crustal_faults"],
            id="crustal_faults",
            get_path="path",
            get_color="[r, g, b]",
            width_min_pixels=3,
            pickable=True,
        ),
    ]


def side_by_side(left: list, right: list) -> pn.Row:
    """Return two columns of equal width.

    Parameters
    ----------
    left, right : list
        The objects of each column.

    Returns
    -------
    pn.Row
        The columns.
    """
    return pn.Row(
        pn.Column(*left, sizing_mode="stretch_width"),
        pn.Column(*right, sizing_mode="stretch_width"),
        sizing_mode="stretch_width",
    )


def draw(pane: pn.pane.DeckGL, layers: list, view: pdk.ViewState | None = None) -> None:
    """Draw layers on a map, and keep the view of the map if no view is given.

    Parameters
    ----------
    pane : pn.pane.DeckGL
        The map.
    layers : list
        The pydeck layers.
    view : pdk.ViewState or None
        The view.
    """
    if view is None and pane.view_state:
        view = pdk.ViewState(
            **{
                key: pane.view_state[key]
                for key in ("latitude", "longitude", "zoom", "pitch", "bearing")
            }
        )
    pane.object = pdk.Deck(
        layers=layers,
        initial_view_state=view or NZ,
        map_provider="carto",
        map_style="light",
        tooltip={"html": "<b>{name}</b><br/>{label}"},
    )


class Data:
    """The tables that the explorer shows, loaded once and shared by all sessions."""

    def __init__(self, db_path: Path) -> None:
        """Load the tables.

        Parameters
        ----------
        db_path : Path
            The database file.
        """
        # Panel runs sessions in other threads, so each query opens its own connection.
        self.db_path = db_path
        db = NSHMDB(db_path)
        sql = functools.partial(pd.read_sql_query, con=db.connection)
        self.branches = db.branches()
        self.weights = self.branches.set_index("branch_id")["weight"]
        self.ruptures = pd.concat(
            {c: db.ruptures(c).set_index("nshm_id") for c in FAULT_COMPONENTS},
            names=["component"],
        ).drop(columns="rate")
        self.rupture_rates = sql(
            """SELECT component.name AS component, rupture.nshm_id, branch.branch_id,
                rupture_rate.rate
            FROM rupture_rate
            JOIN rupture USING (rupture_id)
            JOIN component USING (component_id)
            JOIN branch USING (fault_rate_set_id)""",
            index_col=["component", "nshm_id"],
        )
        self.rupture_sections = sql(
            """SELECT component.name AS component, rupture.nshm_id AS rupture,
                fault_section.nshm_id AS section
            FROM rupture_section
            JOIN rupture USING (rupture_id)
            JOIN component USING (component_id)
            JOIN fault_section USING (fault_section_id)"""
        )
        self.sections = pd.concat(
            {c: db.fault_sections(c) for c in FAULT_COMPONENTS}, names=["component"]
        )
        self.sections["planes"] = [
            FaultSection(*row).planes for row in self.sections.itertuples(index=False)
        ]
        self.sections = self.sections.reset_index(0).set_index(["component", "nshm_id"])
        self.sections["polygons"] = self.sections["planes"].map(
            lambda planes: [
                [[lon % 360, lat] for lat, lon, _ in plane.corners] for plane in planes
            ]
        )
        self.sections["path"] = self.sections["trace"].map(lambda t: t.tolist())
        # Subduction fault section names start with the fault name.
        self.sections["title"] = [
            name if name.startswith(fault) else f"{fault}: {name}"
            for fault, name in zip(self.sections["fault_name"], self.sections["name"])
        ]
        self.slip_rates = sql(
            """SELECT component.name AS component, fault_section.nshm_id,
                deformation_model.name AS deformation_model,
                deformation_model.nshm_id AS deformation_model_nshm_id, slip_rate.slip_rate,
                slip_rate.slip_rate_std
            FROM slip_rate
            JOIN deformation_model USING (deformation_model_id)
            JOIN component USING (component_id)
            JOIN fault_section USING (fault_section_id)""",
            index_col=["component", "nshm_id"],
        )
        self.point_sources = pd.concat(
            {c: db.point_sources(c).set_index("nshm_id") for c in COMPONENTS},
            names=["component"],
        )
        self.point_sources["lon"] %= 360
        self.point_sources[["y", "x"]] = coordinates.wgs_depth_to_nztm(
            self.point_sources[["lat", "lon"]].to_numpy()
        )
        db.close()

    def rupture_rate(self, component: str, branch_id: int | None) -> pd.Series:
        """Return the rupture rates of a branch, or the weighted mean rates.

        Parameters
        ----------
        component : str
            The component.
        branch_id : int or None
            The branch, or None for the weighted mean.

        Returns
        -------
        pd.Series
            The rate, by rupture NSHM ID. A rupture with a zero rate is missing.
        """
        rates = self.rupture_rates.loc[component]
        if branch_id is None:
            return (
                (rates["rate"] * rates["branch_id"].map(self.weights))
                .groupby(level=0)
                .sum()
            )
        return rates.loc[rates["branch_id"] == branch_id, "rate"]

    @functools.cache
    def mfds(self, component: str, branch_id: int | None) -> pd.DataFrame:
        """Return the point source MFDs of a branch, or the weighted mean MFDs.

        Parameters
        ----------
        component : str
            The component.
        branch_id : int or None
            The branch, or None for the weighted mean.

        Returns
        -------
        pd.DataFrame
            The result of `NSHMDB.mfds`.
        """
        with NSHMDB(self.db_path) as db:
            return db.mfds(component, branch_id)

    @functools.lru_cache(maxsize=8)
    def section_rrup(self, lat: float, lon: float) -> pd.Series:
        """Return the distance from a site to each fault section.

        Parameters
        ----------
        lat, lon : float
            The site, at the surface.

        Returns
        -------
        pd.Series
            The rupture distance (Rrup) in km, by (component, fault section
            NSHM ID).
        """
        site = np.array([lat, lon, 0.0])
        return self.sections["planes"].map(
            lambda planes: min(plane.rrup_distance(site) for plane in planes) / 1000
        )


class Explorer:
    """One browser session of the explorer."""

    def __init__(self, data: Data) -> None:
        """Create the widgets and the layout.

        Parameters
        ----------
        data : Data
            The tables.
        """
        self.data = data
        self.branch = {
            c: pn.widgets.Select(
                label=c.capitalize(),
                options={"Weighted mean": None}
                | {
                    f"{b.branch_id}: {b.nshm_tag} (weight {b.weight:.3f})": b.branch_id
                    for b in data.branches[data.branches["component"] == c].itertuples()
                },
            )
            for c in COMPONENTS
        }
        self.min_magnitude = pn.widgets.FloatSlider(
            label="Point source rate of M ≥", start=5, end=8, step=0.1, value=6
        )
        self.layers = pn.widgets.CheckButtonGroup(
            options=["Fault sections", *(f"{c} point sources" for c in COMPONENTS)],
            value=["Fault sections"],
            color="primary",
            variant="outline",
        )
        self.lat = pn.widgets.FloatInput(label="Latitude", value=-43.53, step=0.01)
        self.lon = pn.widgets.FloatInput(label="Longitude", value=172.63, step=0.01)
        self.distance = pn.widgets.FloatSlider(
            label="Distance (km)", start=5, end=300, step=5, value=30
        )
        self.legend = pn.pane.HTML(width=560)
        self.map = pn.pane.DeckGL(sizing_mode="stretch_width", height=650)
        self.site_map = pn.pane.DeckGL(sizing_mode="stretch_width", height=550)
        self.rupture_map = pn.pane.DeckGL(sizing_mode="stretch_width", height=460)
        self.layer_data: dict[str, pd.DataFrame] = {}
        self.selected: tuple[str, str, int | str] | None = None
        self.rupture: tuple[str, int] | None = None
        self.detail = pn.Column(
            "*Click a fault section or a point source on the map.*",
            sizing_mode="stretch_width",
        )
        self.rupture_detail = pn.Column(
            "*No rupture is selected. Click a row in a rupture table on the "
            "Sources or Site tab.*",
            sizing_mode="stretch_width",
        )
        self.site = pn.Column(sizing_mode="stretch_width")
        for widget in [*self.branch.values(), self.min_magnitude, self.layers]:
            widget.param.watch(self.update, "value")
        for widget in (self.lat, self.lon, self.distance):
            widget.param.watch(lambda event: self.show_site(), "value")
        self.map.param.watch(self.on_click, "click_state")
        self.site_map.param.watch(self.on_site_click, "click_state")

        def page(description: str, *objects: object) -> pn.Column:
            return pn.Column(
                pn.pane.Markdown(description, styles={"color": "#555"}),
                *objects,
                sizing_mode="stretch_width",
            )

        self.tabs = pn.Tabs(
            (
                "Sources",
                page(
                    "The fault sections and point sources, coloured by rate. Hover "
                    "over a source to see its rate. Click it to show its details.",
                    self.layers,
                    self.map,
                    self.legend,
                    self.detail,
                ),
            ),
            (
                "Site",
                page(
                    "The sources near a site. Click the map or type the coordinates "
                    "to move the site.",
                    pn.Row(self.lat, self.lon, self.distance),
                    self.site_map,
                    self.site,
                ),
            ),
            (
                "Rupture",
                page(
                    "One rupture: its fault sections and the spread of its rate "
                    "across the branches.",
                    self.rupture_map,
                    self.rupture_detail,
                ),
            ),
            (
                "Logic tree",
                page(
                    "The branches of each component, with their weights and "
                    "parameters. Select the branches in the sidebar.",
                    pn.widgets.Tabulator(data.branches, groupby=["component"], **TABLE),
                ),
            ),
            dynamic=False,
            sizing_mode="stretch_width",
        )
        self.layout = pn.template.FastListTemplate(
            title="NSHM 2022 explorer",
            header_background="#1f3a4d",
            accent_base_color="#257de0",
            sidebar=[
                "### Rates",
                "All tabs use these settings. *Weighted mean* is the mean over the "
                "branches of the component, with the logic tree weights.",
                *self.branch.values(),
                self.min_magnitude,
            ],
            main=[self.tabs],
            sidebar_width=320,
        )
        self.update()

    def branch_label(self, component: str) -> str:
        """Return the label of the selected branch of a component.

        Parameters
        ----------
        component : str
            The component.

        Returns
        -------
        str
            ``"Weighted mean"`` or ``"Branch <id>"``.
        """
        branch_id = self.branch[component].value
        return "Weighted mean" if branch_id is None else f"Branch {branch_id}"

    def point_source_rates(self, component: str) -> pd.Series:
        """Return the rate of M ≥ the slider magnitude of each point source.

        Parameters
        ----------
        component : str
            The component.

        Returns
        -------
        pd.Series
            The rate, by point source NSHM ID, with 0 for no rate.
        """
        mfds = self.data.mfds(component, self.branch[component].value)
        return (
            # The tolerance is for float bin centres, not half a bin width.
            mfds[mfds["magnitude"] >= self.min_magnitude.value - 1e-6]
            .groupby("nshm_id")["rate"]
            .sum()
            .reindex(self.data.point_sources.loc[component].index, fill_value=0)
        )

    def rupture_rate(self, component: str) -> pd.Series:
        """Return the rupture rates of the selected branch of a component.

        Parameters
        ----------
        component : str
            The component.

        Returns
        -------
        pd.Series
            The rate, by rupture NSHM ID.
        """
        return self.data.rupture_rate(component, self.branch[component].value)

    def rupture_sections(self) -> pd.DataFrame:
        """Return the fault sections of the selected rupture, one row per plane.

        Returns
        -------
        pd.DataFrame
            The rows of `Data.sections`, exploded by polygon. Empty if no
            rupture is selected.
        """
        if not self.rupture:
            return pd.DataFrame(columns=["name", "label", "polygons"])
        component, nshm_id = self.rupture
        ids = self.data.rupture_sections.query(
            "component == @component and rupture == @nshm_id"
        )["section"]
        return (
            self.data.sections.loc[component]
            .loc[ids]
            .reset_index()
            .assign(
                component=component,
                name=lambda x: x["title"],
                label=lambda x: (
                    component + " fault section " + x["nshm_id"].astype(str)
                ),
            )
            .explode("polygons")
        )

    def rupture_layer(self) -> pdk.Layer:
        """Return the map layer of the selected rupture, in red.

        Returns
        -------
        pdk.Layer
            The planes of the fault sections of the rupture.
        """
        return pdk.Layer(
            "PolygonLayer",
            self.rupture_sections()[["name", "label", "polygons"]],
            id="rupture",
            get_polygon="polygons",
            position_format="XY",
            get_fill_color=[230, 30, 30, 90],
            get_line_color=[230, 30, 30],
            line_width_min_pixels=2,
            pickable=True,
        )

    def update(self, *events: object) -> None:
        """Redraw all tabs.

        Parameters
        ----------
        *events : object
            The widget events (not used).
        """
        data = self.data
        layers, legends, self.layer_data = [], [], {}
        if "Fault sections" in self.layers.value:
            rates = pd.concat(
                {
                    c: data.rupture_sections[data.rupture_sections["component"] == c]
                    .assign(rate=lambda x: x["rupture"].map(self.rupture_rate(c)))
                    .groupby("section")["rate"]
                    .sum()
                    for c in FAULT_COMPONENTS
                },
                names=["component", "nshm_id"],
            ).reindex(data.sections.index, fill_value=0)
            sections = data.sections.assign(
                rate=rates,
                name=data.sections["title"],
                label=rates.map(lambda r: f"Participation rate {r:.2e} /yr"),
            ).reset_index()
            sections[["r", "g", "b"]], legend = colours(sections["rate"])
            legends.append(
                "Fault section participation rate: the sum of the rates of the "
                f"ruptures that include the fault section.{legend}"
            )
            self.layer_data, layers = fault_layers(sections, 0.5)
        for c in COMPONENTS:
            if f"{c} point sources" not in self.layers.value:
                continue
            rates = self.point_source_rates(c)
            points = data.point_sources.loc[c].assign(
                component=c,
                rate=rates,
                name=lambda x: c + " " + x.index,
                label=rates.map(
                    lambda r: f"Rate of M ≥ {self.min_magnitude.value:.1f}: {r:.2e} /yr"
                ),
            )
            points[["r", "g", "b"]], legend = colours(points["rate"])
            legends.append(
                f"{c.capitalize()} point source rate of M ≥ "
                f"{self.min_magnitude.value:.1f}.{legend}"
            )
            self.layer_data[f"{c}_points"] = points.reset_index()[
                ["component", "nshm_id", "name", "label", "r", "g", "b", "lon", "lat"]
            ]
            layers.append(
                pdk.Layer(
                    "ScatterplotLayer",
                    self.layer_data[f"{c}_points"],
                    id=f"{c}_points",
                    get_position=["lon", "lat"],
                    get_fill_color="[r, g, b]",
                    get_radius=4000,
                    radius_min_pixels=2,
                    opacity=0.6,
                    pickable=True,
                )
            )
        draw(self.map, [*layers, self.rupture_layer()])
        self.legend.object = (
            "<br/>".join(legends) + " Grey is a zero rate. The selected rupture is red."
        )
        if self.selected:
            self.show(*self.selected)
        if self.rupture:
            self.show_rupture()
        self.show_site()

    def on_click(self, event: param.parameterized.Event) -> None:
        """Show the clicked source of the Sources map.

        Parameters
        ----------
        event : param.parameterized.Event
            The click event of the map.
        """
        click = event.new
        layer = self.layer_data.get(click.get("layer"))
        if layer is None:
            return
        row = layer.iloc[click["index"]]
        kind = "section" if click["layer"].endswith("faults") else "point"
        self.selected = (kind, row["component"], row["nshm_id"])
        self.show(*self.selected)

    def on_site_click(self, event: param.parameterized.Event) -> None:
        """Move the site to the click on the Site map.

        Parameters
        ----------
        event : param.parameterized.Event
            The click event of the map.
        """
        lon, lat = event.new["coordinate"][:2]
        self.lat.value, self.lon.value = round(lat, 3), round(lon, 3)

    def select_rupture(self, component: str, nshm_id: int) -> None:
        """Select a rupture and open the Rupture tab.

        Parameters
        ----------
        component : str
            The component.
        nshm_id : int
            The NSHM ID.
        """
        self.rupture = (component, nshm_id)
        self.update()
        self.tabs.active = 2

    def rupture_table(
        self, ruptures: pd.DataFrame, height: int
    ) -> pn.widgets.Tabulator:
        """Return a table of ruptures that selects a rupture on a click.

        Parameters
        ----------
        ruptures : pd.DataFrame
            The ruptures, with the columns component and nshm_id.
        height : int
            The height of the table in pixels.

        Returns
        -------
        pn.widgets.Tabulator
            The table.
        """
        table = pn.widgets.Tabulator(ruptures, height=height, pagination=None, **TABLE)
        table.on_click(
            lambda e: self.select_rupture(
                ruptures.iloc[e.row]["component"], int(ruptures.iloc[e.row]["nshm_id"])
            )
        )
        return table

    def show(self, kind: str, component: str, nshm_id: int | str) -> None:
        """Show a fault section or a point source on the Sources tab.

        Parameters
        ----------
        kind : str
            ``"section"`` or ``"point"``.
        component : str
            The component.
        nshm_id : int or str
            The NSHM ID.
        """
        data = self.data
        label = self.branch_label(component)
        weights = data.weights
        selected = self.branch[component].value
        if kind == "point":
            with NSHMDB(data.db_path) as db:
                source = db.point_source(component, str(nshm_id))
                bins = pd.read_sql_query(
                    """SELECT branch.branch_id, mfd_bin.magnitude, mfd_bin.rate
                FROM mfd_bin
                JOIN branch USING (point_source_rate_set_id)
                JOIN point_source USING (point_source_id)
                JOIN component ON component.component_id = point_source.component_id
                WHERE component.name = ? AND point_source.nshm_id = ?""",
                    db.connection,
                    params=(component, nshm_id),
                ).pivot_table("rate", "magnitude", "branch_id", fill_value=0)
            self.detail.objects = [
                f"## {component} point source {nshm_id}",
                f"Location {source.lat:.3f}, {source.lon:.3f}. Seismogenic depth "
                f"{source.upper_seismogenic_depth:g} to {source.lower_seismogenic_depth:g} km. "
                f"{source.magnitude_scaling_relation}, aspect ratio {source.rupture_aspect_ratio:g}.",
                side_by_side(
                    [
                        mfd_figure(
                            "MFD. Grey: each branch.",
                            bins,
                            pd.DataFrame(
                                {
                                    label: bins @ weights[bins.columns]
                                    if selected is None
                                    else bins.get(selected, 0 * bins.iloc[:, 0])
                                }
                            ),
                            cumulative=False,
                        )
                    ],
                    [
                        "**Nodal planes**",
                        pn.widgets.Tabulator(source.nodal_planes, **TABLE),
                        "**Hypocentre depths (km)**",
                        pn.widgets.Tabulator(source.hypocentre_depths, **TABLE),
                    ],
                ),
            ]
            return
        section = data.sections.loc[(component, nshm_id)]
        rupture_ids = data.rupture_sections.query(
            "component == @component and section == @nshm_id"
        )["rupture"]
        ruptures = data.ruptures.loc[component].loc[rupture_ids]
        branch_rates = (
            data.rupture_rates.loc[component]
            .loc[lambda x: x.index.isin(rupture_ids)]
            .join(ruptures["magnitude"])
            .pivot_table("rate", "magnitude", "branch_id", aggfunc="sum", fill_value=0)
        )
        table = (
            ruptures.assign(
                component=component,
                rate=self.rupture_rate(component),
                sections=data.rupture_sections[
                    data.rupture_sections["component"] == component
                ]
                .groupby("rupture")
                .size(),
            )
            .loc[lambda x: x["rate"] > 0]
            .sort_values("rate", ascending=False)
            .reset_index()
        )
        self.detail.objects = [
            f"## {section['title']}",
            f"{component} fault section {nshm_id}. Dip {section['dip']:.1f}°, dip direction "
            f"{section['dip_direction']:.1f}°, rake {section['rake']:.0f}°, depth "
            f"{section['upper_depth']:.1f} to {section['lower_depth']:.1f} km.",
            side_by_side(
                [
                    "**Slip rates (mm/yr) by deformation model**",
                    pn.widgets.Tabulator(
                        data.slip_rates.query(
                            "component == @component and nshm_id == @nshm_id"
                        ).reset_index(drop=True),
                        **TABLE,
                    ),
                    mfd_figure(
                        "Participation MFD. Grey: each branch.",
                        branch_rates,
                        pd.DataFrame(
                            {
                                label: branch_rates @ weights[branch_rates.columns]
                                if selected is None
                                else branch_rates.get(
                                    selected, 0 * branch_rates.iloc[:, 0]
                                )
                            }
                        ),
                        cumulative=True,
                    ),
                ],
                [
                    f"**{len(table)} ruptures ({label} rate).** Click a row to open the rupture.",
                    self.rupture_table(table, 420),
                ],
            ),
        ]

    def show_rupture(self) -> None:
        """Show the selected rupture on the Rupture tab."""
        data = self.data
        component, nshm_id = self.rupture
        rupture = data.ruptures.loc[(component, nshm_id)]
        branches = data.branches[data.branches["component"] == component]
        rates = (
            data.rupture_rates.loc[[(component, nshm_id)]]
            .set_index("branch_id")["rate"]
            .reindex(branches["branch_id"], fill_value=0)
            .sort_values()
        )
        cumulative_weight = data.weights[rates.index].cumsum()
        positive = rates > 0
        plot = figure(
            title="Rate across the branches (weighted ECDF)",
            x_axis_type="log",
            height=280,
            sizing_mode="stretch_width",
            x_axis_label="Rate (/yr)",
            y_axis_label="Cumulative branch weight",
            toolbar_location=None,
        )
        plot.grid.grid_line_alpha = 0.4
        plot.xaxis.formatter = PrintfTickFormatter(format="%.1e")
        plot.xaxis.ticker.desired_num_ticks = 4
        plot.step(rates[positive], cumulative_weight[positive], mode="after", color=INK)
        plot.scatter(rates[positive], cumulative_weight[positive], size=8, color=INK)
        mean = (rates * data.weights[rates.index]).sum()
        plot.add_layout(
            Span(location=mean, dimension="height", line_color=INK, line_dash="dashed")
        )
        selected = self.branch[component].value
        if selected is not None and rates[selected] > 0:
            plot.add_layout(
                Span(
                    location=rates[selected],
                    dimension="height",
                    line_color=COLOURS["crustal"],
                    line_width=2,
                )
            )
        sections = self.rupture_sections()
        corners = np.array(sections["polygons"].sum())
        span = max(np.ptp(corners[:, 0]), np.ptp(corners[:, 1]), 0.1)
        draw(
            self.rupture_map,
            [self.rupture_layer()],
            pdk.ViewState(
                longitude=corners[:, 0].mean(),
                latitude=corners[:, 1].mean(),
                zoom=np.clip(np.log2(360 / span) - 1.5, 4, 10),
            ),
        )
        self.rupture_detail.objects = [
            f"## {component} rupture {nshm_id}",
            f"M {rupture['magnitude']:.2f}, rake {rupture['rake']:.0f}°, area "
            f"{rupture['area']:.0f} km², length {rupture['length']:.0f} km. "
            f"{sections['nshm_id'].nunique()} fault sections on "
            f"{', '.join(sections['fault_name'].unique())}.",
            side_by_side(
                [plot],
                [
                    f"Each point is a branch. The dashed line is the weighted mean rate, "
                    f"{mean:.2e} /yr. "
                    + (
                        ""
                        if selected is None
                        else f"The blue line is branch {selected}. "
                    )
                    + f"{(~positive).sum()} of {len(rates)} branches have a zero rate and "
                    "are not on the plot.",
                ],
            ),
        ]

    def show_site(self) -> None:
        """Show the sources within the site distance on the Site tab."""
        data = self.data
        distance = self.distance.value
        rrup = data.section_rrup(self.lat.value, self.lon.value)
        sections = data.rupture_sections.assign(
            rrup=data.rupture_sections.set_index(["component", "section"]).index.map(
                rrup
            )
        )
        ruptures = (
            sections.groupby(["component", "rupture"])["rrup"]
            .min()
            .loc[lambda x: x <= distance]
            .rename_axis(["component", "nshm_id"])
            .to_frame()
            .join(data.ruptures[["magnitude", "length"]])
        )
        ruptures["rate"] = pd.concat(
            {c: self.rupture_rate(c) for c in FAULT_COMPONENTS}, names=["component"]
        ).reindex(ruptures.index, fill_value=0)
        ruptures = (
            ruptures[ruptures["rate"] > 0]
            .sort_values("rate", ascending=False)
            .reset_index()
        )
        site_y, site_x = coordinates.wgs_depth_to_nztm(
            np.array([self.lat.value, self.lon.value])
        )
        points = (
            data.point_sources.assign(
                distance=np.hypot(
                    data.point_sources["x"] - site_x, data.point_sources["y"] - site_y
                )
                / 1000,
                rate=pd.concat(
                    {c: self.point_source_rates(c) for c in COMPONENTS},
                    names=["component"],
                ),
            )
            .loc[lambda x: x["distance"] <= distance]
            .sort_values("rate", ascending=False)
            .reset_index()
        )
        bins = pd.concat(
            {
                f"{c} faults": ruptures[ruptures["component"] == c]
                .groupby("magnitude")["rate"]
                .sum()
                for c in FAULT_COMPONENTS
            }
            | {
                f"{c} point sources": data.mfds(c, self.branch[c].value)
                .loc[
                    lambda x: x["nshm_id"].isin(
                        points.loc[points["component"] == c, "nshm_id"]
                    )
                ]
                .groupby("magnitude")["rate"]
                .sum()
                for c in COMPONENTS
            },
            axis=1,
        ).fillna(0)
        bins = bins.loc[:, bins.sum() > 0]
        if bins.shape[1]:
            bins["total"] = bins.sum(axis=1)
        # Fault sections near the site in the colour of their component, others grey.
        near = rrup <= distance
        rgb = np.array(
            [
                RGB[c] if n else [210, 210, 210]
                for c, n in zip(near.index.get_level_values(0), near)
            ]
        )
        _, fault = fault_layers(
            data.sections.assign(
                name=data.sections["title"],
                label=rrup.map(lambda r: f"Rrup {r:.0f} km"),
                r=rgb[:, 0],
                g=rgb[:, 1],
                b=rgb[:, 2],
            ).reset_index(),
            0.15,
        )
        site = [{"lon": self.lon.value % 360, "lat": self.lat.value}]
        draw(
            self.site_map,
            [
                *fault,
                pdk.Layer(
                    "ScatterplotLayer",
                    points.assign(
                        name=points["component"] + " " + points["nshm_id"],
                        label=points["distance"].map(
                            lambda d: f"Epicentral distance {d:.0f} km"
                        ),
                        colour=points["component"].map(RGB),
                    )[["lon", "lat", "name", "label", "colour"]],
                    id="site_points",
                    get_position=["lon", "lat"],
                    get_fill_color="colour",
                    get_radius=1000,
                    radius_min_pixels=2,
                    pickable=True,
                ),
                self.rupture_layer(),
                pdk.Layer(
                    "ScatterplotLayer",
                    site,
                    id="site_distance",
                    get_position=["lon", "lat"],
                    get_radius=distance * 1000,
                    filled=False,
                    stroked=True,
                    get_line_color=[25, 25, 25],
                    line_width_min_pixels=1,
                ),
                pdk.Layer(
                    "ScatterplotLayer",
                    site,
                    id="site",
                    get_position=["lon", "lat"],
                    get_fill_color=[25, 25, 25],
                    radius_min_pixels=5,
                ),
            ],
            # Centred on the site, with the circle about half the map width.
            pdk.ViewState(
                longitude=site[0]["lon"],
                latitude=site[0]["lat"],
                zoom=np.clip(np.log2(10000 / distance), 4, 11),
            ),
        )
        swatches = " ".join(
            f"<span style='color:{colour}'>■</span> {c}"
            for c, colour in COLOURS.items()
        )
        self.site.objects = [
            pn.pane.HTML(
                f"{swatches}. Grey: farther than {distance:g} km. Fault sections use "
                "the rupture distance (Rrup) and point sources the epicentral distance."
            ),
            mfd_figure(
                "MFD of the sources near the site. Dashed: point sources.",
                bins[[]],
                bins,
                True,
            ),
            side_by_side(
                [
                    f"**{len(ruptures)} ruptures.** Click a row to open the rupture.",
                    self.rupture_table(ruptures, 350),
                ],
                [
                    f"**{len(points)} point sources.** Rate of M ≥ "
                    f"{self.min_magnitude.value:.1f}.",
                    pn.widgets.Tabulator(
                        points[
                            ["component", "nshm_id", "lat", "lon", "distance", "rate"]
                        ],
                        height=350,
                        pagination=None,
                        **TABLE,
                    ),
                ],
            ),
        ]


app = typer.Typer()


@app.command()
def main(
    db_path: Annotated[Path, typer.Argument(exists=True, dir_okay=False)],
    port: int = 5006,
    show: bool = True,
) -> None:
    """Open the explorer for an NSHM database in a browser.

    Parameters
    ----------
    db_path : Path
        The database file.
    port : int
        The port of the server.
    show : bool
        Open the page in a browser.
    """
    data = Data(db_path)
    pn.serve(lambda: Explorer(data).layout, port=port, show=show, title="NSHM explorer")
