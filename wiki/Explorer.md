# Explorer

The explorer shows the database on interactive maps in a browser. It uses the [Read API](Read-API.md) and runs locally.

## Start the explorer

1. Install the package with the `explorer` extra: `pip install "nshmdb[explorer]"`, or `uv sync --extra explorer` in the repository.
2. Run `nshmdb-explorer nshmdb.db`. The explorer opens in your browser at `http://localhost:5006`.

Options:

- `--port`: the port of the server. The default is 5006.
- `--no-show`: do not open a browser. Use this on a remote machine with an SSH tunnel to the port.

The explorer loads the fault sections, the ruptures and the rupture rates into memory at the start (about 1 s). It loads the point source MFDs of a branch when it first needs them (up to 1 s per branch).

## Rates (sidebar)

The sidebar has the settings that all tabs use:

- **Branch selectors:** one per component. "Weighted mean" (the default) uses the weighted mean rates over the branches of the component. Select a branch to use the rates of that branch only.
- **Point source rate of M ≥:** the magnitude M for the point source rates. A point source rate is the sum of the MFD bins with a bin centre of M or larger.

## Sources tab

A map of the fault sections and the point sources, coloured by rate. Use the buttons above the map to show or hide each layer. Hover over a source to see its name and rate.

- **Fault sections:** crustal fault sections are lines along the trace. Hikurangi and puysegur fault sections are the surface projections of their planes. The colour is the participation rate: the sum of the rates of the ruptures that include the fault section.
- **Point sources:** one layer per component. The colour is the rate of M or larger.
- **Colour scale:** a log scale from the 2nd to the 98th percentile of the rates on the layer. The legend below the map shows the range. Grey is a zero rate.
- **Selected rupture:** the planes of the selected rupture are red.

Click a source to show its details below the map:

- **Fault section:** the geometry, the slip rate for each deformation model, the participation MFD and a table of its ruptures. The MFD plot shows each branch as a grey line and the selected rate as a black line.
- **Point source:** the location, the depths, the MFD (each branch in grey) and the nodal planes and hypocentre depths.

Click a row in a rupture table to open the rupture on the Rupture tab.

## Site tab

The sources near a site. Click the map or type the latitude and longitude to move the site. The map centres on the site.

- **Map:** the sources within the site distance have the colour of their component. The fault sections farther away are grey.
- **MFD plot:** the rate of M or larger of the sources near the site, for each component and in total. Solid lines are fault ruptures, dashed lines are point sources.
- **Ruptures:** the ruptures with a rupture distance (Rrup) less than or equal to the site distance. Rrup is the shortest distance from the site to the planes of the fault sections of the rupture. The table gives the full rate of each rupture.
- **Point sources:** the point sources with an epicentral distance less than or equal to the site distance, with their rate of M or larger.

A rupture with a zero rate in the selected branch is not listed, in this table and in the rupture table of a fault section.

The site query shows which sources are near a site. It is not a hazard calculation: it does not use ground motion models, and the logic tree weights apply to each component separately.

## Rupture tab

The selected rupture: a map of the planes of its fault sections, its magnitude, area, length and faults, and the distribution of its rate across the branches of its component.

The plot is a weighted ECDF: each point is a branch, the x axis is the rate, and the y axis is the sum of the weights of the branches with that rate or less. The dashed line is the weighted mean rate. The blue line is the rate of the selected branch. Branches with a zero rate are counted in the text, because a log axis cannot show them.

## Logic tree tab

All branches with their weights and branch parameters, grouped by component.
