-- NSHM 2022 source model, all logic tree branches.
-- wiki/Terminology.md defines the terms, wiki/Structure.md the structure and wiki/Schema.md the tables.
-- Units: depths, lengths and areas in km and km^2. Angles in degrees. Rates in 1/yr.
-- A rate of zero is not stored: a missing rate row means a rate of zero.
-- The ids derive from the NSHM numbers (see wiki/Schema.md). The nshm_* columns are for reference only.

CREATE TABLE metadata (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- 1. Logic tree

CREATE TABLE component (
    component_id INTEGER PRIMARY KEY, -- crustal 1, hikurangi 2, puysegur 3, slab 4
    name TEXT NOT NULL UNIQUE, -- crustal, hikurangi, puysegur or slab
    tectonic_region_type TEXT NOT NULL
);

-- The branch parameters are columns. A parameter that does not apply to the component is NULL.
CREATE TABLE branch (
    branch_id INTEGER PRIMARY KEY, -- component_id * 100 + rank of nshm_tag in the component
    component_id INTEGER NOT NULL REFERENCES component,
    weight REAL NOT NULL CHECK (weight > 0),
    deformation_model TEXT, -- the dm token of the NSHM branch tag; NULL for slab
    -- A point source rate set is the MFDs from one NRML point source file. The MFDs depend only on b_value, m5_rate and
    -- rate_scaling, so several branches share one rate set: the MFDs are stored once per file, not once per branch.
    point_source_rate_set_id INTEGER NOT NULL, -- component_id * 100 + rank of the rate set by its smallest nshm_tag
    time_dependent INTEGER CHECK (time_dependent IN (0, 1)),
    b_value REAL,
    m5_rate REAL,
    scaling_constant REAL,
    rate_scaling REAL,
    slab_rate_model TEXT,
    slab_depth_surfaces INTEGER,
    nshm_tag TEXT NOT NULL,
    coupled_branch_id INTEGER REFERENCES branch, -- hikurangi only: the puysegur branch with the same rate_scaling rank; NULL otherwise
    UNIQUE (component_id, nshm_tag)
);

-- 2. Fault source geometry

CREATE TABLE fault (
    fault_id INTEGER PRIMARY KEY, -- component_id * 1000000 + nshm_parent_id
    component_id INTEGER NOT NULL REFERENCES component,
    nshm_parent_id INTEGER NOT NULL, -- ParentID
    name TEXT NOT NULL,
    UNIQUE (component_id, nshm_parent_id)
);

CREATE TABLE fault_section (
    fault_section_id INTEGER PRIMARY KEY, -- component_id * 1000000 + nshm_fault_id
    fault_id INTEGER NOT NULL REFERENCES fault,
    nshm_fault_id INTEGER NOT NULL, -- FaultID. GNS calls a fault section a "fault" and a fault a "parent".
    name TEXT NOT NULL,
    trace TEXT NOT NULL, -- JSON list of points as in the NSHM file: [lon, lat] or [lon, lat, depth]
    dip REAL NOT NULL,
    dip_direction REAL, -- NULL where the NSHM file has none (hikurangi)
    rake REAL NOT NULL,
    upper_depth REAL NOT NULL,
    lower_depth REAL NOT NULL
);

CREATE TABLE fault_rupture (
    fault_rupture_id INTEGER PRIMARY KEY, -- component_id * 1000000 + nshm_rupture_index
    component_id INTEGER NOT NULL REFERENCES component,
    nshm_rupture_index INTEGER NOT NULL, -- Rupture Index
    magnitude REAL NOT NULL,
    rake REAL NOT NULL,
    area REAL NOT NULL,
    length REAL NOT NULL,
    UNIQUE (component_id, nshm_rupture_index)
);

CREATE TABLE fault_rupture_section (
    fault_rupture_id INTEGER NOT NULL REFERENCES fault_rupture,
    position INTEGER NOT NULL, -- the order in the NSHM file, from 0
    fault_section_id INTEGER NOT NULL REFERENCES fault_section,
    PRIMARY KEY (fault_rupture_id, position)
) WITHOUT ROWID;

-- 3. Point source geometry

CREATE TABLE point_source (
    point_source_id INTEGER PRIMARY KEY, -- component_id * 1000000 + the number in nshm_source_id
    component_id INTEGER NOT NULL REFERENCES component,
    nshm_source_id TEXT NOT NULL, -- the id of the NRML pointSource (OpenQuake: source id), e.g. cru000001
    lon REAL NOT NULL, -- as in the file: some slab point sources east of 180 have lon < 0
    lat REAL NOT NULL,
    upper_seismogenic_depth REAL NOT NULL,
    lower_seismogenic_depth REAL NOT NULL,
    dispersion REAL CHECK (dispersion > 0), -- NULL: Poisson. A value: negative binomial occurrence model with this dispersion (OpenQuake alpha).
    UNIQUE (component_id, nshm_source_id)
);

CREATE TABLE nodal_plane (
    point_source_id INTEGER NOT NULL REFERENCES point_source,
    strike REAL NOT NULL,
    dip REAL NOT NULL,
    rake REAL NOT NULL,
    weight REAL NOT NULL,
    PRIMARY KEY (point_source_id, strike, dip, rake)
) WITHOUT ROWID;

CREATE TABLE hypocentre_depth (
    point_source_id INTEGER NOT NULL REFERENCES point_source,
    depth REAL NOT NULL,
    weight REAL NOT NULL,
    PRIMARY KEY (point_source_id, depth)
) WITHOUT ROWID;

-- 4. Rates

CREATE TABLE fault_rupture_rate (
    branch_id INTEGER NOT NULL REFERENCES branch,
    fault_rupture_id INTEGER NOT NULL REFERENCES fault_rupture,
    rate REAL NOT NULL CHECK (rate > 0),
    PRIMARY KEY (branch_id, fault_rupture_id)
) WITHOUT ROWID;

-- magnitude is the bin centre. Gutenberg-Richter MFDs are converted to bins of width metadata.mfd_bin_width.
CREATE TABLE mfd_bin (
    point_source_rate_set_id INTEGER NOT NULL,
    point_source_id INTEGER NOT NULL REFERENCES point_source,
    magnitude REAL NOT NULL,
    rate REAL NOT NULL CHECK (rate > 0),
    PRIMARY KEY (point_source_rate_set_id, point_source_id, magnitude)
) WITHOUT ROWID;

-- 5. Views

-- One row per logic tree path. The weight uses the hikurangi weight, not the puysegur weight.
CREATE VIEW logic_tree_path AS
SELECT crustal.branch_id AS crustal_branch_id,
       hikurangi.branch_id AS hikurangi_branch_id,
       hikurangi.coupled_branch_id AS puysegur_branch_id,
       slab.branch_id AS slab_branch_id,
       crustal.weight * hikurangi.weight * slab.weight AS weight
FROM branch AS crustal
CROSS JOIN branch AS hikurangi
CROSS JOIN branch AS slab
WHERE hikurangi.coupled_branch_id IS NOT NULL
  AND crustal.component_id = (SELECT component_id FROM component WHERE name = 'crustal')
  AND slab.component_id = (SELECT component_id FROM component WHERE name = 'slab');

CREATE INDEX fault_section_fault_index ON fault_section (fault_id);
CREATE INDEX fault_rupture_section_fault_section_index ON fault_rupture_section (fault_section_id);
CREATE INDEX fault_rupture_rate_fault_rupture_index ON fault_rupture_rate (fault_rupture_id);
CREATE INDEX mfd_bin_point_source_index ON mfd_bin (point_source_id);
CREATE INDEX point_source_location_index ON point_source (lat, lon);
