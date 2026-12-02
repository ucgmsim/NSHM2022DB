-- NSHM 2022 source model, all logic tree branches.
-- wiki/Terminology.md defines the terms, wiki/Structure.md the structure and wiki/Schema.md the tables.
-- Units: depths, lengths and areas in km and km^2. Angles in degrees. Slip rates in mm/yr. Rates in 1/yr.
-- A rate of zero is not stored: a missing rate row means a rate of zero.

CREATE TABLE metadata (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- 1. Logic tree

CREATE TABLE component (
    component_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE, -- crustal, hikurangi, puysegur or slab
    tectonic_region_type TEXT NOT NULL,
    rupture_set_toshi_id TEXT -- NULL for slab
);

CREATE TABLE deformation_model (
    deformation_model_id INTEGER PRIMARY KEY,
    component_id INTEGER NOT NULL REFERENCES component,
    nshm_id TEXT NOT NULL, -- the OpenSHA deformation model that the inversion used
    name TEXT NOT NULL, -- the name in the NSHM branch tag; not unique (hikurangi)
    UNIQUE (component_id, nshm_id)
);

CREATE TABLE fault_rate_set (
    fault_rate_set_id INTEGER PRIMARY KEY,
    component_id INTEGER NOT NULL REFERENCES component,
    toshi_id TEXT NOT NULL UNIQUE -- the inversion solution
);

CREATE TABLE point_source_rate_set (
    point_source_rate_set_id INTEGER PRIMARY KEY,
    component_id INTEGER NOT NULL REFERENCES component,
    toshi_id TEXT NOT NULL UNIQUE -- the NRML file
);

-- The branch parameters are columns. A parameter that does not apply to the component is NULL.
CREATE TABLE branch (
    branch_id INTEGER PRIMARY KEY,
    component_id INTEGER NOT NULL REFERENCES component,
    weight REAL NOT NULL CHECK (weight > 0),
    deformation_model_id INTEGER REFERENCES deformation_model,
    fault_rate_set_id INTEGER UNIQUE REFERENCES fault_rate_set,
    point_source_rate_set_id INTEGER NOT NULL REFERENCES point_source_rate_set,
    time_dependent INTEGER CHECK (time_dependent IN (0, 1)),
    b_value REAL,
    m5_rate REAL,
    scaling_constant REAL,
    rate_scaling REAL,
    slab_rate_model TEXT,
    slab_depth_surfaces INTEGER,
    nshm_tag TEXT NOT NULL,
    UNIQUE (component_id, nshm_tag)
);

-- A hikurangi branch and the puysegur branch with the same rate_scaling rank.
-- A logic tree path uses the weight of the primary branch only.
CREATE TABLE coupled_branch (
    primary_branch_id INTEGER PRIMARY KEY REFERENCES branch,
    secondary_branch_id INTEGER NOT NULL REFERENCES branch
);

-- 2. Fault source geometry

CREATE TABLE fault (
    fault_id INTEGER PRIMARY KEY,
    component_id INTEGER NOT NULL REFERENCES component,
    nshm_id INTEGER NOT NULL, -- ParentID
    name TEXT NOT NULL,
    UNIQUE (component_id, nshm_id)
);

CREATE TABLE fault_section (
    fault_section_id INTEGER PRIMARY KEY,
    fault_id INTEGER NOT NULL REFERENCES fault,
    nshm_id INTEGER NOT NULL, -- FaultID, unique in a component (checked by the build)
    name TEXT NOT NULL,
    trace TEXT NOT NULL, -- JSON list of points as in the NSHM file: [lon, lat] or [lon, lat, depth]
    dip REAL NOT NULL,
    dip_direction REAL, -- NULL where the NSHM file has none (hikurangi)
    rake REAL NOT NULL,
    upper_depth REAL NOT NULL,
    lower_depth REAL NOT NULL,
    aseismic_slip_factor REAL NOT NULL,
    coupling_coefficient REAL NOT NULL
);

CREATE TABLE rupture (
    rupture_id INTEGER PRIMARY KEY,
    component_id INTEGER NOT NULL REFERENCES component,
    nshm_id INTEGER NOT NULL, -- Rupture Index
    magnitude REAL NOT NULL,
    rake REAL NOT NULL,
    area REAL NOT NULL,
    length REAL NOT NULL,
    UNIQUE (component_id, nshm_id)
);

CREATE TABLE rupture_section (
    rupture_id INTEGER NOT NULL REFERENCES rupture,
    position INTEGER NOT NULL, -- the order in the NSHM file, from 0
    fault_section_id INTEGER NOT NULL REFERENCES fault_section,
    PRIMARY KEY (rupture_id, position)
) WITHOUT ROWID;

-- 3. Point source geometry

CREATE TABLE point_source (
    point_source_id INTEGER PRIMARY KEY,
    component_id INTEGER NOT NULL REFERENCES component,
    nshm_id TEXT NOT NULL, -- e.g. cru000001
    lon REAL NOT NULL, -- as in the file: some slab point sources east of 180 have lon < 0
    lat REAL NOT NULL,
    upper_seismogenic_depth REAL NOT NULL,
    lower_seismogenic_depth REAL NOT NULL,
    magnitude_scaling_relation TEXT NOT NULL,
    rupture_aspect_ratio REAL NOT NULL,
    UNIQUE (component_id, nshm_id)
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

CREATE TABLE slip_rate (
    deformation_model_id INTEGER NOT NULL REFERENCES deformation_model,
    fault_section_id INTEGER NOT NULL REFERENCES fault_section,
    slip_rate REAL NOT NULL,
    slip_rate_std REAL NOT NULL,
    PRIMARY KEY (deformation_model_id, fault_section_id)
) WITHOUT ROWID;

CREATE TABLE rupture_rate (
    fault_rate_set_id INTEGER NOT NULL REFERENCES fault_rate_set,
    rupture_id INTEGER NOT NULL REFERENCES rupture,
    rate REAL NOT NULL CHECK (rate > 0),
    PRIMARY KEY (fault_rate_set_id, rupture_id)
) WITHOUT ROWID;

-- magnitude is the bin centre. Gutenberg-Richter MFDs are converted to bins of width metadata.mfd_bin_width.
CREATE TABLE mfd_bin (
    point_source_rate_set_id INTEGER NOT NULL REFERENCES point_source_rate_set,
    point_source_id INTEGER NOT NULL REFERENCES point_source,
    magnitude REAL NOT NULL,
    rate REAL NOT NULL CHECK (rate > 0),
    PRIMARY KEY (point_source_rate_set_id, point_source_id, magnitude)
) WITHOUT ROWID;

-- A point source without a row is Poisson in that rate set.
CREATE TABLE negative_binomial_occurrence (
    point_source_rate_set_id INTEGER NOT NULL REFERENCES point_source_rate_set,
    point_source_id INTEGER NOT NULL REFERENCES point_source,
    dispersion REAL NOT NULL,
    mean_rate REAL NOT NULL,
    PRIMARY KEY (point_source_rate_set_id, point_source_id)
) WITHOUT ROWID;

-- 5. Views

-- The weighted mean over the branches of the component. A missing rate counts as zero.
CREATE VIEW mean_rupture_rate AS
SELECT rupture_rate.rupture_id, SUM(branch.weight * rupture_rate.rate) AS rate
FROM rupture_rate
JOIN branch USING (fault_rate_set_id)
GROUP BY rupture_rate.rupture_id;

CREATE VIEW mean_mfd_bin AS
SELECT mfd_bin.point_source_id, mfd_bin.magnitude, SUM(rate_set_weight.weight * mfd_bin.rate) AS rate
FROM mfd_bin
JOIN (
    -- Branches share point source rate sets: sum their weights once.
    SELECT point_source_rate_set_id, SUM(weight) AS weight FROM branch GROUP BY point_source_rate_set_id
) AS rate_set_weight USING (point_source_rate_set_id)
GROUP BY mfd_bin.point_source_id, mfd_bin.magnitude;

-- One row per logic tree path. The weight uses the hikurangi weight, not the puysegur weight.
CREATE VIEW logic_tree_path AS
SELECT crustal.branch_id AS crustal_branch_id,
       coupled_branch.primary_branch_id AS hikurangi_branch_id,
       coupled_branch.secondary_branch_id AS puysegur_branch_id,
       slab.branch_id AS slab_branch_id,
       crustal.weight * hikurangi.weight * slab.weight AS weight
FROM branch AS crustal
CROSS JOIN coupled_branch
JOIN branch AS hikurangi ON hikurangi.branch_id = coupled_branch.primary_branch_id
CROSS JOIN branch AS slab
WHERE crustal.component_id = (SELECT component_id FROM component WHERE name = 'crustal')
  AND slab.component_id = (SELECT component_id FROM component WHERE name = 'slab');

CREATE INDEX fault_section_fault_index ON fault_section (fault_id);
CREATE INDEX rupture_section_fault_section_index ON rupture_section (fault_section_id);
CREATE INDEX rupture_rate_rupture_index ON rupture_rate (rupture_id);
CREATE INDEX mfd_bin_point_source_index ON mfd_bin (point_source_id);
CREATE INDEX point_source_location_index ON point_source (lat, lon);
