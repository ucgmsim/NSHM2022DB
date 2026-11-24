-- NSHM 2022 seismicity rate model (SRM), all logic tree branches.
-- See docs/source_model.md for the meaning of each table and how the NSHM files map to it.
--
-- Layout:
--   1. Logic tree: branch_set, branch, branch_parameter, source_file, branch_source.
--   2. Geometry (stored once per branch set, the same in all branches):
--      parent_fault, fault_section, rupture, rupture_section, ds_source, ds_nodal_plane, ds_hypo_depth.
--   3. Branch values (one row per source file, join to branches through branch_source):
--      fault_section_slip_rate, rupture_rate, ds_mfd, ds_temporal_model.
-- Only hazard sources are stored. Rates are annual rates. Rows with a zero rate are not stored,
-- and a rupture with a zero rate in every branch is not stored at all.
-- Depths are in km, positive down. Lengths and areas are in m and m^2, as in the OpenSHA files.

CREATE TABLE metadata (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- 1. Logic tree

-- One SRM component: CRU, HIK, PUY or SLAB.
CREATE TABLE branch_set (
    branch_set_id INTEGER PRIMARY KEY,
    short_name TEXT NOT NULL UNIQUE,
    long_name TEXT NOT NULL,
    tectonic_region TEXT NOT NULL,
    rupture_set_toshi_id TEXT -- NULL for SLAB, which has no inversion
);

CREATE TABLE branch (
    branch_id INTEGER PRIMARY KEY,
    branch_set_id INTEGER NOT NULL REFERENCES branch_set,
    tag TEXT NOT NULL,
    weight REAL NOT NULL,
    UNIQUE (branch_set_id, tag)
);

-- The branch tag parsed into parameters, e.g. dm = geodetic, b = 0.823, N = 2.7.
CREATE TABLE branch_parameter (
    branch_id INTEGER NOT NULL REFERENCES branch,
    name TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (branch_id, name)
) WITHOUT ROWID;

-- One downloaded file: an inversion solution or a distributed seismicity (DS) NRML file.
CREATE TABLE source_file (
    source_file_id INTEGER PRIMARY KEY,
    branch_set_id INTEGER NOT NULL REFERENCES branch_set,
    kind TEXT NOT NULL CHECK (kind IN ('inversion', 'distributed')),
    toshi_id TEXT NOT NULL UNIQUE, -- the downloaded file: inversion_id or the DS nrml_id
    nrml_id TEXT NOT NULL UNIQUE, -- the OpenQuake input file
    file_name TEXT NOT NULL
);

-- A source file can belong to several branches (DS files are shared).
CREATE TABLE branch_source (
    branch_id INTEGER NOT NULL REFERENCES branch,
    source_file_id INTEGER NOT NULL REFERENCES source_file,
    PRIMARY KEY (branch_id, source_file_id)
) WITHOUT ROWID;

-- 2a. Inversion fault model (IFM) geometry

CREATE TABLE parent_fault (
    parent_fault_id INTEGER PRIMARY KEY,
    branch_set_id INTEGER NOT NULL REFERENCES branch_set,
    nshm_id INTEGER NOT NULL, -- ParentID
    name TEXT NOT NULL,
    UNIQUE (branch_set_id, nshm_id)
);

-- One fault section as in fault_sections.geojson. Planes are built from it on read.
CREATE TABLE fault_section (
    fault_section_id INTEGER PRIMARY KEY,
    branch_set_id INTEGER NOT NULL REFERENCES branch_set,
    nshm_id INTEGER NOT NULL, -- FaultID, the index used in indices.csv and the MFD files
    parent_fault_id INTEGER NOT NULL REFERENCES parent_fault,
    name TEXT NOT NULL,
    trace TEXT NOT NULL, -- GeoJSON LineString coordinates [[lon, lat(, depth)], ...] as in the file
    dip REAL NOT NULL,
    dip_dir REAL, -- NULL where the file has none (Hikurangi)
    rake REAL NOT NULL,
    upper_depth REAL NOT NULL,
    lower_depth REAL NOT NULL,
    aseismic_slip_factor REAL NOT NULL,
    coupling_coeff REAL NOT NULL,
    UNIQUE (branch_set_id, nshm_id)
);

-- Only the ruptures with a non-zero rate in at least one branch.
CREATE TABLE rupture (
    rupture_id INTEGER PRIMARY KEY,
    branch_set_id INTEGER NOT NULL REFERENCES branch_set,
    nshm_id INTEGER NOT NULL, -- Rupture Index
    magnitude REAL NOT NULL,
    rake REAL NOT NULL,
    area REAL NOT NULL,
    length REAL NOT NULL,
    UNIQUE (branch_set_id, nshm_id)
);

-- The sections of a rupture, in the order of indices.csv.
CREATE TABLE rupture_section (
    rupture_id INTEGER NOT NULL REFERENCES rupture,
    section_order INTEGER NOT NULL,
    fault_section_id INTEGER NOT NULL REFERENCES fault_section,
    PRIMARY KEY (rupture_id, section_order)
) WITHOUT ROWID;

-- 2b. Distributed seismicity model (DSM) geometry

-- One OpenQuake pointSource: one location and one magnitude range.
CREATE TABLE ds_source (
    ds_source_id INTEGER PRIMARY KEY,
    branch_set_id INTEGER NOT NULL REFERENCES branch_set,
    nshm_id TEXT NOT NULL UNIQUE, -- e.g. cru000001
    lon REAL NOT NULL, -- as in the file: slab sources east of 180 have lon < 0
    lat REAL NOT NULL,
    upper_seismo_depth REAL NOT NULL,
    lower_seismo_depth REAL NOT NULL,
    mag_scale_rel TEXT NOT NULL, -- e.g. PointMSR, CScalingMSR.C=4.2
    rupture_aspect_ratio REAL NOT NULL
);

CREATE TABLE ds_nodal_plane (
    ds_source_id INTEGER NOT NULL REFERENCES ds_source,
    strike REAL NOT NULL,
    dip REAL NOT NULL,
    rake REAL NOT NULL,
    weight REAL NOT NULL,
    PRIMARY KEY (ds_source_id, strike, dip, rake)
) WITHOUT ROWID;

CREATE TABLE ds_hypo_depth (
    ds_source_id INTEGER NOT NULL REFERENCES ds_source,
    depth REAL NOT NULL,
    weight REAL NOT NULL,
    PRIMARY KEY (ds_source_id, depth)
) WITHOUT ROWID;

-- 3. Values per source file

-- SlipRate and SlipRateStdDev (mm/yr) change with the deformation model, so they are per file.
CREATE TABLE fault_section_slip_rate (
    fault_section_id INTEGER NOT NULL REFERENCES fault_section,
    source_file_id INTEGER NOT NULL REFERENCES source_file,
    slip_rate REAL NOT NULL,
    slip_rate_std REAL NOT NULL,
    PRIMARY KEY (source_file_id, fault_section_id)
) WITHOUT ROWID;

CREATE TABLE rupture_rate (
    rupture_id INTEGER NOT NULL REFERENCES rupture,
    source_file_id INTEGER NOT NULL REFERENCES source_file,
    rate REAL NOT NULL,
    PRIMARY KEY (source_file_id, rupture_id)
) WITHOUT ROWID;

-- Incremental MFD of a DS source. magnitude is the bin centre.
-- Truncated GR MFDs (slab) are converted to bins of width metadata.ds_gr_bin_width, as OpenQuake does.
CREATE TABLE ds_mfd (
    ds_source_id INTEGER NOT NULL REFERENCES ds_source,
    source_file_id INTEGER NOT NULL REFERENCES source_file,
    magnitude REAL NOT NULL,
    rate REAL NOT NULL,
    PRIMARY KEY (source_file_id, ds_source_id, magnitude)
) WITHOUT ROWID;

-- Negative binomial temporal occurrence model (OpenQuake NegativeBinomialTOM).
-- Only for the DS sources that have one in a file; all other sources are Poisson.
CREATE TABLE ds_temporal_model (
    ds_source_id INTEGER NOT NULL REFERENCES ds_source,
    source_file_id INTEGER NOT NULL REFERENCES source_file,
    alpha REAL NOT NULL,
    mu REAL NOT NULL,
    PRIMARY KEY (source_file_id, ds_source_id)
) WITHOUT ROWID;

-- Lookups that the primary keys do not cover.
CREATE INDEX fault_section_parent_index ON fault_section (parent_fault_id);
CREATE INDEX rupture_section_section_index ON rupture_section (fault_section_id);
CREATE INDEX rupture_rate_rupture_index ON rupture_rate (rupture_id);
CREATE INDEX ds_mfd_source_index ON ds_mfd (ds_source_id);
CREATE INDEX ds_source_location_index ON ds_source (lat, lon);
