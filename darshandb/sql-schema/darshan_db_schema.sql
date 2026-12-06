CREATE SEQUENCE posix_id_sequence START 1;
CREATE SEQUENCE stdio_id_sequence START 1;
CREATE SEQUENCE dxt_posix_id_sequence START 1;
CREATE SEQUENCE dxt_mpiio_id_sequence START 1;


CREATE TABLE jobs (
    uid VARCHAR,
    start_time_sec BIGINT, -- start time unix epoch 
    start_time_nsec BIGINT,
    end_time_sec BIGINT, -- end time unix epoch
    end_time_nsec BIGINT,
    nprocs INTEGER,
    jobid BIGINT, -- unix job ids aren't unique
    run_time DOUBLE, -- darshan stores run time as a Float64.
    log_ver VARCHAR,
    metadata VARCHAR,
    exe VARCHAR,
    arguments VARCHAR,
    job_uuid BINARY PRIMARY KEY, -- this needs to be generated via python
);

CREATE TABLE logs (
    log_uuid BINARY PRIMARY KEY,
    job_uuid BINARY,
    path VARCHAR,
    pid VARCHAR,
    parent_pid VARCHAR,
    posix_size BIGINT,
    stdio_size BIGINT,
    lustre_size BIGINT,
    heatmap_size BIGINT,
    dxt_posix_size BIGINT,
    dxt_mpiio_size BIGINT,
    CONSTRAINT fk_logs_job_uuid FOREIGN KEY (job_uuid)
    REFERENCES jobs (job_uuid)
);

-- The table containing all files. Each file can have multiple logs 
-- associated with it (we may reuse input files in different jobs, 
-- for example). We use the generated file ID as the primary key 
-- because the chance of a collision is extremely low.
CREATE TABLE files (
    id UBIGINT PRIMARY KEY,
    path VARCHAR
);

-- POSIX values can be set to -1 if the value was unable to be collected. 
-- So, we're forced to use BIGINT. The posix table contains all of the 
-- information contained in the POSIX module of the darshan log.
-- We do a small optimization here and remove the foreign key 
-- associated with the file table. This is because file_id is
-- actually guaranteed to exist in the files table because of the 
-- nature of the upstream data generation (darshan). Darshan literally
-- can't generate module records for file ids that don't exist.
CREATE TABLE posix (
    rank INTEGER,
    id UBIGINT,
    posix_opens BIGINT,
    posix_filenos BIGINT,
    posix_dups BIGINT,
    posix_reads BIGINT,
    posix_writes BIGINT,
    posix_seeks BIGINT,
    posix_stats BIGINT,
    posix_mmaps BIGINT,
    posix_fsyncs BIGINT,
    posix_fdsyncs BIGINT,
    posix_rename_sources BIGINT,
    posix_rename_targets BIGINT,
    posix_renamed_from VARCHAR,
    posix_mode INTEGER,
    posix_bytes_read BIGINT,
    posix_bytes_written BIGINT,
    posix_max_byte_read BIGINT,
    posix_max_byte_written BIGINT,
    posix_consec_reads BIGINT,
    posix_consec_writes BIGINT,
    posix_seq_reads BIGINT,
    posix_seq_writes BIGINT,
    posix_rw_switches BIGINT,
    posix_mem_not_aligned BIGINT,
    posix_mem_alignment BIGINT,
    posix_file_not_aligned BIGINT,
    posix_file_alignment BIGINT,
    posix_max_read_time_size BIGINT,
    posix_max_write_time_size BIGINT,
    posix_size_read_0_100 BIGINT,
    posix_size_read_100_1k BIGINT,
    posix_size_read_1k_10k BIGINT,
    posix_size_read_10k_100k BIGINT,
    posix_size_read_100k_1m BIGINT,
    posix_size_read_1m_4m BIGINT,
    posix_size_read_4m_10m BIGINT,
    posix_size_read_10m_100m BIGINT,
    posix_size_read_100m_1g BIGINT,
    posix_size_read_1g_plus BIGINT,
    posix_size_write_0_100 BIGINT,
    posix_size_write_100_1k BIGINT,
    posix_size_write_1k_10k BIGINT,
    posix_size_write_10k_100k BIGINT,
    posix_size_write_100k_1m BIGINT,
    posix_size_write_1m_4m BIGINT,
    posix_size_write_4m_10m BIGINT,
    posix_size_write_10m_100m BIGINT,
    posix_size_write_100m_1g BIGINT,
    posix_size_write_1g_plus BIGINT,
    posix_stride1_stride BIGINT,
    posix_stride2_stride BIGINT,
    posix_stride3_stride BIGINT,
    posix_stride4_stride BIGINT,
    posix_stride1_count BIGINT,
    posix_stride2_count BIGINT,
    posix_stride3_count BIGINT,
    posix_stride4_count BIGINT,
    posix_access1_access BIGINT,
    posix_access2_access BIGINT,
    posix_access3_access BIGINT,
    posix_access4_access BIGINT,
    posix_access1_count BIGINT,
    posix_access2_count BIGINT,
    posix_access3_count BIGINT,
    posix_access4_count BIGINT,
    posix_fastest_rank INTEGER,
    posix_fastest_rank_bytes BIGINT,
    posix_slowest_rank INTEGER,
    posix_slowest_rank_bytes BIGINT,
    posix_f_open_start_timestamp DOUBLE,
    posix_f_read_start_timestamp DOUBLE,
    posix_f_write_start_timestamp DOUBLE,
    posix_f_close_start_timestamp DOUBLE,
    posix_f_open_end_timestamp DOUBLE,
    posix_f_read_end_timestamp DOUBLE,
    posix_f_write_end_timestamp DOUBLE,
    posix_f_close_end_timestamp DOUBLE,
    posix_f_read_time DOUBLE,
    posix_f_write_time DOUBLE,
    posix_f_meta_time DOUBLE,
    posix_f_max_read_time DOUBLE,
    posix_f_max_write_time DOUBLE,
    posix_f_fastest_rank_time DOUBLE,
    posix_f_slowest_rank_time DOUBLE,
    posix_f_variance_rank_time DOUBLE,
    posix_f_variance_rank_bytes BIGINT,
    log_uuid BINARY,
    row_id INTEGER DEFAULT nextval('posix_id_sequence') PRIMARY KEY,
    CONSTRAINT fk_posix_log_uuid FOREIGN KEY (log_uuid)
    REFERENCES logs (log_uuid)
);

CREATE TABLE stdio (
    row_id INTEGER DEFAULT nextval('stdio_id_sequence') PRIMARY KEY,
    log_uuid BINARY,
    id UBIGINT,
    rank INTEGER,
    stdio_opens BIGINT,
    stdio_fdopens BIGINT,
    stdio_reads BIGINT,
    stdio_writes BIGINT,
    stdio_seeks BIGINT,
    stdio_flushes BIGINT,
    stdio_bytes_read BIGINT,
    stdio_bytes_written BIGINT,
    stdio_max_byte_read BIGINT,
    stdio_max_byte_written BIGINT,
    stdio_fastest_rank INTEGER,
    stdio_fastest_rank_bytes BIGINT,
    stdio_slowest_rank INTEGER,
    stdio_slowest_rank_bytes BIGINT,
    stdio_f_open_start_timestamp DOUBLE,
    stdio_f_read_start_timestamp DOUBLE,
    stdio_f_write_start_timestamp DOUBLE,
    stdio_f_close_start_timestamp DOUBLE,
    stdio_f_open_end_timestamp DOUBLE,
    stdio_f_read_end_timestamp DOUBLE,
    stdio_f_write_end_timestamp DOUBLE,
    stdio_f_close_end_timestamp DOUBLE,
    stdio_f_read_time DOUBLE,
    stdio_f_write_time DOUBLE,
    stdio_f_meta_time DOUBLE,
    stdio_f_max_read_time DOUBLE,
    stdio_f_max_write_time DOUBLE,
    stdio_f_fastest_rank_time DOUBLE,
    stdio_f_slowest_rank_time DOUBLE,
    stdio_f_variance_rank_time DOUBLE,
    stdio_f_variance_rank_bytes BIGINT,
    CONSTRAINT fk_posix_log_uuid FOREIGN KEY (log_uuid)
    REFERENCES logs (log_uuid)
);

CREATE TABLE dxt_posix (
    row_id INTEGER DEFAULT nextval('dxt_posix_id_sequence') PRIMARY KEY,
    log_uuid BINARY,
    id UBIGINT,
    rank INTEGER,
    operation VARCHAR,
    segment INTEGER,
    "offset" UBIGINT,
    length UBIGINT,
    start_time DOUBLE,
    end_time DOUBLE,
    pthreadid BIGINT,
    CONSTRAINT fk_posix_log_uuid FOREIGN KEY (log_uuid)
    REFERENCES logs (log_uuid)
);


CREATE TABLE dxt_mpiio (
    row_id INTEGER DEFAULT nextval('dxt_mpiio_id_sequence') PRIMARY KEY,
    log_uuid BINARY,
    id UBIGINT,
    rank INTEGER,
    operation VARCHAR,
    segment INTEGER,
    "offset" UBIGINT,
    length UBIGINT,
    start_time DOUBLE,
    end_time DOUBLE,
    pthreadid BIGINT,
    CONSTRAINT fk_posix_log_uuid FOREIGN KEY (log_uuid)
    REFERENCES logs (log_uuid)
);
