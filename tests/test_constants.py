# Correct columns to see in each created table. For the modules, the rows should match
# whatever the columns that the current darshan module supports.
JOB_COLUMNS = {
    "uid", "start_time_sec", "start_time_nsec", "end_time_sec",
    "end_time_nsec", "nprocs", "jobid", "run_time", "log_ver", "metadata",
    "exe", "arguments", "job_uuid"
}
LOG_COLUMNS = {
    "log_uuid", "job_uuid", "path", "pid", "parent_pid", "posix_size", "stdio_size",
    "lustre_size", "heatmap_size", "dxt_posix_size", "dxt_mpiio_size"
}
FILE_COLUMNS = {"id", "path"}
POSIX_COLUMNS = {
    "rank", "id", "posix_opens", "posix_filenos", "posix_dups", "posix_reads",
    "posix_writes", "posix_seeks", "posix_stats", "posix_mmaps", "posix_fsyncs",
    "posix_fdsyncs", "posix_rename_sources", "posix_rename_targets",
    "posix_renamed_from", "posix_mode", "posix_bytes_read", "posix_bytes_written",
    "posix_max_byte_read", "posix_max_byte_written", "posix_consec_reads",
    "posix_consec_writes", "posix_seq_reads", "posix_seq_writes", "posix_rw_switches",
    "posix_mem_not_aligned", "posix_mem_alignment", "posix_file_not_aligned",
    "posix_file_alignment","posix_max_read_time_size","posix_max_write_time_size",
    "posix_size_read_0_100","posix_size_read_100_1k","posix_size_read_1k_10k",
    "posix_size_read_10k_100k","posix_size_read_100k_1m","posix_size_read_1m_4m",
    "posix_size_read_4m_10m","posix_size_read_10m_100m","posix_size_read_100m_1g",
    "posix_size_read_1g_plus","posix_size_write_0_100","posix_size_write_100_1k",
    "posix_size_write_1k_10k","posix_size_write_10k_100k","posix_size_write_100k_1m",
    "posix_size_write_1m_4m","posix_size_write_4m_10m","posix_size_write_10m_100m",
    "posix_size_write_100m_1g","posix_size_write_1g_plus","posix_stride1_stride",
    "posix_stride2_stride","posix_stride3_stride","posix_stride4_stride",
    "posix_stride1_count","posix_stride2_count","posix_stride3_count",
    "posix_stride4_count","posix_access1_access","posix_access2_access",
    "posix_access3_access","posix_access4_access","posix_access1_count",
    "posix_access2_count","posix_access3_count","posix_access4_count",
    "posix_fastest_rank","posix_fastest_rank_bytes","posix_slowest_rank",
    "posix_slowest_rank_bytes","posix_f_open_start_timestamp",
    "posix_f_read_start_timestamp","posix_f_write_start_timestamp",
    "posix_f_close_start_timestamp","posix_f_open_end_timestamp",
    "posix_f_read_end_timestamp","posix_f_write_end_timestamp",
    "posix_f_close_end_timestamp","posix_f_read_time","posix_f_write_time",
    "posix_f_meta_time","posix_f_max_read_time","posix_f_max_write_time",
    "posix_f_fastest_rank_time","posix_f_slowest_rank_time",
    "posix_f_variance_rank_time","posix_f_variance_rank_bytes","log_uuid","row_id"
}
STDIO_COLUMNS = []
DXT_COLUMNS = []
