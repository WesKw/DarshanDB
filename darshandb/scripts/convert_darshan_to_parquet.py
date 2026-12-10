import argparse
import logging
import uuid
import re

import darshan
import pandas
import pyarrow
import pyarrow.parquet

from pathlib import Path
from darshan.backend import cffi_backend as darshan_backend

from constants import STATIC_UUID4_NAMESPACE
from constants import SUPPORTED_DARSHAN_MODULES
from constants import SUPPORTED_DXT_MODULES


logger = logging.getLogger(__name__)

 # we need this in order to track logs. We might get logs that are out of order
 # It's possible that there will be overlapping IDs. 
PID_MAPPING = {}


def get_job_uuid(log: Path) -> tuple[uuid.UUID, str, str]:
    """
    Gets or generates a UUID for a job. Repeat PIDs across multiple logs all have the same parent
    process, so they're all a part of the same job.

    Job uuids are generated using a statuc uuid4 namespace and the directory that all the logs are in.
    This ensures that we know which job each log belonds to because we can easily generate the uuid from
    a given log.
    
    :param log: Path, The path to the darshan log file.
    :return: tuple[uuid.UUID, str, str], The job UUID, parent PID, and child PID all in one object.
    """
    pids = re.findall(r"id\d+-\d+_", log.name)[0] # guaranteed in log file name
    parent_pid = pids.replace("id", "").split("-")[0]
    child_pid = pids.replace("id", "").split("-")[1].replace("_", "")

    if parent_pid not in PID_MAPPING:
        PID_MAPPING[parent_pid] = uuid.uuid5(STATIC_UUID4_NAMESPACE, str(log.parent)) # generate a uuid based on the directory of the log location
    job_uuid = PID_MAPPING[parent_pid]

    return job_uuid, parent_pid, child_pid


def _logs_to_table(report: darshan.DarshanReport, log_uuid: uuid.UUID, job_uuid: uuid.UUID, pid: str, parent_pid: str, log_path: Path) -> pyarrow.Table:
    """
    Generates a table with log-specific metadata. That way we can directly tie log files to 
    traced files for each job and quick querying of workers for each job.
    
    :param report: darshan.DarshanReport, The darshan report object.
    :param log_uuid: uuid.UUID, The UUID for the log file.
    :param job_uuid: uuid.UUID, The UUID for the job.
    :param pid: str, The PID of the process that generated the log.
    :param parent_pid: str, The parent PID of the process that generated the log.
    :param log_path: Path, The path to the darshan log file.
    :return: pyarrow.Table, A table with log-specific metadata.
    """
    # print(report._modules)
    schema = pyarrow.schema({
        "log_uuid": pyarrow.binary(),
        "job_uuid": pyarrow.binary(),
        "path": pyarrow.string(),
        "pid": pyarrow.string(),
        "parent_pid": pyarrow.string(),
        "posix_size": pyarrow.int64(),
        "stdio_size": pyarrow.int64(),
        "lustre_size": pyarrow.int64(),
        "heatmap_size": pyarrow.int64(),
        "dxt_posix_size": pyarrow.int64(),
        "dxt_mpiio_size": pyarrow.int64(),
    })

    log_metadata = {
        "log_uuid": [log_uuid.bytes],
        "job_uuid": [job_uuid.bytes],
        "posix_size": [report._modules.get("POSIX", {}).get("len", -1)], # set size to -1 if not found
        "stdio_size": [report._modules.get("STDIO", {}).get("len", -1)],
        "lustre_size": [report._modules.get("LUSTRE", {}).get("len", -1)],
        "heatmap_size": [report._modules.get("HEATMAP", {}).get("len", -1)],
        "dxt_posix_size": [report._modules.get("DXT_POSIX", {}).get("len", -1)],
        "dxt_mpiio_size": [report._modules.get("DXT_MPIIO", {}).get("len", -1)],
        "pid": [pid],
        "parent_pid": [parent_pid],
        "path": [str(log_path.resolve())]
    }
    return pyarrow.table(log_metadata, schema=schema)


def _file_paths_to_table(report: darshan.DarshanReport) -> pyarrow.Table:
    """
    Generates table containing files.
    Name records: one row per record ``id`` with its file path, to join against modules.
    
    :param report: darshan.DarshanReport, The darshan report object.
    :return: pyarrow.Table, A table with file paths.
    """
    # todo:: Need to check if file already exists in the parquet files but contains a different
    #        path. The chance of this is extremely unlikely but not impossible.
    report.read_name_records()
    names = report.name_records
    return pyarrow.table({
        "id": pyarrow.array(list(names.keys()), type=pyarrow.uint64()),
        "path": pyarrow.array(list(names.values()), type=pyarrow.string()),
    })


def _module_to_table(report: darshan.DarshanReport, module: str, log_uuid: uuid.UUID) -> pyarrow.Table:
    """
    Generates tables for counter based modules (POSIX, STDIO, MPI-IO, ...): one row per (record, rank).
    
    :param report: darshan.DarshanReport, The darshan report object.
    :param module: str, The name of the module to generate a table for.
    :param log_uuid: uuid.UUID, The UUID for the log file.
    :return: pyarrow.Table, A table with module data.
    """
    report.mod_read_all_records(module, dtype="numpy", warnings=False)
    dfs = report.records[module].to_df()
    counters = dfs["counters"]
    fcounters = dfs.get("fcounters")
    if fcounters is not None and not fcounters.empty:
        df = counters.merge(fcounters, on=["id", "rank"], how="outer")
    else:
        df = counters

    table = pyarrow.Table.from_pandas(df, preserve_index=False)
    column = pyarrow.array([log_uuid.bytes] * table.num_rows, type=pyarrow.binary())
    table = table.append_column("log_uuid", column)
    return table


def _dxt_to_table(report: darshan.DarshanReport, module: str, log_uuid: uuid.UUID) -> pyarrow.Table:
    """
    Generates tables for DXT modules: exploded so that every read/write operation is its own row.
    
    :param report: darshan.DarshanReport, The darshan report object.
    :param module: str, The name of the module to generate a table for.
    :param log_uuid: uuid.UUID, The UUID for the log file.
    :return: pyarrow.Table, A table with DXT module data.
    """
    report.mod_read_all_dxt_records(module, dtype="dict", warnings=False)
    records = report.records[module]

    columns = {
        "id": [],
        "rank": [],
        "operation": [],
        "segment": [],
        "offset": [],
        "length": [],
        "start_time": [],
        "end_time": [],
        "log_uuid": []
    }
    extra_segment_fields: set[str] = set()

    for i in range(len(records)):
        rec = records[i]
        for operation in ("read", "write"):
            for segment, seg in enumerate(rec[f"{operation}_segments"]):
                columns["id"].append(rec["id"])
                columns["rank"].append(rec["rank"])
                columns["operation"].append(operation)
                columns["segment"].append(segment)
                columns["offset"].append(seg["offset"])
                columns["length"].append(seg["length"])
                columns["start_time"].append(seg["start_time"])
                columns["end_time"].append(seg["end_time"])
                columns["log_uuid"].append(log_uuid.bytes)
                # Newer darshan versions can attach extra per-segment fields
                # (e.g. pthread_id / extra_info); keep them as columns too.
                for key in seg.keys() - columns.keys():
                    extra_segment_fields.add(key)

    if extra_segment_fields:
        # Rare path: second pass to collect extra fields, aligned with the rows above.
        for key in sorted(extra_segment_fields):
            columns[key] = [
                seg.get(key)
                for i in range(len(records))
                for operation in ("read", "write")
                for seg in records[i][f"{operation}_segments"]
            ]

    schema = {
        "id": pyarrow.uint64(),
        "rank": pyarrow.int64(),
        "hostname": pyarrow.string(),
        "operation": pyarrow.string(),
        "segment": pyarrow.int64(),
        "offset": pyarrow.int64(),
        "length": pyarrow.int64(),
        "start_time": pyarrow.float64(),
        "end_time": pyarrow.float64(),
        "log_uuid": pyarrow.binary(),
    }
    return pyarrow.table(
        {name: pyarrow.array(values, type=schema.get(name)) for name, values in columns.items()}
    )


def _heatmap_to_table(report: darshan.DarshanReport, log_uuid: uuid.UUID) -> pyarrow.Table:
    """
    Generates a table for the heatmap module: one row per (heatmap module, rank, operation, time bin).
    
    :param report: darshan.DarshanReport, The darshan report object.
    :param log_uuid: uuid.UUID, The UUID for the log file.
    :return: pyarrow.Table, A table with heatmap data.
    """
    report.read_all_heatmap_records()
    frames = []
    for heatmap_module, heatmap in report.heatmaps.items():
        bin_width = heatmap._bin_width_seconds
        for operation in ("read", "write"):
            df = heatmap.to_df(ops=[operation], interval_index=False)
            df = df.reset_index().melt(id_vars="rank", var_name="bin", value_name="bytes")
            df.insert(0, "module", str(heatmap_module))
            df.insert(2, "operation", operation)
            df["bin_start"] = df["bin"] * bin_width
            df["bin_end"] = (df["bin"] + 1) * bin_width
            frames.append(df)
    df = pandas.concat(frames, ignore_index=True)
    df = df.astype({"rank": "int64", "bin": "int64", "bytes": "int64"})
    
    table = pyarrow.Table.from_pandas(df, preserve_index=False)
    uuid_column = pyarrow.array([log_uuid.bytes] * table.num_rows, type=pyarrow.binary())
    table = table.append_column("log_uuid", uuid_column)
    return table


def _lustre_to_table(report: darshan.DarshanReport, log_uuid: uuid.UUID) -> pyarrow.Table:
    """
    Generates a table for the LUSTRE module: one row per file stripe component.
    
    :param report: darshan.DarshanReport, The darshan report object.
    :param log_uuid: uuid.UUID, The UUID for the log file.
    :return: pyarrow.Table, A table with LUSTRE data.
    """
    # pydarshan's dtype="pandas" combines the per-record frames itself, but their "id"
    # columns mix int64/uint64 and get promoted to float64, corrupting the ids. Read
    # the records individually and normalise "id" to uint64 before combining.
    frames = []
    while (rec := darshan_backend.log_get_record(report.log, "LUSTRE", dtype="pandas")) is not None:
        frames.append(rec["components"].astype({"id": "uint64"}))
    df = pandas.concat(frames, ignore_index=True)
    table = pyarrow.Table.from_pandas(df, preserve_index=False)
    uuid_column = pyarrow.array([log_uuid.bytes] * table.num_rows, type=pyarrow.binary())
    table = table.append_column("log_uuid", uuid_column)
    return table


def _job_to_table(report: darshan.DarshanReport, log_path: Path, job_uuid: uuid.UUID) -> pyarrow.Table:
    """
    Job metadata: a single row with every job field as a column.

    :param report: darshan.DarshanReport, The darshan report object.
    :param log_path: Path, The path to the log file.
    :param job_uuid: uuid.UUID, The UUID for the job.
    :return: pyarrow.Table, A table with job metadata.
    """
    job = dict(report.metadata["job"])
    # Free-form key/value metadata (lib_ver, MPI-IO hints, ...) can differ between
    # logs, so it is kept as a map column to keep the schema stable.
    metadata = job.pop("metadata", {}) or {}
    row = {key: [value] for key, value in job.items()}
    row["uid"] = [str(job.get("uid"))]  # convert to string for db

    # save row as a string to easily convert to a db
    row["metadata"] = pyarrow.array(
        [";".join(f"{k}={v}" for k, v in metadata.items())], type=pyarrow.string()
    )

    # ATLAS-specific job things.
    try:
        exe_split = report.metadata.get("exe", "").split()
        row["exe"] = [exe_split[0]]
        row["arguments"] = [" ".join(exe_split[1:])]
    except:
        raise ValueError("Could not get exe from darshan log.")

    row["job_uuid"] = [job_uuid.bytes]

    return pyarrow.table(row)


def _write(table: pyarrow.Table, path: Path, name: str) -> None:
    """
    Writes a pyarrow table to a parquet file.
    Parquet files are generated for easy insertion of log data into a database file.

    :param table: pyarrow.Table, The table to write to a parquet file.
    :param path: Path, The path to write the parquet file to.
    :param name: str, The name of the table being written.
    """
    pyarrow.parquet.write_table(table, path)
    logger.info("Wrote %s (%d rows) to %s", name, table.num_rows, path)


def convert_log(log: Path, output_dir: Path | None = None) -> dict[str, Path]:
    """
    Convert a darshan log into one parquet file per module, plus the job metadata
    and a record id -> file path mapping.

    Files are written to ``output_dir/<MODULE>.parquet``, ``output_dir/JOB.parquet`` and
    ``output_dir/FILE_PATHS.parquet`` (default: ``./<log stem>/``). Returns a mapping of
    module name (or ``"JOB"`` / ``"FILES"``) to written file.

    :param log: Path, The path to the darshan log file.
    :param output_dir: Path | None, The directory to write the parquet files to.
    :return: dict[str, Path], A mapping of module name to written parquet file path
    """
    log = Path(log)
    output_dir = Path(output_dir) if output_dir is not None else Path.cwd() / log.stem
    output_dir.mkdir(parents=True, exist_ok=True)

    # generate UUIDs for logs and jobs.
    job_uuid, parent_pid, child_pid = get_job_uuid(log) # generate a unique job id as the primary key in a db

    # generating a uuid for the log based on the full path (that way we can easily check if a log has already been inserted into the db)
    log_uuid = uuid.uuid4(STATIC_UUID4_NAMESPACE, str(log)) # generate a unique log id as the primary key in a db

    written = {}
    with darshan.DarshanReport(str(log), read_all=False) as report:
        # write log file metadata
        table = _logs_to_table(report, log_uuid, job_uuid, child_pid, parent_pid, log)
        # write the log table
        path = output_dir / "LOGS.parquet"
        _write(table, path, "LOGS")
        written["LOGS"] = path

        path = output_dir / "FILES.parquet"
        _write(_file_paths_to_table(report), path, "FILES")
        written["FILES"] = path

        path = output_dir / "JOBS.parquet"
        _write(_job_to_table(report, log, job_uuid), path, "JOBS")
        written["JOBS"] = path

        for module in report.modules:
            table = None # init

            if module in SUPPORTED_DXT_MODULES:
                table = _dxt_to_table(report, module, log_uuid)
            elif module in SUPPORTED_DARSHAN_MODULES:
                if module == "HEATMAP":
                    # table = _heatmap_to_table(report, log_uuid)
                    continue
                elif module == "LUSTRE":
                    # table = _lustre_to_table(report, log_uuid)
                    continue
                else:
                    table = _module_to_table(report, module, log_uuid)
            else:
                logger.warning("Skipping unsupported module %s in %s", module, log)
                continue

            if not table: # we should always fail if a module passes every check but no table is created.
                raise Exception(f"Something went wrong. Could not create table for module: {module}")

            path = output_dir / f"{module}.parquet"
            _write(table, path, module)
            written[module] = path

    return written


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=__doc__ or "Convert darshan logs to parquet files. Each module is split into its own parquet file. This is an adjustment step towards converting darshan files into a warehouse/datalakehouse-friendly format."
    )
    parser.add_argument("log_directory", type=Path, help="Root directory of all darshan log files.")
    parser.add_argument(
        "-o", "--output-dir", type=Path, default=Path.cwd(),
        help="directory to write into; each log gets a <log stem>/ subdirectory",
    )
    parser.add_argument("-r", "--recursive", action="store_true", help="Traverse root directory recursively.")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    pattern = "**/*.darshan" if args.recursive else "*.darshan"
    logs = sorted(args.log_directory.glob(pattern)) # sort files for consistency
    if not logs:
        logger.warning("No darshan logs found in %s", args.log_directory)

    for log in logs:
        convert_log(log, args.output_dir / log.stem)
