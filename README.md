# DarshanDB

A small set of scripts for converting darshan logs into parquet files, that can
be further imported into a database-type system, either with a standalone database
file or a data lake system.


## Setup

The conversion scripts require:
- Apache pyarrow
- duckdbt
- darshan

All of which can be installed within a python environment.


## Usage

### Converting darshan logs to parquet files

The script `convert_darshan_to_parquet.py` will convert a directory of darshan files
to parquet files for easier use in database frameworks. Each module is split into its
own parquet file, along with `JOBS`, `FILES`, and `LOGS` as extra metadata files to
keep the structure of darshan logs.

### Inserting into a DuckDB database

The script `add_darshan_logs_to_db.py` inserts all log data converted by 
`convert_darshan_to_parquet.py` into a table generated with duckdb.

