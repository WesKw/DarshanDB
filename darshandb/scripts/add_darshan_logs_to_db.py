import duckdb

from argparse import ArgumentParser, Namespace
from pathlib import Path
from collections.abc import Iterator


def open_darshandb(db_path: Path, schema: Path):
    """
    Load the database schema.
    
    :param db_path: Path, Path to the database file. If None, an in-memory database is used instead
    :param schema: Path, Path to the schema file to generate the database tables. Should be compatible with duckdb.
    """
    connection = None
    # Create an in-memory db if db_path is none.
    if db_path is None:
        connection = duckdb.connect()
    else:
        connection = duckdb.connect(str(db_path.resolve()))

    with open(schema, "r") as f:
        schema_sql = f.read()

    connection.execute(schema_sql)

    return connection # return the connection to populate the db


def populate_darshandb(connection, parquet_logs: Iterator[Path]):
    """
    Populates the darshan database with user-specified parquet logs.

    :param connection: duckdb connection object
    :param parquet_logs: Iterator[Path], An iterator of paths to the parquet logs to insert
    """
    # sort logs so that JOBS and FILES are at the top of the database, since they 
    # are reference by the module tables
    def bring_job_to_top(name):
        if name == "JOBS":
            return 0
        elif name == "LOGS":
            return 1
        elif name == "FILES":
            return 2
        else:
            return 3

    sorted_logs = sorted(parquet_logs, key=lambda x: bring_job_to_top(x.stem))

    for log in sorted_logs:
        log_name = log.stem.lower()
        # get columns
        # columns = [
        #     r[0] for r in connection.execute("""
        #         SELECT column_name
        #         from information_schema.columns
        #         WHERE table_name = '{log_name}' AND column_name <> 'row_id'
        #         ORDER BY ordinal_position
        #     """).fetchall()
        # ]
        # cols = ', '.join(columns)

        # this is unsafe
        print(f"Adding parquet {log_name}")
        connection.execute(f"""
            INSERT INTO {log_name} BY NAME
            SELECT * FROM read_parquet('{log.resolve()}', union_by_name=True)
        """)
        connection.table(f"{log_name}").show()


def close_darshandb(connection):
    """
    Closes the darshan database connection.

    :param connection: duckdb connection object
    """
    connection.close()


def insert_darshan_logs(args: Namespace):
    """
    Inserts darshan logs into a duckdb database.

    :param args: Namespace, contains the arguments passed to the script.
    """
    if args.overwrite and args.db_name is None:
        raise ValueError("Cannot overwrite an in-memory database. Please specify a database name.")

    if args.overwrite and Path(args.db_name).exists():
        Path(args.db_name).unlink()

    log_path = Path(args.parquet_logs)
    db_name = Path(args.db_name)
    schema = Path(args.schema)

    # generator for log paths
    logs = log_path.glob("**/*.parquet")

    connection = open_darshandb(db_name, schema)
    populate_darshandb(connection, logs)
    close_darshandb(connection)


"""This file takes a set of darshan logs and saves it to a duckdb file."""
if __name__ == "__main__":
    args = ArgumentParser()
    args.add_argument(
        "--parquet-logs", type=str, required=True, 
        help="Path to the root directory containing parquet logs to be inserted into the database. " \
        "These should be generated form convert_darshan_logs_to_parquet.py"
    )
    args.add_argument(
        "--db-name", type=str,
        help="The name of the duckdb database to create. If unspecified, the database will be kept in memory. " \
        "If the database already exists, it will be appended to."
    )
    args.add_argument(
        "--overwrite", action="store_true",
        help="If the database already exists, overwrite it instead of appending to it."
    )
    args.add_argument(
        "--schema", type=str, help="The schema file to use for the database.", required=True
    )
    args = args.parse_args()

    insert_darshan_logs(args)

    # if args.overwrite and args.db_name is None:
    #     raise ValueError("Cannot overwrite an in-memory database. Please specify a database name.")

    # if args.overwrite and Path(args.db_name).exists():
    #     Path(args.db_name).unlink()

    # log_path = Path(args.parquet_logs)
    # db_name = Path(args.db_name)
    # schema = Path(args.schema)

    # # generator for log paths
    # logs = log_path.glob("**/*.parquet")

    # connection = open_darshandb(db_name, schema)
    # populate_darshandb(connection, logs)
    # close_darshandb(connection)
