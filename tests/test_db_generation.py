import pytest

# from test_constants import 
from importlib.resources import files
from pathlib import Path
from darshandb.scripts.add_darshan_logs_to_db import open_darshandb

# from test_constants import LOG_COLUMNS


# If any updates are made to the darshan schema (i.e. new information is
# added to a darshan log file), then this should fail.
def test_schema():
    db_path = None # use None for an in-memory connection
    schema = files("darshandb.sql-schema").joinpath("darshan_db_schema.sql")

    # generate an in-memory connection
    connection = open_darshandb(db_path, schema)

    # todo:: check schema

    connection.close()