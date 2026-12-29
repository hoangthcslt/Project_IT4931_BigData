"""Read and execute the .sql files next to this module."""

import os

SQL_DIR = os.path.dirname(os.path.abspath(__file__))


def statements(filename):
    """Statements of a .sql file. Comment lines are dropped, ';' separates statements."""
    with open(os.path.join(SQL_DIR, filename), encoding="utf-8") as f:
        code = "".join(line for line in f if not line.lstrip().startswith("--"))
    return [s.strip() for s in code.split(";") if s.strip()]


def execute_file(spark, filename):
    for statement in statements(filename):
        spark.sql(statement)


def query_files():
    """{'1': 'q1_....sql', ...}"""
    return {n[1]: n for n in sorted(os.listdir(SQL_DIR)) if n[0] == "q" and n.endswith(".sql")}
