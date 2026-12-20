"""Optional UCI Retail round trip through the disposable PostgreSQL fixture."""
import hashlib
import os
from pathlib import Path
import shutil
import sys

import duckdb

root = Path(sys.argv[2])
fixture = Path(os.environ["PROKRUST_RETAIL_FIXTURE"])
# prokrust-ai/datasets, uci-retail/v1 @ e78434217f72860a6c3c2ba698de0693d5b42c9a
tables = {
    "customers": "67b73d2605c5737b04d4c9a78683004bfecd404265f89ac00ad5f82392a45201",
    "products": "90cb89d7b460f084f411fe1d1bf8ba9d72fcc51a397c063f7ca7efbd8d03aa2d",
    "invoices": "0e592b868a2624637cd3889684773275307292e49a35c926d418bc2020e8bfc9",
    "invoice_lines": "13995f173d21d01d2fa573954ceb66d8e564bdf4ff5877f30821dda3077a084b",
}
types = {
    "BIGINT": "bigint",
    "TIMESTAMP WITH TIME ZONE": "timestamptz",
    "TIMESTAMPTZ_NS": "timestamptz",
    "TIMESTAMP_NS WITH TIME ZONE": "timestamptz",
    "VARCHAR": "text",
    "DOUBLE": "double precision",
}
db = duckdb.connect()
db.sql("SET TimeZone='UTC'")
for name, digest in tables.items():
    path = fixture / f"{name}.parquet"
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError(f"Unexpected file digest for {name}")
    source = db.read_parquet(str(path))
    if sys.argv[1] == "prepare":
        schema = ", ".join(f'"{k}" {types[str(v)]}' for k, v in zip(source.columns, source.types))
        csv = root / f"{name}.csv"
        source.write_csv(str(csv), header=False)
        with (root / "import.sql").open("a") as script:
            script.write(f"CREATE TABLE retail.{name} ({schema});\n")
            script.write(f"GRANT SELECT ON retail.{name} TO reader_pw;\n")
            script.write(f"COPY retail.{name} FROM STDIN WITH (FORMAT csv);\n")
            with csv.open() as rows:
                shutil.copyfileobj(rows, script)
            script.write("\\.\n")
    else:
        result = db.read_parquet(str(root / f"{name}-*.parquet"))
        if source.columns != result.columns or any(
            left.except_(right).limit(1).fetchall() for left, right in [(source, result), (result, source)]
        ):
            raise ValueError(f"Table mismatch for {name}")
        print(f"{name} matches {source.shape[0]} rows")
