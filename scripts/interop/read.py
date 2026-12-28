"""Read the published mirror independently of the TypeScript writers."""

import json
from pathlib import Path
import sys


def read_delta(root):
    from deltalake import DeltaTable

    table = DeltaTable(str(root))
    return table.version(), None, table.to_pyarrow_table(engine="datafusion")


def read_iceberg(root):
    from pyiceberg.table import StaticTable

    metadata = root / "_iceberg" / "metadata"
    versions = {
        int(path.name[1:].split(".")[0]): path
        for path in metadata.glob("v[0-9]*.metadata.json")
    }
    version = max(versions)
    table = StaticTable.from_metadata(versions[version].as_uri())
    if table.properties.get("xtable.source.format") == "HUDI":
        fields = table.spec().fields
        assert [(field.name, str(field.transform)) for field in fields] == [("part", "identity")]
        assert list(table.scan(row_filter="part = 'absent'").plan_files()) == []
        assert len(list(table.scan(row_filter="part = 'p1'").plan_files())) >= 1
    return version, table.metadata.format_version, table.scan().to_arrow()


kind, folder = sys.argv[1:]
read = {"iceberg": read_iceberg, "delta": read_delta}[kind]
version, format_version, data = read(Path(folder))
rows = sorted(data.to_pylist(), key=lambda row: row["id"])
for row in rows:
    row["id"] = str(row["id"])
print(json.dumps({"version": version, "formatVersion": format_version, "rows": rows}))
