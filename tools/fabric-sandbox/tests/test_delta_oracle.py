from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import pyarrow as pa
import pyarrow.ipc as ipc
import pytest
from deltalake import DeltaTable

from fabricqueryr_sandbox.delta_oracle import (
    _write_local_fixtures,
    main,
    redact_error,
    read_delta_snapshot,
    read_delta_table,
    storage_options,
    write_ipc,
)


def test_onelake_delta_reader_encodes_each_path_segment_once(monkeypatch):
    # Check what the pinned client sends, including a literal percent sign.
    paths = []

    class Capture(BaseHTTPRequestHandler):
        def do_GET(self):
            paths.append(self.path)
            self.send_error(403)

    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    root = "Sales.Lakehouse/Tables/dbo/caf%C3%A9%20data%25"
    with ThreadingHTTPServer(("127.0.0.1", 0), Capture) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with pytest.raises(OSError, match="403"):
                DeltaTable(
                    f"abfss://workspace@onelake.dfs.fabric.microsoft.com/{root}",
                    storage_options={
                        "use_fabric_endpoint": "true",
                        "bearer_token": "offline",
                        "allow_http": "true",
                        "azure_storage_endpoint": f"http://127.0.0.1:{server.server_port}",
                    },
                )
        finally:
            server.shutdown()
            thread.join()
    assert paths[0] == f"/workspace/{root}/_delta_log/_last_checkpoint"


def test_storage_options_keep_onelake_tokens_in_the_environment(monkeypatch):
    monkeypatch.setenv("FABRIC_TEST_STORAGE_TOKEN", "secret-token")

    assert storage_options(
        "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Tables/table"
    ) == {
        "bearer_token": "secret-token",
        "use_fabric_endpoint": "true",
    }
    assert storage_options("/tmp/local-delta") is None


def test_storage_options_require_a_token_for_abfs(monkeypatch):
    monkeypatch.delenv("FABRIC_TEST_STORAGE_TOKEN", raising=False)

    with pytest.raises(RuntimeError, match="FABRIC_TEST_STORAGE_TOKEN"):
        storage_options(
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/"
            "item/Tables/table"
        )


def test_oracle_errors_redact_the_storage_token(monkeypatch):
    monkeypatch.setenv("FABRIC_TEST_STORAGE_TOKEN", "secret-token")

    assert redact_error("request failed for secret-token") == (
        "request failed for <redacted>"
    )


def test_local_fixture_oracle_covers_versions_projection_and_empty_schema(
    tmp_path: Path,
):
    manifest = _write_local_fixtures(tmp_path)
    cases = {case["name"]: case for case in manifest["cases"]}

    latest = read_delta_table(str(tmp_path / "primitive"))
    version_zero = read_delta_table(str(tmp_path / "primitive"), version=0)
    projected = read_delta_table(
        str(tmp_path / "primitive"),
        columns=["name", "id", "amount"],
    )
    empty = read_delta_table(str(tmp_path / "empty"))
    evolved = read_delta_table(str(tmp_path / "schema_evolved"))
    evolved_zero = read_delta_table(
        str(tmp_path / "schema_evolved"),
        version=0,
    )
    nested = read_delta_table(str(tmp_path / "nested"))
    scalars = read_delta_table(str(tmp_path / "scalar_boundaries"))
    mutated, mutated_metadata = read_delta_snapshot(str(tmp_path / "mutated"))
    mutated_zero = read_delta_table(str(tmp_path / "mutated"), version=0)
    deletion_vector_capable = DeltaTable(
        str(tmp_path / "deletion_vector_capable")
    )
    row_tracking_capable = DeltaTable(str(tmp_path / "row_tracking_capable"))
    large_deletion_vector = DeltaTable(
        str(tmp_path / "large_deletion_vector")
    )

    assert set(cases) == {
        "primitive_latest",
        "primitive_version_0",
        "primitive_projection",
        "primitive_limit_zero",
        "primitive_limit_all",
        "primitive_limit_partial",
        "primitive_projection_limit",
        "nested_limit_partial",
        "mutated_limit_partial",
        "typed_partitions",
        "string_partitions",
        "checkpointed_partitions",
        "empty",
        "empty_limit",
        "schema_evolved",
        "schema_evolved_version_0",
        "nested",
        "scalar_boundaries",
        "mutated_latest",
        "mutated_version_0",
        "deletion_vector_feature_without_vectors",
        "row_tracking_writer_feature",
    }
    assert all(
        {
            "expected_rows",
            "expected_version",
            "expected_columns",
        }.issubset(case)
        for case in cases.values()
    )
    assert latest.num_rows == 5
    assert version_zero.num_rows == 2
    assert projected.column_names == ["name", "id", "amount"]
    assert projected.schema.field("amount").type == pa.string()
    assert b"" in latest.column("payload").to_pylist()
    assert "café / 数据=100%" in latest.column("category").to_pylist()
    assert empty.num_rows == 0
    assert empty.column_names == latest.column_names
    assert evolved.column_names == ["id", "name", "evolved_value"]
    assert evolved_zero.column_names == ["id", "name"]
    assert nested.num_rows == 3
    assert nested.column("scores")[1].as_py() == [2, 3]
    assert nested.column("longs")[1].as_py() == [2, 3]
    assert (
        nested.schema.field("profile").type.field("amount").type
        == pa.string()
    )
    assert (
        nested.schema.field("items").type.value_type.field("amount").type
        == pa.string()
    )
    assert (
        nested.schema.field("attributes").type.item_type.field("amount").type
        == pa.string()
    )
    nested_items = nested.column("items").combine_chunks()
    assert nested_items.values.null_count == 1
    assert nested_items.values[2].as_py() is None
    assert nested_items.values[3].as_py() == {
        "label": None,
        "amount": None,
        "code": None,
    }
    nested_attributes = nested.column("attributes").combine_chunks()
    assert nested_attributes.items.null_count == 1
    assert nested_attributes.items[1].as_py() is None
    assert nested_attributes.items[2].as_py() == {
        "enabled": None,
        "amount": None,
    }
    assert scalars.num_rows == 3
    assert scalars.schema.field("whole_decimal").type == pa.string()
    assert scalars.schema.field("scaled_decimal").type == pa.string()
    assert sorted(
        zip(
            mutated.column("id").to_pylist(),
            mutated.column("label").to_pylist(),
            strict=True,
        )
    ) == [
        (1, "one"),
        (3, "three-updated"),
        (4, "four"),
    ]
    assert sorted(mutated_zero.column("id").to_pylist()) == [1, 2, 3]
    assert mutated_metadata["version"] == 3
    assert mutated_metadata["active_file_count"] >= 1
    assert mutated_metadata["row_count"] == 3
    capable_protocol = deletion_vector_capable.protocol()
    assert "deletionVectors" in capable_protocol.reader_features
    assert deletion_vector_capable.get_add_actions().column(
        "num_records"
    ).to_pylist() == [65_537]
    assert deletion_vector_capable.deletion_vectors().read_all().num_rows == 0
    row_tracking_protocol = row_tracking_capable.protocol()
    assert row_tracking_protocol.reader_features is None
    assert "rowTracking" in row_tracking_protocol.writer_features
    assert row_tracking_capable.to_pyarrow_table(engine="datafusion").to_pydict() == {
        "id": [1, 2],
        "label": ["one", "two"],
    }
    large_vectors = large_deletion_vector.deletion_vectors().read_all()
    large_mask = large_vectors.column("selection_vector")[0].as_py()
    assert len(large_mask) == 100_000
    assert sum(not selected for selected in large_mask) == 3
    assert [large_mask[index] for index in (0, 1, 65_536, 65_537, 99_999)] == [
        False,
        True,
        False,
        True,
        False,
    ]
    warehouse_invalid = DeltaTable(
        str(tmp_path / "warehouse_invalid_columns")
    ).to_pyarrow_table(engine="datafusion")
    assert warehouse_invalid.column_names == ["id", "display name"]

    ipc_path = tmp_path / "oracle.arrow"
    write_ipc(projected, ipc_path)
    with ipc_path.open("rb") as stream:
        restored = ipc.open_file(stream).read_all()
    assert restored.equals(projected)

    metadata_path = tmp_path / "oracle.json"
    cli_path = tmp_path / "oracle-cli.arrow"
    assert (
        main(
            [
                "read",
                "--uri",
                str(tmp_path / "primitive"),
                "--output",
                str(cli_path),
                "--metadata-output",
                str(metadata_path),
                "--version",
                "0",
                "--column",
                "id",
            ]
        )
        == 0
    )
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert metadata["version"] == 0
    assert metadata["row_count"] == 2
    assert metadata["column_names"] == ["id"]
    assert metadata["reader_features"] == ["timestampNtz"]
    assert metadata["partition_columns"] == ["category"]
    assert metadata["configuration"] == {}
