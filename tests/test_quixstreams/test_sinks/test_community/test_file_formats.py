import gzip
import json

import pytest

from quixstreams.sinks.community.file.formats import JSONFormat, ParquetFormat
from quixstreams.sinks.community.file.local import LocalFileSink


@pytest.mark.parametrize(
    "key, expected_key",
    [
        ("customer-42", "customer-42"),
        ("", ""),
        ("München", "München"),
        (b"customer-42", "customer-42"),
        (42, "42"),
        (None, "None"),
    ],
)
@pytest.mark.parametrize("format_name", ["json", "json-gzip", "parquet"])
def test_local_file_sink_serializes_message_key(
    tmp_path, monkeypatch, key, expected_key, format_name
):
    if format_name == "parquet":
        pq = pytest.importorskip("pyarrow.parquet")
        format = ParquetFormat()
    else:
        format = JSONFormat(compress=format_name == "json-gzip")
    monkeypatch.chdir(tmp_path)
    sink = LocalFileSink(directory="data", format=format)
    value = {"amount": 25}
    sink.add(
        value=value,
        key=key,
        timestamp=1700000000000,
        headers=[],
        topic="orders",
        partition=0,
        offset=0,
    )
    sink.flush()

    output = (
        tmp_path
        / "data"
        / "orders"
        / "0"
        / f"0000000000000000000{format.file_extension}"
    )
    if format_name == "parquet":
        rows = pq.read_table(output).to_pylist()
        expected = {"amount": 25}
    else:
        data = output.read_bytes()
        if format_name == "json-gzip":
            data = gzip.decompress(data)
        rows = [json.loads(line) for line in data.splitlines()]
        expected = {"_value": value}
    expected.update(
        _key=expected_key,
        _timestamp=1700000000000,
    )
    assert rows == [expected]


@pytest.mark.parametrize("first_compressed", [False, True])
@pytest.mark.parametrize("change_compression", [False, True])
def test_local_file_sink_appends_only_to_matching_formats(
    tmp_path, monkeypatch, first_compressed, change_compression
):
    monkeypatch.chdir(tmp_path)
    output_directory = tmp_path / "data" / "orders" / "0"
    expected_ids = {}

    for offset, compressed in enumerate(
        [first_compressed, first_compressed != change_compression]
    ):
        format = JSONFormat(compress=compressed)
        sink = LocalFileSink(append=True, directory="data", format=format)
        order_id = f"{offset:05d}"
        sink.add(
            value={"order_id": order_id},
            key=order_id,
            timestamp=1700000000000,
            headers=[],
            topic="orders",
            partition=0,
            offset=offset,
        )
        sink.flush()

        file_offset = offset if change_compression else 0
        expected_ids.setdefault(
            f"{file_offset:019d}{format.file_extension}", []
        ).append(order_id)

    files = sorted(output_directory.iterdir())
    assert {file.name for file in files} == expected_ids.keys()
    for file in files:
        data = file.read_bytes()
        if file.suffix == ".gz":
            data = gzip.decompress(data)
        records = [json.loads(line)["_value"]["order_id"] for line in data.splitlines()]
        assert records == expected_ids[file.name]
