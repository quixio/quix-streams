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


@pytest.mark.parametrize("initial_compress", [False, True])
def test_local_file_sink_append_separates_compressed_and_plain_files(
    tmp_path, monkeypatch, initial_compress
):
    monkeypatch.chdir(tmp_path)

    for offset, compress in (
        (42, initial_compress),
        (43, not initial_compress),
        (44, initial_compress),
        (45, not initial_compress),
    ):
        record_id = f"{offset:05d}"
        sink = LocalFileSink(
            append=True,
            directory="data",
            format=JSONFormat(compress=compress),
        )
        sink.add(
            value={"invoice_id": record_id, "customer": "فاتورة ACME"},
            key=record_id,
            timestamp=1735689600000,
            headers=[],
            topic="invoices",
            partition=0,
            offset=offset,
        )
        sink.flush()

    output_dir = tmp_path / "data" / "invoices" / "0"
    (output_dir / "0000000000000000999.jsonl").mkdir()
    plain_files = sorted(p for p in output_dir.glob("*.jsonl") if p.is_file())
    gzip_files = sorted(p for p in output_dir.glob("*.jsonl.gz") if p.is_file())
    assert len(plain_files) == 1
    assert len(gzip_files) == 1

    plain_rows = [
        json.loads(line)
        for line in plain_files[0].read_text(encoding="utf-8").splitlines()
    ]
    with gzip.open(gzip_files[0], "rt", encoding="utf-8") as fp:
        gzip_rows = [json.loads(line) for line in fp.read().splitlines()]

    expected_initial = ["00042", "00044"]
    expected_toggled = ["00043", "00045"]
    if initial_compress:
        assert [r["_value"]["invoice_id"] for r in gzip_rows] == expected_initial
        assert [r["_value"]["invoice_id"] for r in plain_rows] == expected_toggled
    else:
        assert [r["_value"]["invoice_id"] for r in plain_rows] == expected_initial
        assert [r["_value"]["invoice_id"] for r in gzip_rows] == expected_toggled

    # A subsequent append ignores non-matching files/directories in the same partition dir.
    sink = LocalFileSink(
        append=True,
        directory="data",
        format=JSONFormat(compress=False),
    )
    sink.add(
        value={"invoice_id": "00046"},
        key="00046",
        timestamp=1735689600000,
        headers=[],
        topic="invoices",
        partition=0,
        offset=46,
    )
    sink.flush()
    final_plain = [
        json.loads(line)
        for line in plain_files[0].read_text(encoding="utf-8").splitlines()
    ]
    assert final_plain[-1]["_value"]["invoice_id"] == "00046"
