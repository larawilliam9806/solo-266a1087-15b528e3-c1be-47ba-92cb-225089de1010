from __future__ import annotations

import gzip
import threading
from pathlib import Path

import pytest

from log_rotation import (
    COMPRESS_TMP_MARKER,
    ConflictError,
    LogRotationService,
    NotFoundError,
    encode_cursor,
    stream_gzip_file,
)


def make_previous(service: LogRotationService, name: str = "app.log", lines: int = 50):
    """Rotate once and close the old write end so a compressible previous exists."""
    manager = service.manager(name)
    for index in range(lines):
        manager.append_line(line=f"old-line-{index + 1:03d} " + "x" * 40)
    manager.rotate()
    manager.append_line(line="new-current-line")
    manager.close_old_writer()
    return manager


def test_stream_compression_replaces_plain_file_and_reads_stay_identical(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = make_previous(service)

    snapshot = manager.snapshot()
    assert snapshot["can_compress_previous"] is True
    previous_gen = next(g for g in snapshot["generations"] if g["role"] == "previous")
    assert previous_gen["compressed"] is False

    # A cursor issued before compression must keep working afterwards.
    before = manager.read(limit=10)
    assert before["generation_id"] == "g1"
    old_cursor = before["next_cursor"]
    expected_lines = [f"old-line-{i + 1:03d} " + "x" * 40 for i in range(50)]

    job = manager.compress_previous(sync=True)
    assert job["status"] == "completed"
    assert job["reason"] is None
    assert job["compressed_size"] < job["original_size"]

    plain = tmp_path / "app.log.1"
    gz_file = tmp_path / "app.log.1.gz"
    assert not plain.exists()
    assert gz_file.exists()

    state = manager.snapshot()
    previous_gen = next(g for g in state["generations"] if g["role"] == "previous")
    assert previous_gen["compressed"] is True
    assert previous_gen["file"] == "app.log.1.gz"
    assert state["last_compression"]["status"] == "completed"

    # Content, line numbers and gzip framing are valid.
    with gzip.open(gz_file, "rt", encoding="utf-8") as handle:
        decoded = [line.rstrip("\n") for line in handle]
    assert decoded == expected_lines

    # The pre-compression cursor continues with the same line numbers and rules.
    continued = manager.read(cursor=old_cursor, limit=100)
    assert continued["generation_id"] == "g1"
    assert continued["file"] == "app.log.1.gz"
    assert continued["lines"] == expected_lines[10:]
    assert [item["number"] for item in continued["items"]] == list(range(11, 51))

    # Reaching EOF of the closed compressed previous still crosses to current.
    crossed = manager.read(cursor=continued["next_cursor"], limit=100)
    assert crossed["crossed"] is True
    assert crossed["generation_id"] == "g2"
    assert crossed["lines"] == ["new-current-line"]


def test_artifact_not_smaller_keeps_plain_file(tmp_path: Path):
    service = LogRotationService(tmp_path)
    make_previous(service, lines=1)
    manager = service.manager("app.log")
    # Repetitive content would gzip smaller; the padding below is what makes
    # this particular artifact fail the size check.
    previous_path = tmp_path / "app.log.1"
    previous_path.write_bytes(b"repeatable content " * 20 + b"\n")
    original_bytes = previous_path.read_bytes()

    def bloated_compressor(source: Path, target: Path) -> int:
        # Stream through the real gzip path, then pad the artifact so it cannot
        # possibly be smaller than the source.
        size = stream_gzip_file(source, target)
        with open(target, "ab") as handle:
            handle.write(b"padding" * (len(original_bytes) + 1))
        return target.stat().st_size

    job = manager.compress_previous(sync=True, compressor=bloated_compressor)
    assert job["status"] == "skipped"
    assert job["reason"] == "NOT_SMALLER"
    assert previous_path.exists()
    assert previous_path.read_bytes() == original_bytes
    assert not (tmp_path / "app.log.1.gz").exists()
    assert list(tmp_path.glob(f"*{COMPRESS_TMP_MARKER}*")) == []

    state = manager.snapshot()
    previous_gen = next(g for g in state["generations"] if g["role"] == "previous")
    assert previous_gen["compressed"] is False
    # Retained plain log remains fully readable.
    read = manager.read(limit=100)
    assert read["lines"] and read["generation_id"] == "g1"


def test_compression_failure_cleans_temp_and_keeps_plain_log(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = make_previous(service)
    previous_path = tmp_path / "app.log.1"
    original_bytes = previous_path.read_bytes()

    def failing_compressor(source: Path, target: Path) -> int:
        with open(target, "wb") as handle:
            handle.write(b"partial gzip bytes")
        raise OSError("disk on fire")

    job = manager.compress_previous(sync=True, compressor=failing_compressor)
    assert job["status"] == "failed"
    assert job["reason"] == "COMPRESS_FAILED"
    assert previous_path.exists()
    assert previous_path.read_bytes() == original_bytes
    assert not (tmp_path / "app.log.1.gz").exists()
    assert list(tmp_path.glob(f"*{COMPRESS_TMP_MARKER}*")) == []

    # A failed run must not block a later retry, which then succeeds.
    retry = manager.compress_previous(sync=True)
    assert retry["status"] == "completed"
    assert (tmp_path / "app.log.1.gz").exists()


def test_target_reclaimed_during_compression_does_not_resurrect_it(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = make_previous(service)
    release = threading.Event()

    # The worker calls on_start before taking the service lock and blocks here,
    # so once the call returns the job is guaranteed to be mid-flight.
    def gate() -> None:
        release.wait(timeout=10)

    def slow_compressor(source: Path, target: Path) -> int:
        return stream_gzip_file(source, target)

    job_view = manager.compress_previous(compressor=slow_compressor, on_start=gate)
    assert job_view["status"] == "running"
    assert manager.snapshot()["compression_running"] is True

    # Another compression request while one is running is rejected.
    with pytest.raises(ConflictError) as exc_info:
        manager.compress_previous()
    assert exc_info.value.code == "COMPRESS_IN_PROGRESS"

    # Rotation reclaims g1 (the compression target); the current generation and
    # its appends keep working while compression is still in flight.
    manager.append_line(line="meanwhile-current-still-writable")
    manager.rotate()
    retained = sorted(p.name for p in tmp_path.glob("app.log*"))
    assert "app.log.1.gz" not in retained
    release.set()

    finished = manager.wait_for_compression(timeout=5)
    assert finished["status"] == "failed"
    assert finished["reason"] == "TARGET_RECLAIMED"
    # No artifact for the reclaimed generation is left behind.
    assert not (tmp_path / "app.log.1.gz").exists()
    assert list(tmp_path.glob(f"*{COMPRESS_TMP_MARKER}*")) == []
    # Reads still follow the normal rules on the two retained generations.
    read = manager.read(limit=100)
    assert read["generation_id"] == "g2"
    assert read["lines"] == ["new-current-line", "meanwhile-current-still-writable"]

    # A cursor that still points at the reclaimed g1 reports the gap as before.
    reclaimed_id = service.state["logs"]["app.log"]["reclaimed"][-1]["id"]
    gap_read = manager.read(
        cursor=encode_cursor("app.log", reclaimed_id, 0), limit=100
    )
    assert gap_read["gap"] is True
    assert "回收" in (gap_read["warning"] or "")


def test_compression_never_blocks_append_or_read(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = make_previous(service)
    release = threading.Event()

    def gate() -> None:
        release.wait(timeout=10)

    manager.compress_previous(compressor=stream_gzip_file, on_start=gate)
    assert manager.snapshot()["compression_running"] is True

    # While gzip is streaming, current-generation appends and reads work.
    append = manager.append_line(line="during-compression-append")
    assert append["generation_id"] == "g2"
    read = manager.read(limit=5)
    assert read["generation_id"] == "g1"
    assert len(read["lines"]) == 5

    release.set()
    job = manager.wait_for_compression(timeout=5)
    assert job["status"] == "completed"


def test_restart_reopens_compressed_generation_for_cursor_reads(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = make_previous(service)
    first = manager.read(limit=20)
    cursor = first["next_cursor"]
    manager.compress_previous(sync=True)
    assert (tmp_path / "app.log.1.gz").exists()

    # Simulate a full process restart: new service over the same LOG_DIR.
    restarted_service = LogRotationService(tmp_path)
    restarted = restarted_service.manager("app.log")
    state = restarted.snapshot()
    previous_gen = next(g for g in state["generations"] if g["role"] == "previous")
    assert previous_gen["compressed"] is True
    assert previous_gen["file"] == "app.log.1.gz"

    continued = restarted.read(cursor=cursor, limit=100)
    expected = [f"old-line-{i + 1:03d} " + "x" * 40 for i in range(20, 50)]
    assert continued["lines"] == expected
    assert [item["number"] for item in continued["items"]] == list(range(21, 51))

    crossed = restarted.read(cursor=continued["next_cursor"])
    assert crossed["crossed"] is True
    assert crossed["generation_id"] == "g2"


def test_restart_cleans_stale_temp_artifacts_and_repairs_interrupted_commit(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = make_previous(service)
    manager.compress_previous(sync=True)

    # Simulate a crash after .gz commit but before plain removal.
    plain = tmp_path / "app.log.1"
    plain.write_bytes(b"stale plain copy\n")
    # A leftover temp artifact from another crashed job.
    stale = tmp_path / f"app.log.1{COMPRESS_TMP_MARKER}999-1.gz"
    stale.write_bytes(b"partial")

    restarted_service = LogRotationService(tmp_path)
    assert not stale.exists()
    restarted = restarted_service.manager("app.log")
    assert not plain.exists()
    state = restarted.snapshot()
    previous_gen = next(g for g in state["generations"] if g["role"] == "previous")
    assert previous_gen["compressed"] is True
    read = restarted.read(limit=100)
    assert read["lines"][0].startswith("old-line-001")


def test_restart_with_missing_gz_falls_back_to_plain(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = make_previous(service)
    manager.compress_previous(sync=True)
    (tmp_path / "app.log.1.gz").unlink()
    # State still claims gzip, but a plain copy is recoverable.
    plain = tmp_path / "app.log.1"
    plain.write_bytes(b"recovered plain line\n")

    restarted = LogRotationService(tmp_path).manager("app.log")
    state = restarted.snapshot()
    previous_gen = next(g for g in state["generations"] if g["role"] == "previous")
    assert previous_gen["compressed"] is False
    read = restarted.read(limit=10)
    assert read["lines"] == ["recovered plain line"]


def test_compression_requires_closed_previous_writer(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = service.manager("app.log")
    for index in range(30):
        manager.append_line(line=f"g1 repeatable line {index} " + "z" * 60)
    manager.rotate()  # g1 stays writer_open
    manager.append_line(line="g2 line")

    with pytest.raises(ConflictError) as exc_info:
        manager.compress_previous(sync=True)
    assert exc_info.value.code == "OLD_WRITER_OPEN"
    assert not (tmp_path / "app.log.1.gz").exists()

    manager.close_old_writer()
    job = manager.compress_previous(sync=True)
    assert job["status"] == "completed"

    # Compressing twice is rejected.
    with pytest.raises(ConflictError) as again:
        manager.compress_previous(sync=True)
    assert again.value.code == "ALREADY_COMPRESSED"


def test_missing_source_is_reported(tmp_path: Path):
    service = LogRotationService(tmp_path)
    manager = make_previous(service)
    (tmp_path / "app.log.1").unlink()
    with pytest.raises(NotFoundError) as exc_info:
        manager.compress_previous(sync=True)
    assert exc_info.value.code == "SOURCE_MISSING"


def test_streaming_compressor_does_not_load_whole_file(tmp_path: Path):
    source = tmp_path / "big.log"
    target = tmp_path / "big.log.gz"
    # Larger than the chunk size to prove multi-chunk streaming works.
    with open(source, "wb") as handle:
        for index in range(5000):
            handle.write((f"line-{index:05d} " + "y" * 500 + "\n").encode("utf-8"))
    source_size = source.stat().st_size
    assert source_size > 2 * 1024 * 1024

    max_chunk = 0
    real_read = type(source).open

    class TrackingFile:
        def __init__(self, raw):
            self.raw = raw

        def read(self, size=-1):
            nonlocal max_chunk
            if size and size > 0:
                max_chunk = max(max_chunk, size)
            return self.raw.read(size)

        def __getattr__(self, name):
            return getattr(self.raw, name)

        def __enter__(self):
            self.raw.__enter__()
            return self

        def __exit__(self, *args):
            return self.raw.__exit__(*args)

    import builtins

    real_open = builtins.open

    def tracking_open(file, mode="r", *args, **kwargs):
        raw = real_open(file, mode, *args, **kwargs)
        if Path(file) == source and "b" in mode:
            return TrackingFile(raw)
        return raw

    builtins.open = tracking_open
    try:
        size = stream_gzip_file(source, target)
    finally:
        builtins.open = real_open

    assert max_chunk <= 1024 * 1024
    assert size < source_size
    with gzip.open(target, "rt", encoding="utf-8") as handle:
        assert sum(1 for _ in handle) == 5000
