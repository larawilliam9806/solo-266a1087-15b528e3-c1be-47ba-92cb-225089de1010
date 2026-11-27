"""Generation-aware local log rotation core.

This module is intentionally independent of Flask so the rotation and cursor
rules can be tested directly.  A generation is one retained log file.  At most
two generations exist for one logical log:

* ``current``  - the active/new-process file and write end;
* ``previous`` - the old-process file, whose write end may still be open.

The previous generation is deleted immediately before it is replaced by the
next rotation.  Readers never block rotation; they only avoid crossing into the
new generation until the previous write end is closed and their cursor has
reached the end of the previous file.
"""

from __future__ import annotations

import base64
import binascii
import gzip
import json
import os
import re
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO, Callable

MAX_READ_LINES = 100
DEFAULT_LOG_NAME = "app.log"
CURSOR_PREFIX = "c1_"
GZIP_SUFFIX = ".gz"
# Compression is streamed in fixed-size chunks so even a multi-gigabyte
# generation never has to be loaded into memory.
COMPRESS_CHUNK_SIZE = 1024 * 1024
# Temporary artifacts use this marker so a crashed run can be cleaned up on
# the next service start.
COMPRESS_TMP_MARKER = ".compress-tmp-"


class LogRotationError(Exception):
    """Base class for expected request/state errors."""

    status_code = 400
    code = "LOG_ROTATION_ERROR"

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status_code: int | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if code:
            self.code = code
        if status_code is not None:
            self.status_code = status_code
        self.extra = extra or {}


class ValidationError(LogRotationError):
    status_code = 400
    code = "VALIDATION_ERROR"


class CursorError(LogRotationError):
    status_code = 400
    code = "INVALID_CURSOR"


class ConflictError(LogRotationError):
    status_code = 409
    code = "STATE_CONFLICT"


class NotFoundError(LogRotationError):
    status_code = 404
    code = "NOT_FOUND"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def generation_label(generation_id: int) -> str:
    return f"g{generation_id}"


def count_file_lines(path: Path) -> int:
    """Count newline-terminated lines without loading the file into memory.

    Both plain and gzip-compressed generations are supported; readers rely on
    line numbers rather than byte offsets, so the cursor rules stay identical.
    """
    opener = gzip.open if str(path).endswith(GZIP_SUFFIX) else open
    try:
        with opener(path, "rb") as handle:
            return sum(chunk.count(b"\n") for chunk in iter(lambda: handle.read(1024 * 1024), b""))
    except FileNotFoundError:
        return 0
    except (OSError, EOFError, gzip.BadGzipFile):
        return 0


def gzip_target_path(path: Path) -> Path:
    """Path of the gzip artifact for a retained generation file."""
    if str(path).endswith(GZIP_SUFFIX):
        return path
    return path.with_name(path.name + GZIP_SUFFIX)


def open_log_text(path: Path):
    """Open a retained generation as text whether it is plain or gzipped."""
    if str(path).endswith(GZIP_SUFFIX):
        return gzip.open(path, "rt", encoding="utf-8", errors="replace", newline=None)
    return path.open("r", encoding="utf-8", errors="replace", newline=None)


def stream_gzip_file(source: Path, target: Path, *, chunk_size: int = COMPRESS_CHUNK_SIZE) -> int:
    """Compress ``source`` into ``target`` one chunk at a time.

    The whole generation is never held in memory.  ``mtime=0`` keeps the output
    deterministic and avoids leaking the host clock into artifacts.
    """
    with (
        open(source, "rb") as src,
        open(target, "wb") as raw,
        gzip.GzipFile(filename="", mode="wb", compresslevel=6, mtime=0, fileobj=raw) as dst,
    ):
        while True:
            chunk = src.read(chunk_size)
            if not chunk:
                break
            dst.write(chunk)
    return target.stat().st_size


def encode_cursor(log_rel: str, generation_id: int, offset: int) -> str:
    payload = json.dumps(
        {"k": log_rel, "g": int(generation_id), "o": max(0, int(offset))},
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    token = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    return CURSOR_PREFIX + token


def decode_cursor(cursor: str | None) -> dict[str, Any] | None:
    if cursor is None:
        return None
    text = str(cursor).strip()
    if not text or text.lower() in {"start", "begin", "beginning", "head"}:
        return None

    if text.startswith(CURSOR_PREFIX):
        packed = text[len(CURSOR_PREFIX) :]
        packed += "=" * (-len(packed) % 4)
        try:
            raw = base64.urlsafe_b64decode(packed.encode("ascii"))
            data = json.loads(raw.decode("utf-8"))
            generation = data.get("g")
            offset = data.get("o", 0)
            return {
                "k": data.get("k"),
                "g": int(generation) if generation is not None else None,
                "o": max(0, int(offset)),
            }
        except (binascii.Error, ValueError, TypeError, json.JSONDecodeError) as exc:
            raise CursorError("游标无法解析；请使用接口返回的 next_cursor。") from exc

    # Also accept transparent forms such as "g2:15", "2:15", and a bare offset.
    match = re.fullmatch(r"(?:g)?(\d+):(\d+)", text)
    if match:
        return {"k": None, "g": int(match.group(1)), "o": int(match.group(2))}
    if re.fullmatch(r"\d+", text):
        return {"k": None, "g": None, "o": int(text)}

    raise CursorError("游标格式不受支持；请使用接口返回的 next_cursor。")


def normalize_limit(value: Any, default: int = MAX_READ_LINES) -> tuple[int, bool]:
    if value is None or value == "":
        return default, False
    try:
        limit = int(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError("limit 必须是 1 到 100 之间的整数。") from exc
    if limit < 1:
        limit = 1
    if limit > MAX_READ_LINES:
        return MAX_READ_LINES, True
    return limit, False


class LogManager:
    """State and open write ends for one logical local log file."""

    def __init__(
        self,
        rel_path: str,
        abs_path: Path,
        state: dict[str, Any],
        service: "LogRotationService",
    ) -> None:
        self.rel_path = rel_path
        self.abs_path = abs_path
        self.state = state
        self.service = service
        self._handles: dict[int, BinaryIO] = {}
        self._codename_generation: dict[str, int] = {}
        # Background compression bookkeeping.  Only one compression job may run
        # per logical log; appends, reads and rotation never wait for it.
        self._compress_job: dict[str, Any] | None = None
        self._compress_thread: threading.Thread | None = None
        self._compress_seq = 0
        self.reconcile()

    # ---------- basic state helpers ----------

    @property
    def lock(self) -> threading.RLock:
        return self.service.lock

    def _generations(self) -> list[dict[str, Any]]:
        return self.state.setdefault("generations", [])

    def _current(self) -> dict[str, Any]:
        generations = self._generations()
        if not generations:
            self.reconcile()
            generations = self._generations()
        return generations[-1]

    def _previous(self) -> dict[str, Any] | None:
        generations = self._generations()
        return generations[-2] if len(generations) >= 2 else None

    def _earliest(self) -> dict[str, Any]:
        return self._generations()[0]

    def _find_generation(self, reference: Any) -> dict[str, Any] | None:
        if reference is None:
            return None
        if isinstance(reference, int):
            generation_id = reference
        else:
            text = str(reference).strip().lower()
            if text in {"current", "new", "active", "latest", "new-writer", "current-writer"}:
                return self._current()
            if text in {"old", "previous", "prev", "old-writer", "previous-writer"}:
                return self._previous()
            match = re.fullmatch(r"(?:writer[-_:])?g?(\d+)", text)
            if not match:
                return None
            generation_id = int(match.group(1))
        for generation in self._generations():
            if int(generation["id"]) == generation_id:
                return generation
        return None

    def reconcile(self) -> None:
        """Create initial state and reopen current write end after restart."""
        with self.lock:
            self.abs_path.parent.mkdir(parents=True, exist_ok=True)
            generations = self._generations()
            generations.sort(key=lambda item: int(item["id"]))

            if not generations:
                self.abs_path.touch(exist_ok=True)
                generation_id = self._next_id_locked()
                generation = {
                    "id": generation_id,
                    "label": generation_label(generation_id),
                    "file": self.rel_path,
                    "role": "current",
                    "writer_open": True,
                    "line_count": count_file_lines(self.abs_path),
                    "created_at": now_iso(),
                    "closed_at": None,
                    "rotated_at": None,
                    "last_codename": None,
                    "codenames": [],
                }
                generations.append(generation)
                handle = self.abs_path.open("ab")
                self._handles[generation_id] = handle
                return

            # The process cannot retain old OS file descriptors across restart.
            for index, generation in enumerate(generations):
                generation_id = int(generation["id"])
                generation["label"] = generation_label(generation_id)
                relative_file = generation.get("file") or self.rel_path
                path = self.service.root / relative_file
                gz_path = gzip_target_path(path)
                path.parent.mkdir(parents=True, exist_ok=True)

                is_current = index == len(generations) - 1
                generation["role"] = "current" if is_current else "previous"

                stored_is_gz = bool(generation.get("compressed"))
                # Restart recovery: an in-memory compression job cannot survive
                # the process, so any "running" marker is stale.  Re-derive the
                # storage state from the files actually on disk.
                stored_is_gz, relative_file = self._recover_storage_locked(
                    generation,
                    stored_is_gz,
                    relative_file,
                    path,
                    gz_path,
                    is_current,
                    self.service.root,
                )
                path = self.service.root / relative_file
                generation["line_count"] = count_file_lines(path)
                generation["storage"] = "gzip" if stored_is_gz else "plain"

                if is_current:
                    path.touch(exist_ok=True)
                    generation["writer_open"] = True
                    self._handles[generation_id] = path.open("ab")
                else:
                    if generation.get("writer_open"):
                        generation["writer_open"] = False
                        generation["closed_at"] = generation.get("closed_at") or now_iso()
                        generation["closed_by_reconcile"] = True
                    handle = self._handles.pop(generation_id, None)
                    if handle is not None and not handle.closed:
                        handle.close()

    def _recover_storage_locked(
        self,
        generation: dict[str, Any],
        stored_is_gz: bool,
        relative_file: str,
        path: Path,
        gz_path: Path,
        is_current: bool,
        root: Path,
    ) -> tuple[bool, str]:
        """Reconcile plain/gzip storage on disk with persisted state.

        A compression job is committed by renaming the plain file onto the
        ``.gz`` artifact, so at most one of the two should exist.  Both cases
        that indicate a crashed/partial run are repaired conservatively in
        favour of keeping every retained log readable.
        """
        plain_path = gz_path.with_name(gz_path.name[: -len(GZIP_SUFFIX)])
        plain_exists = plain_path.exists()
        gz_exists = gz_path.exists() and gz_path.stat().st_size > 0
        gz_rel = gz_path.relative_to(root).as_posix()
        plain_rel = plain_path.relative_to(root).as_posix()

        if stored_is_gz:
            if gz_exists:
                if plain_exists and not is_current:
                    # The replacement was interrupted before the plain file
                    # was removed; the committed .gz wins.
                    try:
                        plain_path.unlink()
                    except OSError:
                        pass
                if relative_file != gz_rel:
                    relative_file = gz_rel
                    generation["file"] = relative_file
                generation["compressed"] = True
                return True, relative_file
            if plain_exists:
                # The .gz artifact is gone (reclaimed externally or the job
                # crashed before commit): fall back to the plain file instead
                # of losing the retained generation.
                generation["compressed"] = False
                generation["file"] = plain_rel
                generation["compression_status"] = "failed"
                generation["compression_reason"] = "RESTART_ARTIFACT_MISSING"
                return False, plain_rel
            # Neither copy survived; leave the record pointing at the .gz so
            # reads report a missing retained file instead of a wrong path.
            generation["compression_status"] = "failed"
            generation["compression_reason"] = "RESTART_FILE_MISSING"
            return True, relative_file

        if gz_exists and not plain_exists:
            # A plain generation whose artifact was committed but whose state
            # update was lost: adopt the .gz transparently.
            relative_file = gz_rel
            generation["file"] = relative_file
            generation["compressed"] = True
            return True, relative_file
        if gz_exists and plain_exists:
            # Uncommitted artifact left behind by a crashed run; keep plain.
            try:
                gz_path.unlink()
            except OSError:
                pass
        generation["compressed"] = False
        return False, relative_file

    def _next_id_locked(self) -> int:
        next_id = int(self.state.get("next_id", 1))
        self.state["next_id"] = next_id + 1
        return next_id

    def save(self) -> None:
        self.service.save_state()

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            generations = []
            for generation in self._generations():
                item = dict(generation)
                item["generation"] = generation["id"]
                item["generation_id"] = generation["label"]
                item["path"] = str(self.service.root / generation["file"])
                item["writable"] = bool(generation.get("writer_open"))
                item["compressed"] = bool(generation.get("compressed"))
                item["storage"] = "gzip" if generation.get("compressed") else "plain"
                item["can_compress"] = self._can_compress_generation_locked(generation)
                generations.append(item)

            previous = self._previous()
            current = self._current()
            earliest = self._earliest()
            old_writer_open = bool(previous and previous.get("writer_open"))
            job = self._job_view_locked()
            return {
                "ok": True,
                "name": self.rel_path,
                "file": self.rel_path,
                "path": str(self.abs_path),
                "current_generation": current["label"],
                "current_generation_id": current["label"],
                "current_generation_number": current["id"],
                "previous_generation": previous["label"] if previous else None,
                "previous_generation_id": previous["label"] if previous else None,
                "previous_generation_number": previous["id"] if previous else None,
                "old_writer_open": old_writer_open,
                "can_rotate": not old_writer_open,
                "rotation_blocked": old_writer_open,
                "can_compress_previous": self._can_compress_previous_locked(),
                "compression_running": bool(job and job.get("status") == "running"),
                "compression_job": job,
                "last_compression": self._last_compression_locked(),
                "retained_files": [item["file"] for item in self._generations()],
                "generations": generations,
                "reclaimed": list(self.state.get("reclaimed", [])),
                "start_cursor": encode_cursor(self.rel_path, earliest["id"], 0),
            }

    def _can_compress_generation_locked(self, generation: dict[str, Any]) -> bool:
        if generation.get("role") != "previous":
            return False
        if generation.get("writer_open", False):
            return False
        if generation.get("compressed"):
            return False
        return True

    def _can_compress_previous_locked(self) -> bool:
        previous = self._previous()
        if previous is None or self._compress_job is not None:
            return False
        return self._can_compress_generation_locked(previous)

    def _last_compression_locked(self) -> dict[str, Any] | None:
        for generation in reversed(self._generations()):
            status = generation.get("compression_status")
            if status in {"completed", "failed", "skipped"}:
                return {
                    "generation": generation["id"],
                    "generation_id": generation["label"],
                    "status": status,
                    "reason": generation.get("compression_reason"),
                    "message": generation.get("compression_message"),
                    "original_size": generation.get("original_size"),
                    "compressed_size": generation.get("compressed_size"),
                    "finished_at": generation.get("compressed_at")
                    or generation.get("compression_finished_at"),
                    "file": generation.get("file"),
                }
        return None

    def _job_view_locked(self) -> dict[str, Any] | None:
        job = self._compress_job
        if job is None:
            return None
        return {
            key: job.get(key)
            for key in (
                "job_id",
                "generation",
                "generation_id",
                "status",
                "source_file",
                "target_file",
                "original_size",
                "compressed_size",
                "started_at",
                "finished_at",
                "reason",
                "message",
            )
        }

    # ---------- writes ----------

    def _resolve_write_generation(
        self,
        target: Any = None,
        writer_id: Any = None,
        codename: str | None = None,
    ) -> dict[str, Any]:
        reference = writer_id if writer_id not in (None, "") else target
        reference_text = "" if reference is None else str(reference).strip()

        if not reference_text or reference_text.lower() == "auto":
            if codename and codename in self._codename_generation:
                generation_id = self._codename_generation[codename]
                generation = self._find_generation(generation_id)
                if generation is not None:
                    return generation
            return self._current()

        generation = self._find_generation(reference_text)
        if generation is not None:
            return generation

        if codename and reference_text == codename and codename in self._codename_generation:
            generation = self._find_generation(self._codename_generation[codename])
            if generation is not None:
                return generation

        if reference_text in {"old", "previous", "prev", "old-writer"}:
            raise ConflictError(
                "当前还没有上一代旧文件或旧写端。",
                code="NO_OLD_GENERATION",
            )
        raise ValidationError(
            f"找不到写入目标 {reference_text!r}；可用 auto、current、old 或 g<代号>。",
            code="UNKNOWN_WRITE_TARGET",
        )

    def append_line(
        self,
        *,
        codename: str | None = None,
        message: str | None = None,
        line: str | None = None,
        target: Any = None,
        writer_id: Any = None,
    ) -> dict[str, Any]:
        codename_text = str(codename).strip() if codename is not None else ""
        codename_value = codename_text or None
        message_value = None if message is None else str(message)

        if line is not None:
            text = str(line)
        elif message_value is not None and message_value != "":
            text = f"[{codename_value}] {message_value}" if codename_value else message_value
        elif codename_value:
            text = codename_value
        else:
            raise ValidationError(
                "请提供代号 codename，或直接提供 line/message 内容。",
                code="MISSING_LINE",
            )

        # Exactly one log line per request.  Accept one trailing newline from
        # curl/JSON users, but reject embedded line breaks.
        text = text.rstrip("\r\n")
        if "\n" in text or "\r" in text:
            raise ValidationError("一次只能追加一行，不能包含换行符。", code="MULTIPLE_LINES")
        if not text:
            raise ValidationError("不能追加空行。", code="EMPTY_LINE")

        payload = text + "\n"

        with self.lock:
            generation = self._resolve_write_generation(target, writer_id, codename_value)
            generation_label_text = generation["label"]
            if not generation.get("writer_open", False):
                raise ConflictError(
                    f"{generation_label_text} 代（{generation['file']}）的写端已关闭；"
                    "关闭后不能再向该代追加。请写入当前代。",
                    code="GENERATION_WRITER_CLOSED",
                    extra={
                        "generation": generation["id"],
                        "generation_id": generation["label"],
                        "file": generation["file"],
                    },
                )

            path = self.service.root / generation["file"]
            path.parent.mkdir(parents=True, exist_ok=True)
            handle = self._handles.get(int(generation["id"]))
            if handle is None or handle.closed:
                handle = path.open("ab")
                self._handles[int(generation["id"])] = handle

            handle.write(payload.encode("utf-8"))
            handle.flush()

            generation["line_count"] = int(generation.get("line_count", 0)) + 1
            generation["last_codename"] = codename_value
            if codename_value:
                codenames = generation.setdefault("codenames", [])
                if codename_value not in codenames:
                    codenames.append(codename_value)
                self._codename_generation[codename_value] = int(generation["id"])

            self.save()
            return {
                "ok": True,
                "appended": True,
                "line": text,
                "line_number": generation["line_count"],
                "codename": codename_value,
                "target": generation.get("role"),
                "generation": generation["id"],
                "generation_id": generation["label"],
                "generation_label": generation["label"],
                "file": generation["file"],
                "path": str(path),
                "writer_open": generation["writer_open"],
                "cursor_after_write": encode_cursor(
                    self.rel_path,
                    generation["id"],
                    int(generation["line_count"]),
                ),
                "state": self.snapshot(),
            }

    # ---------- rotation / close ----------

    def rotate(self) -> dict[str, Any]:
        with self.lock:
            previous = self._previous()
            if previous is not None and previous.get("writer_open", False):
                raise ConflictError(
                    f"上一代 {previous['label']} 的旧写端尚未关闭。"
                    "请先调用“关闭旧写端”；本次轮转已拒绝，现有文件保持原状。",
                    code="OLD_WRITER_OPEN",
                    extra={
                        "previous_generation": previous["id"],
                        "previous_generation_id": previous["label"],
                        "file": previous["file"],
                    },
                )

            reclaimed_info: dict[str, Any] | None = None

            # Retention policy: before adding another previous generation,
            # reclaim the closed generation that is about to become two back.
            if previous is not None:
                old_path = self.service.root / previous["file"]
                handle = self._handles.pop(int(previous["id"]), None)
                if handle is not None and not handle.closed:
                    try:
                        handle.flush()
                        handle.close()
                    except OSError:
                        pass
                # Remove whichever copy backs the retained generation (plain
                # or gzip); a sibling artifact left behind by an interrupted
                # run is reclaimed as well.
                for candidate in {old_path, gzip_target_path(old_path)}:
                    try:
                        candidate.unlink()
                    except FileNotFoundError:
                        pass
                # A still-running compression targets this very generation;
                # its finalizer detects the reclaim through the generation's
                # changed role and refuses to resurrect the dropped file.
                reclaimed_info = {
                    "id": previous["id"],
                    "label": previous["label"],
                    "file": previous["file"],
                    "reclaimed_at": now_iso(),
                }
                reclaimed = self.state.setdefault("reclaimed", [])
                reclaimed.append(reclaimed_info)
                del reclaimed[:-100]
                self._generations().remove(previous)

            current = self._current()
            current_id = int(current["id"])
            current_handle = self._handles.get(current_id)
            current_path = self.service.root / current["file"]
            if current_handle is None or current_handle.closed:
                current_handle = current_path.open("ab")
                self._handles[current_id] = current_handle
            current_handle.flush()
            try:
                os.fsync(current_handle.fileno())
            except OSError:
                pass

            previous_rel = self.rel_path + ".1"
            previous_path = self.service.root / previous_rel
            previous_path.parent.mkdir(parents=True, exist_ok=True)
            # On POSIX an open handle keeps writing to the renamed inode, which
            # is exactly the old process / old write-end behavior.
            os.replace(current_path, previous_path)

            current["role"] = "previous"
            current["file"] = previous_rel
            current["rotated_at"] = now_iso()
            current["writer_open"] = True

            new_id = self._next_id_locked()
            new_path = self.abs_path
            new_path.parent.mkdir(parents=True, exist_ok=True)
            new_path.touch(exist_ok=True)
            new_handle = new_path.open("ab")
            self._handles[new_id] = new_handle
            new_generation = {
                "id": new_id,
                "label": generation_label(new_id),
                "file": self.rel_path,
                "role": "current",
                "writer_open": True,
                "line_count": 0,
                "created_at": now_iso(),
                "closed_at": None,
                "rotated_at": None,
                "last_codename": None,
                "codenames": [],
            }
            self._generations().append(new_generation)
            self.save()

            return {
                "ok": True,
                "rotated": True,
                "reclaimed": reclaimed_info,
                "old_generation": current_id,
                "old_generation_id": current["label"],
                "previous_generation": current["label"],
                "new_generation": new_id,
                "new_generation_id": new_generation["label"],
                "current_generation": new_generation["label"],
                "previous_file": previous_rel,
                "current_file": self.rel_path,
                "state": self.snapshot(),
            }

    def close_old_writer(
        self,
        *,
        target: Any = None,
        writer_id: Any = None,
        codename: str | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            if target not in (None, "") or writer_id not in (None, ""):
                generation = self._resolve_write_generation(target, writer_id)
            elif codename:
                generation_id = self._codename_generation.get(codename)
                generation = self._find_generation(generation_id) if generation_id else self._previous()
            else:
                generation = self._previous()

            if generation is None:
                return {
                    "ok": True,
                    "closed": False,
                    "changed": False,
                    "already_closed": False,
                    "reason": "NO_OLD_WRITER",
                    "message": "当前没有上一代旧写端需要关闭。",
                    "state": self.snapshot(),
                }

            if generation.get("role") != "previous":
                raise ValidationError(
                    f"{generation['label']} 是当前代写端；本接口只关闭旧（上一代）写端。",
                    code="NOT_OLD_WRITER",
                )

            generation_id = int(generation["id"])
            if not generation.get("writer_open", False):
                return {
                    "ok": True,
                    "closed": True,
                    "changed": False,
                    "already_closed": True,
                    "reason": "ALREADY_CLOSED",
                    "message": f"{generation['label']} 旧写端此前已经关闭。",
                    "generation": generation_id,
                    "generation_id": generation["label"],
                    "file": generation["file"],
                    "state": self.snapshot(),
                }

            handle = self._handles.pop(generation_id, None)
            if handle is not None and not handle.closed:
                handle.flush()
                handle.close()
            generation["writer_open"] = False
            generation["closed_at"] = now_iso()
            self.save()

            return {
                "ok": True,
                "closed": True,
                "changed": True,
                "already_closed": False,
                "message": f"已关闭 {generation['label']} 旧写端；该代不再接受追加。",
                "generation": generation_id,
                "generation_id": generation["label"],
                "file": generation["file"],
                "state": self.snapshot(),
            }

    # ---------- compression ----------

    def compress_previous(
        self,
        *,
        sync: bool = False,
        compressor: Callable[[Path, Path], int] | None = None,
        on_start: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        """Gzip the retained previous generation, optionally in the background.

        The default run starts a daemon thread that streams the file one chunk
        at a time.  Appends to the current generation, continued reads and
        rotation never wait for it.  ``sync=True`` runs the same pipeline in the
        calling thread and is mainly used by tests.
        """
        with self.lock:
            previous = self._previous()
            if self._compress_job is not None and self._compress_job.get("status") == "running":
                raise ConflictError(
                    "上一代日志正在压缩中；请等待本次压缩结束后再发起新的压缩。",
                    code="COMPRESS_IN_PROGRESS",
                    extra={"job": self._job_view_locked()},
                )
            if previous is None:
                raise ConflictError(
                    "当前没有保留的上一代日志可压缩；请先轮转产生上一代。",
                    code="NO_PREVIOUS_GENERATION",
                )
            if previous.get("writer_open", False):
                raise ConflictError(
                    f"上一代 {previous['label']} 的旧写端尚未关闭；"
                    "请先关闭旧写端再压缩，避免压缩期间仍有追加。",
                    code="OLD_WRITER_OPEN",
                    extra={
                        "generation": previous["id"],
                        "generation_id": previous["label"],
                        "file": previous["file"],
                    },
                )
            if previous.get("compressed"):
                raise ConflictError(
                    f"上一代 {previous['label']} 已经是 gzip 压缩件（{previous['file']}），无需重复压缩。",
                    code="ALREADY_COMPRESSED",
                    extra={
                        "generation": previous["id"],
                        "generation_id": previous["label"],
                        "file": previous["file"],
                    },
                )

            generation_id = int(previous["id"])
            rel_source = previous["file"]
            source_path = self.service.root / rel_source
            if not source_path.exists():
                raise NotFoundError(
                    f"待压缩的保留文件 {rel_source} 不存在，可能已被回收；本次未生成压缩件。",
                    code="SOURCE_MISSING",
                )

            self._compress_seq += 1
            job_id = self._compress_seq
            started = threading.Event()
            gz_rel = gzip_target_path(source_path).relative_to(self.service.root).as_posix()
            tmp_rel = (
                source_path.parent
                / f"{source_path.name}{COMPRESS_TMP_MARKER}{os.getpid()}-{job_id}.gz"
            ).relative_to(self.service.root).as_posix()
            original_size = source_path.stat().st_size
            job: dict[str, Any] = {
                "job_id": job_id,
                "generation": generation_id,
                "generation_id": previous["label"],
                "status": "running",
                "source_file": rel_source,
                "target_file": gz_rel,
                "tmp_file": tmp_rel,
                "original_size": original_size,
                "compressed_size": None,
                "started_at": now_iso(),
                "finished_at": None,
                "reason": None,
                "message": f"正在后台流式压缩上一代 {previous['label']}（{rel_source}）…",
                "compressor": compressor or stream_gzip_file,
                "on_start": lambda: (started.set(), on_start() if callable(on_start) else None),
            }
            self._compress_job = job

            previous["compression_status"] = "running"
            previous["compression_reason"] = None
            previous["compression_message"] = job["message"]
            self.save()

            if sync:
                self._run_compression_locked(job)
                return self._job_view_locked()  # type: ignore[return-value]

            thread = threading.Thread(
                target=self._compression_worker,
                args=(job_id,),
                name=f"log-compress-{self.rel_path}-g{generation_id}",
                daemon=True,
            )
            self._compress_thread = thread
            thread.start()

        # Wait outside the lock: the worker signals startup before acquiring
        # it, so this cannot deadlock and the job is guaranteed running on
        # return (appends/reads/rotation remain fully concurrent afterwards).
        started.wait(timeout=5)
        with self.lock:
            return self._job_view_locked()  # type: ignore[return-value]

    def wait_for_compression(self, timeout: float | None = None) -> dict[str, Any] | None:
        """Block until the current compression job finishes (test/helper use)."""
        thread = self._compress_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout)
        with self.lock:
            return self._job_view_locked()

    def _compression_worker(self, job_id: int) -> None:
        try:
            with self.lock:
                job = self._compress_job
                starter = job.get("on_start") if job is not None else None
            # Signal "the worker has started" before taking the lock so callers
            # can synchronize without racing the main thread.
            if callable(starter):
                starter()
            with self.lock:
                job = self._compress_job
                if job is None or int(job.get("job_id", -1)) != job_id:
                    return
                self._run_compression_locked(job)
        except Exception as exc:  # pragma: no cover - defensive guard for the thread
            with self.lock:
                if self._compress_job is not None:
                    self._compress_job["status"] = "failed"
                    self._compress_job["reason"] = "WORKER_ERROR"
                    self._compress_job["message"] = f"压缩线程异常：{exc}"
                    self._compress_job["finished_at"] = now_iso()

    def _run_compression_locked(self, job: dict[str, Any]) -> None:
        tmp_path = self.service.root / job["tmp_file"]
        try:
            tmp_path.parent.mkdir(parents=True, exist_ok=True)
            compressor = job["compressor"]
            compressed_size = compressor(
                self.service.root / job["source_file"], tmp_path
            )
            job["compressed_size"] = compressed_size
        except Exception as exc:
            self._cleanup_tmp(tmp_path)
            self._finish_job_locked(
                job,
                status="failed",
                reason="COMPRESS_FAILED",
                message=f"压缩过程失败：{exc}；已清理临时文件，原日志保持可读。",
            )
            return
        self._finalize_compression_locked(job, tmp_path)

    def _finalize_compression_locked(self, job: dict[str, Any], tmp_path: Path) -> None:
        generation = self._find_generation(int(job["generation"]))
        gz_path = self.service.root / job["target_file"]
        source_path = self.service.root / job["source_file"]

        try:
            # The generation may have been reclaimed by a rotation while the
            # worker was busy.  Never resurrect a generation that is gone.
            if generation is None or generation.get("role") != "previous":
                self._cleanup_tmp(tmp_path)
                self._finish_job_locked(
                    job,
                    status="failed",
                    reason="TARGET_RECLAIMED",
                    message="压缩完成前，目标上一代已按保留策略回收；已清理临时文件，未替换任何文件。",
                )
                return

            if not source_path.exists():
                self._cleanup_tmp(tmp_path)
                self._finish_job_locked(
                    job,
                    status="failed",
                    reason="SOURCE_MISSING",
                    message="压缩完成前，原日志文件已不存在（可能已被回收）；已清理临时文件，未替换任何文件。",
                )
                return

            if generation.get("compressed") or generation.get("file") != job["source_file"]:
                self._cleanup_tmp(tmp_path)
                self._finish_job_locked(
                    job,
                    status="failed",
                    reason="TARGET_CHANGED",
                    message="压缩期间目标代际的存储状态已变化；已清理临时文件，保留现有日志。",
                )
                return

            original_size = int(job.get("original_size") or source_path.stat().st_size)
            compressed_size = int(job.get("compressed_size") or tmp_path.stat().st_size)

            # Only a strictly smaller artifact earns the replacement.
            if compressed_size >= original_size:
                self._cleanup_tmp(tmp_path)
                self._finish_job_locked(
                    job,
                    status="skipped",
                    reason="NOT_SMALLER",
                    message=(
                        f"压缩件 {compressed_size} 字节不小于原文件 {original_size} 字节；"
                        "已清理临时文件，保留原日志不替换。"
                    ),
                    generation=generation,
                )
                return

            # Atomic-ish commit: publish the .gz first, then remove the plain
            # file.  A crash between the two is repaired on the next restart by
            # adopting the committed .gz and dropping the stale plain copy.
            os.replace(tmp_path, gz_path)
            try:
                source_path.unlink()
            except OSError as exc:
                # Roll the artifact back so the still-present plain file stays
                # the single source of truth.
                try:
                    gz_path.replace(tmp_path)
                except OSError:
                    pass
                self._cleanup_tmp(tmp_path)
                self._finish_job_locked(
                    job,
                    status="failed",
                    reason="REPLACE_FAILED",
                    message=f"替换原文件失败：{exc}；已清理临时文件，原日志保持可读。",
                    generation=generation,
                )
                return

            generation["file"] = job["target_file"]
            generation["compressed"] = True
            generation["storage"] = "gzip"
            generation["line_count"] = count_file_lines(gz_path)
            generation["compressed_at"] = now_iso()
            generation["original_size"] = original_size
            generation["compressed_size"] = compressed_size
            self._finish_job_locked(
                job,
                status="completed",
                reason=None,
                message=(
                    f"压缩完成：{job['source_file']} → {job['target_file']}，"
                    f"{original_size} 字节缩减为 {compressed_size} 字节，原文件已移除，只保留压缩件。"
                ),
                generation=generation,
            )
        except Exception as exc:
            self._cleanup_tmp(tmp_path)
            self._finish_job_locked(
                job,
                status="failed",
                reason="FINALIZE_FAILED",
                message=f"压缩收尾失败：{exc}；已清理临时文件，原日志保持可读。",
            )

    def _finish_job_locked(
        self,
        job: dict[str, Any],
        *,
        status: str,
        reason: str | None,
        message: str,
        generation: dict[str, Any] | None = None,
    ) -> None:
        job["status"] = status
        job["reason"] = reason
        job["message"] = message
        job["finished_at"] = now_iso()
        if generation is not None:
            generation["compression_status"] = status
            generation["compression_reason"] = reason
            generation["compression_message"] = message
            generation["compression_finished_at"] = job["finished_at"]
            if status == "completed":
                generation["compressed_at"] = job["finished_at"]
            elif status == "skipped":
                generation["compressed"] = False
                generation["storage"] = "plain"
        self.save()

    @staticmethod
    def _cleanup_tmp(tmp_path: Path) -> None:
        try:
            tmp_path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            pass

    # ---------- reads ----------

    def _read_file(self, generation: dict[str, Any], offset: int, limit: int) -> dict[str, Any]:
        path = self.service.root / generation["file"]
        lines: list[str] = []
        items: list[dict[str, Any]] = []
        has_more = False

        try:
            handle = open_log_text(path)
        except FileNotFoundError:
            return {
                "lines": [],
                "items": [],
                "has_more": False,
                "next_offset": offset,
                "missing": True,
            }
        except (OSError, EOFError, gzip.BadGzipFile):
            return {
                "lines": [],
                "items": [],
                "has_more": False,
                "next_offset": offset,
                "missing": True,
            }

        with handle:
            for line_number_zero_based, raw_line in enumerate(handle):
                if line_number_zero_based < offset:
                    continue
                if len(lines) >= limit:
                    has_more = True
                    break
                text = raw_line.rstrip("\r\n")
                line_number = line_number_zero_based + 1
                lines.append(text)
                items.append(
                    {
                        "number": line_number,
                        "line_number": line_number,
                        "text": text,
                        "generation": generation["id"],
                        "generation_id": generation["label"],
                        "file": generation["file"],
                    }
                )

        return {
            "lines": lines,
            "items": items,
            "has_more": has_more,
            "next_offset": offset + len(lines),
            "missing": False,
        }

    def read(self, cursor: str | None = None, limit: Any = None) -> dict[str, Any]:
        line_limit, limit_clamped = normalize_limit(limit)
        with self.lock:
            gap = False
            crossed = False
            warning: str | None = None
            decoded = decode_cursor(cursor)
            earliest = self._earliest()
            requested_generation: dict[str, Any] | None = None
            requested_generation_id: int | None = None

            if decoded is None:
                generation = earliest
                offset = 0
            else:
                expected_log = decoded.get("k")
                if expected_log and expected_log != self.rel_path:
                    raise CursorError(
                        f"游标属于 {expected_log}，不能用于当前日志 {self.rel_path}。",
                        code="CURSOR_LOG_MISMATCH",
                    )
                offset = int(decoded.get("o", 0))
                requested_generation_id = decoded.get("g")
                if requested_generation_id is None:
                    generation = earliest
                else:
                    requested_generation = self._find_generation(requested_generation_id)
                    if requested_generation is None:
                        gap = True
                        reclaimed_ids = {
                            int(item.get("id")) for item in self.state.get("reclaimed", [])
                        }
                        if requested_generation_id in reclaimed_ids:
                            reason = "RECLAIMED"
                            warning = (
                                f"游标所在的第 {generation_label(requested_generation_id)} 代文件"
                                "已按保留策略回收，可能有缺口（部分日志缺失）；"
                                f"已从最早保留文件 {earliest['file']} 的开头续读。"
                            )
                        else:
                            reason = "UNKNOWN_GENERATION"
                            warning = (
                                f"游标所在的第 {generation_label(requested_generation_id)} 代文件"
                                "不在当前保留范围内，可能已被回收，可能有缺口；"
                                f"已从最早保留文件 {earliest['file']} 的开头续读。"
                            )
                        generation = earliest
                        offset = 0
                    else:
                        generation = requested_generation

            result = self._read_file(generation, offset, line_limit)

            # If the client is already parked at EOF of a closed previous
            # generation, this next read crosses to the current generation.
            current = self._current()
            if (
                not result["lines"]
                and not result["has_more"]
                and not result.get("missing")
                and int(generation["id"]) != int(current["id"])
                and generation.get("role") == "previous"
                and not generation.get("writer_open", False)
            ):
                crossed = True
                generation = current
                offset = 0
                result = self._read_file(generation, 0, line_limit)

            at_end = not result["has_more"] and not result.get("missing", False)
            is_previous = generation.get("role") == "previous" and int(generation["id"]) != int(
                current["id"]
            )
            writer_open = bool(generation.get("writer_open", False))
            waiting_for_close = bool(is_previous and writer_open and at_end)
            can_cross = bool(is_previous and not writer_open and at_end)

            next_cursor = encode_cursor(
                self.rel_path,
                int(generation["id"]),
                int(result["next_offset"]),
            )
            response_warning = warning
            if result.get("missing"):
                gap = True
                response_warning = (
                    f"游标对应的保留文件 {generation['file']} 不存在，可能已被回收，"
                    "可能有缺口；请使用最早保留文件的新游标。"
                )

            return {
                "ok": True,
                "lines": result["lines"],
                "data": result["lines"],
                "logs": result["lines"],
                "entries": result["items"],
                "items": result["items"],
                "count": len(result["lines"]),
                "returned": len(result["lines"]),
                "limit": line_limit,
                "requested_limit": limit if limit not in (None, "") else MAX_READ_LINES,
                "limit_clamped": limit_clamped,
                "max_limit": MAX_READ_LINES,
                "cursor": next_cursor,
                "next_cursor": next_cursor,
                "requested_cursor": cursor or None,
                "offset": result["next_offset"],
                "generation": generation["id"],
                "generation_id": generation["label"],
                "generation_label": generation["label"],
                "file": generation["file"],
                "path": str(self.service.root / generation["file"]),
                "role": generation.get("role"),
                "crossed": crossed,
                "gap": gap or bool(result.get("missing")),
                "possible_gap": gap or bool(result.get("missing")),
                "warning": response_warning,
                "gap_warning": response_warning,
                "message": response_warning,
                "eof": at_end,
                "at_end": at_end,
                "has_more": bool(result["has_more"]),
                "waiting_for_close": waiting_for_close,
                "waiting_for_old_writer": waiting_for_close,
                "can_cross": can_cross,
                "old_writer_open": self._previous().get("writer_open", False)
                if self._previous()
                else False,
                "start_cursor": encode_cursor(self.rel_path, self._earliest()["id"], 0),
                "state": self.snapshot(),
            }


class LogRotationService:
    """Registry and persisted state for all logs below one root directory."""

    def __init__(self, root: str | os.PathLike[str]) -> None:
        self.root = Path(root).expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.state_path = self.root / ".rotation-state.json"
        self.lock = threading.RLock()
        self.managers: dict[str, LogManager] = {}
        self.state: dict[str, Any] = {"version": 1, "logs": {}}
        self._load_state()
        self._cleanup_stray_temp_artifacts()

    def _cleanup_stray_temp_artifacts(self) -> None:
        """Remove partial compression artifacts left by a crashed process."""
        try:
            for candidate in self.root.rglob(f"*{COMPRESS_TMP_MARKER}*.gz"):
                if candidate.is_file():
                    try:
                        candidate.unlink()
                    except OSError:
                        pass
        except OSError:
            pass

    def _load_state(self) -> None:
        if not self.state_path.exists():
            return
        try:
            loaded = json.loads(self.state_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and isinstance(loaded.get("logs"), dict):
                self.state = loaded
                self.state.setdefault("version", 1)
        except (OSError, json.JSONDecodeError):
            # A broken state file should not make the UI permanently unusable.
            backup = self.state_path.with_suffix(".broken.json")
            try:
                self.state_path.replace(backup)
            except OSError:
                pass
            self.state = {"version": 1, "logs": {}}

    def save_state(self) -> None:
        with self.lock:
            temporary = self.state_path.with_name(
                f".{self.state_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
            )
            temporary.write_text(
                json.dumps(self.state, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            os.replace(temporary, self.state_path)

    def resolve_path(self, requested: Any) -> tuple[str, Path]:
        raw = DEFAULT_LOG_NAME if requested is None else str(requested).strip()
        if not raw:
            raw = DEFAULT_LOG_NAME
        if raw == "app":
            raw = DEFAULT_LOG_NAME

        candidate = Path(raw).expanduser()
        if not candidate.is_absolute():
            candidate = self.root / candidate
        candidate = candidate.resolve(strict=False)
        root = self.root.resolve(strict=False)

        try:
            relative = candidate.relative_to(root)
        except ValueError as exc:
            raise ValidationError(
                f"出于安全考虑，只能操作 LOG_DIR={root} 内的文件；收到 {candidate}。",
                code="PATH_OUTSIDE_ROOT",
            ) from exc

        relative_text = relative.as_posix()
        if not relative_text or relative_text == ".":
            raise ValidationError("请提供具体日志文件名，而不是目录。", code="INVALID_LOG_NAME")
        return relative_text, candidate

    def manager(self, requested: Any = DEFAULT_LOG_NAME) -> LogManager:
        relative_text, absolute_path = self.resolve_path(requested)
        with self.lock:
            existing = self.managers.get(relative_text)
            if existing is not None:
                return existing

            log_state = self.state["logs"].setdefault(
                relative_text,
                {
                    "path": relative_text,
                    "next_id": 1,
                    "generations": [],
                    "reclaimed": [],
                },
            )
            manager = LogManager(relative_text, absolute_path, log_state, self)
            self.managers[relative_text] = manager
            self.save_state()
            return manager
