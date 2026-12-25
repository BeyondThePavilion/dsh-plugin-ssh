#!/usr/bin/env python3
"""DSH Remote Workspace runner — single file, Python 3 stdlib only.

Lives on the remote host at ``~/.dsh/remote/runner-v1.py``; there is no daemon,
no listener and no root requirement. Two invocation shapes:

    python3 runner-v1.py request      # one JSON request on stdin, one JSON line on stdout
    python3 runner-v1.py job-exec DIR # internal: supervise one detached job

The wire contract is documented in ``docs/DESIGN.md`` §七. Every response ends
with ``"end": true``; a response without it is a truncated transfer and a
mutation can only be treated as uncertain.

Scope is enforced HERE, not in the caller: paths are expanded, normalized and
realpath-resolved, then required to live under one of the request's roots. A
symlink that points outside the root is therefore rejected even when its
lexical path looks relative.

Design rules this file implements (docs/DESIGN.md §五/§六):
  - version token ``sha256:<hex>`` (``weak:`` prefix for files over 64 MiB);
  - overwrite requires the expected version; a mismatch never writes;
  - mutations are atomic (same-directory temp -> fsync -> rename) and journaled
    so a lost response can be reconciled instead of silently replayed;
  - one advisory lock per realpath, held across check + publish;
  - detached jobs write pid/rc/log under ``~/.dsh/remote/state/jobs``.
"""

from __future__ import annotations

import base64
import datetime
import errno
import fcntl
import fnmatch
import hashlib
import json
import os
import re
import select
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import urllib.parse

# Broker transport (the only resident component). UNIX socket only: the
# network surface stays SSH, and the client reaches this socket through
# ``python3 runner.py broker-client`` on the far side of an SSH channel.
import socket
import struct
import threading

PROTOCOL = 1
RUNNER_VERSION = "1.0.0"
BROKER_PROTOCOL = 2
BROKER_VERSION = "0.2.0"

HOME = os.path.expanduser("~")
BASE_DIR = os.path.join(HOME, ".dsh", "remote")
STATE_DIR = os.path.join(BASE_DIR, "state")
OPS_DIR = os.path.join(STATE_DIR, "ops")
LOCKS_DIR = os.path.join(STATE_DIR, "locks")
JOBS_DIR = os.path.join(STATE_DIR, "jobs")

RUN_DIR = os.path.join(BASE_DIR, "run")
BROKER_SOCK = os.path.join(RUN_DIR, "broker.sock")
BROKER_PID = os.path.join(RUN_DIR, "broker.pid")
BROKER_LOCK = os.path.join(RUN_DIR, "broker.lock")
BROKER_ENSURE_LOCK = os.path.join(RUN_DIR, "broker-ensure.lock")
BROKER_LOG = os.path.join(RUN_DIR, "broker.log")
BROKER_LOG_MAX_BYTES = 1024 * 1024
BROKER_CONNECT_TIMEOUT = 3.0
BROKER_READ_TIMEOUT = 30.0
BROKER_CLIENT_READ_TIMEOUT = 120.0
BROKER_STOP_GRACE = 5.0
BROKER_MAX_RESPONSE_BYTES = 8 * 1024 * 1024

QUEUE_DIR = os.path.join(BASE_DIR, "queue")
QUEUE_PENDING_DIR = os.path.join(QUEUE_DIR, "pending")
QUEUE_RUNNING_DIR = os.path.join(QUEUE_DIR, "running")
QUEUE_DONE_DIR = os.path.join(QUEUE_DIR, "done")
QUEUE_POLICY_FILE = os.path.join(QUEUE_DIR, "policy.json")
QUEUE_RESERVATIONS_FILE = os.path.join(QUEUE_DIR, "reservations.json")

MAX_REQUEST_BYTES = 12 * 1024 * 1024
MAX_WRITE_BYTES = 8 * 1024 * 1024
MAX_PATCH_BYTES = 1024 * 1024
HASH_MAX_BYTES = 64 * 1024 * 1024
WEAK_CHUNK = 64 * 1024
SNAPSHOT_MAX_BYTES = 256 * 1024
LOCK_TIMEOUT_SECONDS = 10.0
READ_MAX_BYTES = 51200
SEARCH_DEADLINE_SECONDS = 30.0
MAX_RESULT_LINE_CHARS = 2000

DEFAULT_EXCLUDE_DIRS = {
    ".git", ".hg", ".svn", ".idea", ".vscode", "__pycache__",
    ".venv", "venv", "env", "node_modules", ".cache", ".mypy_cache",
    ".pytest_cache", ".ruff_cache", ".tox", "site-packages",
    "datasets", "checkpoints", "wandb", "outputs", "runs", "logs",
}
BINARY_SUFFIXES = {
    ".pt", ".pth", ".ckpt", ".safetensors", ".bin", ".h5", ".hdf5", ".npy",
    ".npz", ".pkl", ".pickle", ".onnx", ".tar", ".tgz", ".gz", ".bz2", ".xz",
    ".zip", ".7z", ".rar", ".mp4", ".mkv", ".avi", ".mov", ".wav", ".flac",
    ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp", ".ico", ".pdf", ".so",
    ".o", ".a", ".pyc", ".woff", ".woff2", ".ttf",
}


class RemoteError(Exception):
    """A typed failure that becomes ``{"ok": false, "code": ...}``."""

    def __init__(self, code, message, detail=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail


def now_iso():
    return datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def mtime_iso(ts):
    return datetime.datetime.fromtimestamp(ts, datetime.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def arg(req, key, default=None):
    """Read a parameter from the request root or its ``args`` object."""
    if key in req:
        return req[key]
    args = req.get("args")
    if isinstance(args, dict) and key in args:
        return args[key]
    return default


def need_str(req, key):
    value = arg(req, key)
    if not isinstance(value, str) or value == "":
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "缺少必填参数 %s。" % key)
    if "\x00" in value:
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "参数 %s 含 NUL 字节。" % key)
    return value


def opt_int(req, key, default, minimum=None, maximum=None):
    value = arg(req, key, default)
    try:
        value = int(value)
    except (TypeError, ValueError):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "参数 %s 必须是整数。" % key)
    if minimum is not None and value < minimum:
        value = minimum
    if maximum is not None and value > maximum:
        value = maximum
    return value


def opt_bool(req, key, default=False):
    value = arg(req, key, default)
    return bool(value)


def ensure_state_dirs():
    for path in (
        BASE_DIR, STATE_DIR, OPS_DIR, LOCKS_DIR, JOBS_DIR, RUN_DIR,
        QUEUE_DIR, QUEUE_PENDING_DIR, QUEUE_RUNNING_DIR, QUEUE_DONE_DIR,
    ):
        os.makedirs(path, mode=0o700, exist_ok=True)
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass


# --------------------------------------------------------------------------- #
# Scope
# --------------------------------------------------------------------------- #

class Session(object):
    """Roots + workspace root for one request; every path goes through resolve()."""

    def __init__(self, request):
        roots = request.get("roots")
        if not isinstance(roots, list) or len(roots) == 0:
            single = request.get("root")
            roots = [single] if isinstance(single, str) and single else []
        expanded = []
        for item in roots:
            if isinstance(item, str) and item:
                expanded.append(os.path.realpath(os.path.expanduser(item)))
        if len(expanded) == 0:
            raise RemoteError("REMOTE_ROOT_INVALID", "请求没有携带任何工作区根。")
        writable = request.get("writable_roots")
        if not isinstance(writable, list) or len(writable) == 0:
            writable = roots
        self.roots = expanded
        self.writable_roots = [os.path.realpath(os.path.expanduser(item)) for item in writable if isinstance(item, str) and item]
        self.workspace_root = self.roots[0]

    @staticmethod
    def _within(candidate, root):
        return candidate == root or candidate.startswith(root.rstrip(os.sep) + os.sep)

    def resolve(self, raw, write=False):
        if not isinstance(raw, str) or raw == "":
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "路径不能为空。")
        if "\x00" in raw:
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "路径含 NUL 字节。")
        path = os.path.expanduser(raw)
        if not os.path.isabs(path):
            path = os.path.join(self.workspace_root, path)
        path = os.path.normpath(path)
        real = os.path.realpath(path)
        allowed = self.writable_roots if write else self.roots
        for root in allowed:
            if self._within(real, root):
                return real
        raise RemoteError(
            "REMOTE_SCOPE_DENIED",
            "路径越界：%s（工作区根：%s）。" % (real, ", ".join(self.roots)),
            {"path": real, "roots": self.roots},
        )

    def relative(self, absolute):
        try:
            rel = os.path.relpath(absolute, self.workspace_root)
        except ValueError:
            return absolute
        if rel == ".":
            return "."
        return rel


SESSION = None


# --------------------------------------------------------------------------- #
# Journals, locks, versions
# --------------------------------------------------------------------------- #

def _op_id_valid(op_id):
    return isinstance(op_id, str) and re.fullmatch(r"[A-Za-z0-9_.-]{4,96}", op_id) is not None


def journal_path(op_id):
    if not _op_id_valid(op_id):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "op_id 不合法：%r。" % (op_id,))
    return os.path.join(OPS_DIR, op_id + ".json")


def write_journal(op_id, record):
    path = journal_path(op_id)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(record, handle, ensure_ascii=False)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def read_journal(op_id):
    try:
        with open(journal_path(op_id), "r", encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return None


class PathLock(object):
    """One advisory flock per realpath, created under state/locks (0700)."""

    def __init__(self, path, timeout=LOCK_TIMEOUT_SECONDS):
        key = hashlib.sha1(os.path.realpath(path).encode("utf-8", "replace")).hexdigest()
        self.file = os.path.join(LOCKS_DIR, key + ".lock")
        self.timeout = timeout
        self.fd = None

    def __enter__(self):
        os.makedirs(LOCKS_DIR, mode=0o700, exist_ok=True)
        self.fd = os.open(self.file, os.O_CREAT | os.O_RDWR, 0o600)
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return self
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise
                if time.monotonic() >= deadline:
                    os.close(self.fd)
                    self.fd = None
                    raise RemoteError("REMOTE_LOCK_TIMEOUT", "目标被其他操作锁住超过 %ss：%s" % (self.timeout, self.file))
                time.sleep(0.05)

    def __exit__(self, exc_type, exc, tb):
        if self.fd is not None:
            try:
                fcntl.flock(self.fd, fcntl.LOCK_UN)
            finally:
                os.close(self.fd)
                self.fd = None
        return False


def hash_bytes(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def file_version(path):
    """Return (version, weak) for a regular file; (None, False) when absent."""
    try:
        info = os.stat(path)
    except OSError:
        return None, False
    if not stat.S_ISREG(info.st_mode):
        return None, False
    if info.st_size > HASH_MAX_BYTES:
        digest = hashlib.sha256()
        digest.update(str(info.st_size).encode("ascii"))
        with open(path, "rb") as handle:
            digest.update(handle.read(WEAK_CHUNK))
            if info.st_size > WEAK_CHUNK * 2:
                handle.seek(-WEAK_CHUNK, os.SEEK_END)
                digest.update(handle.read())
            elif info.st_size > WEAK_CHUNK:
                handle.seek(WEAK_CHUNK)
                digest.update(handle.read())
        return "weak:sha256:" + digest.hexdigest(), True
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(1 << 20)
            if not chunk:
                break
            digest.update(chunk)
    return "sha256:" + digest.hexdigest(), False


def check_expected(path, expected, create_only=False):
    """Enforce the version contract; return (current version, exists)."""
    exists = os.path.exists(path)
    if create_only and exists:
        raise RemoteError("REMOTE_EXISTS", "目标已存在：%s" % path)
    if not exists:
        if expected is not None:
            raise RemoteError(
                "REMOTE_STALE_VERSION",
                "目标不存在，无法按 expected_version 覆盖。",
                {"current": None},
            )
        return None, False
    current, weak = file_version(path)
    if current is None:
        raise RemoteError("REMOTE_UNSUPPORTED", "目标不是普通文件：%s" % path)
    if expected is None:
        raise RemoteError(
            "REMOTE_VERSION_REQUIRED",
            "覆盖已存在文件必须带 expected_version（先 remote_read 取得版本）。",
            {"current": current},
        )
    if expected != current:
        raise RemoteError(
            "REMOTE_STALE_VERSION",
            "文件已被修改：expected=%s，current=%s。" % (expected, current),
            {"current": current, "weak": weak},
        )
    return current, True


def _write_tmp(path, data, mode=None):
    directory = os.path.dirname(path) or "."
    tmp = os.path.join(directory, ".dsh-tmp-" + hashlib.sha1(os.urandom(16)).hexdigest()[:16])
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    fd = os.open(tmp, flags, 0o666 if mode is None else mode)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        if mode is not None:
            os.chmod(tmp, mode)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return tmp


def _fsync_dir(directory):
    try:
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _target_mode(path):
    try:
        return stat.S_IMODE(os.stat(path).st_mode)
    except OSError:
        return None


def _snapshot_b64(path):
    try:
        if os.path.isfile(path) and os.path.getsize(path) <= SNAPSHOT_MAX_BYTES:
            with open(path, "rb") as handle:
                return base64.b64encode(handle.read()).decode("ascii")
    except OSError:
        pass
    return None


def _record(op_id, kind, path, before, after, state, extra=None, response=None, snapshot=None):
    record = {
        "op_id": op_id,
        "kind": kind,
        "path": path,
        "before": before,
        "after": after,
        "state": state,
        "ts": now_iso(),
    }
    if extra:
        record.update(extra)
    if response is not None:
        record["response"] = response
    if snapshot is None:
        previous = read_journal(op_id)
        if isinstance(previous, dict) and previous.get("before_b64") and previous.get("state") == "prepared":
            snapshot = previous["before_b64"]
    if snapshot is not None:
        record["before_b64"] = snapshot
    write_journal(op_id, record)


def publish_locked(path, data, op_id, kind, before, response_extra=None, snapshot=None):
    """Write ``data`` at ``path`` atomically; caller holds the PathLock."""
    mode = _target_mode(path)
    tmp = _write_tmp(path, data, mode)
    after = hash_bytes(data)
    _record(op_id, kind, path, before, after, "prepared", snapshot=snapshot)
    os.replace(tmp, path)
    _fsync_dir(os.path.dirname(path) or ".")
    response = {
        "path": path,
        "version": after,
        "bytes": len(data),
        "replaced": before is not None,
        "created": before is None,
    }
    if response_extra:
        response.update(response_extra)
    _record(op_id, kind, path, before, after, "committed", response=response)
    return response


def commit_file(path, data, *, expected, create_only, op_id, kind, force=False, extra=None):
    with PathLock(path):
        if force:
            before = file_version(path)[0] if os.path.exists(path) else None
            if create_only and os.path.exists(path):
                raise RemoteError("REMOTE_EXISTS", "目标已存在：%s" % path)
        else:
            before, _ = check_expected(path, expected, create_only)
        if create_only and not force:
            mode = 0o666
            tmp = _write_tmp(path, data, mode)
            after = hash_bytes(data)
            _record(op_id, kind, path, None, after, "prepared")
            try:
                os.link(tmp, path)
            except FileExistsError:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise RemoteError("REMOTE_EXISTS", "目标已存在：%s" % path)
            finally:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
            _fsync_dir(os.path.dirname(path) or ".")
            response = {"path": path, "version": after, "bytes": len(data), "replaced": False, "created": True}
            if extra:
                response.update(extra)
            _record(op_id, kind, path, None, after, "committed", response=response)
            return response
        return publish_locked(path, data, op_id, kind, before, response_extra=extra)


def replay_or_run(request, run):
    """Idempotency: a committed op_id returns its stored result; prepared is reconciled."""
    op_id = request.get("op_id")
    if not _op_id_valid(op_id):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "mutation 缺少合法 op_id。")
    record = read_journal(op_id)
    if record is not None:
        state = record.get("state")
        if state == "committed" and isinstance(record.get("response"), dict):
            response = dict(record["response"])
            response["replayed"] = True
            return response
        if state == "prepared":
            path = record.get("path")
            before = record.get("before")
            after = record.get("after")
            current = None
            if isinstance(path, str) and os.path.exists(path):
                current = file_version(path)[0]
            if after is not None and current == after:
                record["state"] = "committed"
                response = record.get("response") or {"path": path, "version": after}
                record["response"] = response
                write_journal(op_id, record)
                result = dict(response)
                result["reconciled"] = "applied"
                return result
            # Only "still exactly before" proves the commit point was not passed.
            if current != before:
                raise RemoteError(
                    "REMOTE_UNCERTAIN",
                    "上一次操作的结果不确定：文件当前版本既不是 before 也不是 after。",
                    {"op_id": op_id, "path": path, "current": current, "before": before, "after": after},
                )
            # Fall through: not applied -> re-execute under the same op_id.
    return run()


# --------------------------------------------------------------------------- #
# fs ops
# --------------------------------------------------------------------------- #

def _entry_for(path, session, with_children=True):
    try:
        info = os.lstat(path)
    except OSError:
        return {"path": session.relative(path), "exists": False}
    mode = info.st_mode
    if stat.S_ISLNK(mode):
        kind = "symlink"
    elif stat.S_ISDIR(mode):
        kind = "dir"
    elif stat.S_ISREG(mode):
        kind = "file"
    else:
        kind = "other"
    entry = {
        "path": session.relative(path),
        "abs_path": path,
        "exists": True,
        "type": kind,
        "size": info.st_size if kind == "file" else 0,
        "mtime": mtime_iso(info.st_mtime),
        "mode": "%04o" % stat.S_IMODE(mode),
        "uid": info.st_uid,
        "gid": info.st_gid,
    }
    if kind == "symlink":
        try:
            entry["target"] = os.readlink(path)
        except OSError:
            entry["target"] = None
    if kind == "file":
        version, weak = file_version(path)
        entry["version"] = version
        entry["weak"] = weak
    if kind == "dir" and with_children:
        try:
            entry["children"] = len(os.listdir(path))
        except OSError:
            entry["children"] = None
    return entry


def op_fs_stat(request, session):
    paths = arg(request, "paths")
    if not isinstance(paths, list) or len(paths) == 0:
        paths = [need_str(request, "path")]
    if len(paths) > 50:
        raise RemoteError("REMOTE_TOO_LARGE", "stat 一次最多 50 个路径。")
    return {"entries": [_entry_for(session.resolve(item), session) for item in paths]}


def op_fs_hash(request, session):
    paths = arg(request, "paths")
    if not isinstance(paths, list) or len(paths) == 0:
        paths = [need_str(request, "path")]
    if len(paths) > 50:
        raise RemoteError("REMOTE_TOO_LARGE", "hash 一次最多 50 个路径。")
    entries = []
    for item in paths:
        path = session.resolve(item)
        if not os.path.exists(path):
            entries.append({"path": session.relative(path), "exists": False, "version": None})
            continue
        version, weak = file_version(path)
        entries.append({
            "path": session.relative(path),
            "exists": True,
            "version": version,
            "weak": weak,
            "size": os.path.getsize(path) if os.path.isfile(path) else 0,
        })
    return {"entries": entries}


def op_fs_read(request, session):
    path = session.resolve(need_str(request, "path"), write=False)
    offset = opt_int(request, "offset", 1, 1)
    limit = opt_int(request, "limit", 2000, 1, 2000)
    max_bytes = opt_int(request, "max_bytes", READ_MAX_BYTES, 1024, 4 * 1024 * 1024)
    if not os.path.exists(path):
        raise RemoteError("REMOTE_NOT_FOUND", "文件不存在：%s" % path)
    if os.path.isdir(path):
        raise RemoteError("REMOTE_NOT_TEXT", "目标是目录：%s" % path)
    version, weak = file_version(path)
    size = os.path.getsize(path)
    known = arg(request, "known_version")
    if isinstance(known, str) and known == version:
        return {"unchanged": True, "version": version, "weak": weak, "size": size, "path": path}
    with open(path, "rb") as handle:
        data = handle.read()
    try:
        text = data.decode("utf-8")
        non_utf8 = False
    except UnicodeDecodeError:
        text = data.decode("utf-8", "replace")
        non_utf8 = True
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    total_lines = len(lines)
    page = lines[offset - 1: offset - 1 + limit]
    content = "\n".join(page) + ("\n" if page else "")
    encoded = content.encode("utf-8")
    long_line = False
    if len(encoded) > max_bytes:
        encoded = encoded[:max_bytes]
        content = encoded.decode("utf-8", "ignore")
        cut = content.rfind("\n")
        if cut >= 0:
            content = content[: cut + 1]
        consumed = content.count("\n")
        long_line = consumed == 0
        truncated = True
        next_offset = offset + max(consumed, 1)
    else:
        truncated = offset - 1 + len(page) < total_lines
        next_offset = offset + len(page) if truncated else None
    return {
        "path": path,
        "version": version,
        "weak": weak,
        "size": size,
        "mtime": mtime_iso(os.path.getmtime(path)),
        "content": content,
        "total_lines": total_lines,
        "next_offset": next_offset,
        "truncated": truncated,
        "long_line_truncated": long_line,
        "non_utf8": non_utf8,
    }


def op_fs_write(request, session):
    path = session.resolve(need_str(request, "path"), write=True)
    text = arg(request, "text")
    if not isinstance(text, str):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "text 必须是字符串。")
    data = text.encode("utf-8")
    if len(data) > MAX_WRITE_BYTES:
        raise RemoteError("REMOTE_TOO_LARGE", "内容 %d 字节，超过单次写入上限 %d。" % (len(data), MAX_WRITE_BYTES))
    expected = arg(request, "expected")
    create_only = opt_bool(request, "create_only", False)
    return replay_or_run(request, lambda: commit_file(
        path, data, expected=expected, create_only=create_only,
        op_id=request["op_id"], kind="fs.write",
    ))


def op_fs_edit(request, session):
    path = session.resolve(need_str(request, "path"), write=True)
    edits = arg(request, "edits")
    if not isinstance(edits, list) or len(edits) == 0:
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "edits 不能为空。")
    expected = arg(request, "expected")

    def run():
        with PathLock(path):
            before, _ = check_expected(path, expected, False)
            with open(path, "r", encoding="utf-8", errors="surrogateescape") as handle:
                text = handle.read()
            for index, edit in enumerate(edits):
                if not isinstance(edit, dict):
                    raise RemoteError("REMOTE_INVALID_ARGUMENT", "edits[%d] 必须是对象。" % index)
                old = edit.get("old")
                new = edit.get("new")
                replace_all = bool(edit.get("replace_all"))
                if not isinstance(old, str) or old == "":
                    raise RemoteError("REMOTE_INVALID_ARGUMENT", "edits[%d].old 不能为空。" % index)
                if not isinstance(new, str):
                    raise RemoteError("REMOTE_INVALID_ARGUMENT", "edits[%d].new 必须是字符串。" % index)
                count = text.count(old)
                if count == 0:
                    raise RemoteError("REMOTE_EDIT_NOT_FOUND", "第 %d 段在文件中找不到。" % (index + 1), {"edit": index})
                if count > 1 and not replace_all:
                    raise RemoteError(
                        "REMOTE_AMBIGUOUS_EDIT",
                        "第 %d 段匹配到 %d 处，请补上下文或设 replace_all。" % (index + 1, count),
                        {"edit": index, "occurrences": count},
                    )
                text = text.replace(old, new) if replace_all else text.replace(old, new, 1)
            data = text.encode("utf-8", "surrogateescape")
            if len(data) > MAX_WRITE_BYTES:
                raise RemoteError("REMOTE_TOO_LARGE", "编辑后 %d 字节，超过写入上限。" % len(data))
            snapshot = _snapshot_b64(path)
            response = publish_locked(path, data, request["op_id"], "fs.edit", before, snapshot=snapshot)
            response["applied"] = len(edits)
            response["mode"] = "atomic"
            return response

    return replay_or_run(request, run)


def op_fs_mkdir(request, session):
    path = session.resolve(need_str(request, "path"), write=True)
    parents = opt_bool(request, "parents", True)
    op_id = request.get("op_id") or ("mkdir-" + hashlib.sha1(path.encode()).hexdigest()[:16])
    if os.path.isdir(path):
        return {"path": path, "created": False}
    if os.path.exists(path):
        raise RemoteError("REMOTE_EXISTS", "路径已存在且不是目录：%s" % path)

    def run():
        if parents:
            os.makedirs(path, mode=0o777, exist_ok=True)
        else:
            os.mkdir(path, 0o777)
        _record(op_id, "fs.mkdir", path, None, None, "committed", response={"path": path, "created": True})
        return {"path": path, "created": True}

    return replay_or_run(request, run)


def _dir_stats(path):
    count = 0
    total = 0
    for root, dirs, files in os.walk(path, followlinks=False):
        for name in files:
            count += 1
            try:
                total += os.lstat(os.path.join(root, name)).st_size
            except OSError:
                pass
        for name in dirs:
            count += 1
    return count, total


def op_fs_delete(request, session):
    path = session.resolve(need_str(request, "path"), write=True)
    recursive = opt_bool(request, "recursive", False)
    expected = arg(request, "expected")
    if not os.path.exists(path) and not os.path.islink(path):
        raise RemoteError("REMOTE_NOT_FOUND", "路径不存在：%s" % path)
    is_dir = os.path.isdir(path) and not os.path.islink(path)
    if is_dir and not recursive:
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "删除目录必须显式 recursive:true：%s" % path)

    def run():
        with PathLock(path):
            if not is_dir:
                before, _ = check_expected(path, expected, False)
                snapshot = _snapshot_b64(path)
                _record(request["op_id"], "fs.delete", path, before, None, "prepared", snapshot=snapshot)
                os.unlink(path)
                _fsync_dir(os.path.dirname(path) or ".")
                response = {"path": path, "deleted": 1, "bytes": 0, "was_file": True}
                _record(request["op_id"], "fs.delete", path, before, None, "committed", response=response)
                return response
            count, total = _dir_stats(path)
            _record(request["op_id"], "fs.delete", path, None, None, "prepared")
            shutil.rmtree(path)
            _fsync_dir(os.path.dirname(path) or ".")
            response = {"path": path, "deleted": count + 1, "bytes": total, "was_file": False}
            _record(request["op_id"], "fs.delete", path, None, None, "committed", response=response)
            return response

    return replay_or_run(request, run)


def op_fs_copy(request, session):
    source = session.resolve(need_str(request, "path"), write=False)
    dest = session.resolve(need_str(request, "dest"), write=True)
    recursive = opt_bool(request, "recursive", False)
    overwrite = opt_bool(request, "overwrite", False)
    if not os.path.exists(source):
        raise RemoteError("REMOTE_NOT_FOUND", "源不存在：%s" % source)
    if os.path.isdir(source) and not recursive:
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "复制目录必须显式 recursive:true。")
    if os.path.exists(dest) and not overwrite:
        raise RemoteError("REMOTE_EXISTS", "目标已存在：%s" % dest)
    if os.path.isdir(source) and not os.path.isdir(dest) and os.path.exists(dest):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "目录不能复制到已存在的文件上。")

    def run():
        final_dest = dest
        with PathLock(dest):
            if os.path.isdir(source):
                shutil.copytree(source, dest, symlinks=True, dirs_exist_ok=overwrite)
            else:
                if os.path.isdir(dest):
                    final_dest = os.path.join(dest, os.path.basename(source))
                if os.path.exists(final_dest) and not overwrite:
                    raise RemoteError("REMOTE_EXISTS", "目标已存在：%s" % final_dest)
                shutil.copy2(source, final_dest)
        response = {"path": source, "dest": final_dest, "copied": True}
        _record(request["op_id"], "fs.copy", final_dest, None, None, "committed", response=response)
        return response

    return replay_or_run(request, run)


def op_fs_move(request, session):
    source = session.resolve(need_str(request, "path"), write=True)
    dest = session.resolve(need_str(request, "dest"), write=True)
    overwrite = opt_bool(request, "overwrite", False)
    expected = arg(request, "expected")
    if source == dest:
        return {"path": source, "dest": dest, "moved": False, "source_deleted": False}
    if not os.path.exists(source) and not os.path.islink(source):
        raise RemoteError("REMOTE_NOT_FOUND", "源不存在：%s" % source)
    source_is_dir = os.path.isdir(source) and not os.path.islink(source)
    if os.path.exists(dest):
        if not overwrite:
            raise RemoteError("REMOTE_EXISTS", "目标已存在：%s" % dest)
        if os.path.isdir(dest) and not source_is_dir:
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "不能把文件移动到已存在的目录上（请给出目标文件名）。")

    def run():
        first, second = sorted([source, dest])
        with PathLock(first):
            with PathLock(second):
                if not source_is_dir:
                    check_expected(source, expected, False)
                if overwrite and os.path.exists(dest) and not os.path.isdir(dest):
                    os.replace(source, dest)
                else:
                    shutil.move(source, dest)
                _fsync_dir(os.path.dirname(dest) or ".")
        response = {"path": source, "dest": dest, "moved": True, "source_deleted": not os.path.exists(source)}
        _record(request["op_id"], "fs.move", source, None, None, "committed", response=response)
        return response

    return replay_or_run(request, run)


def op_fs_restore(request, session):
    snapshot_id = need_str(request, "snapshot_id")
    record = read_journal(snapshot_id)
    if record is None:
        raise RemoteError("REMOTE_NOT_FOUND", "没有这个快照/操作记录：%s" % snapshot_id)
    before_b64 = record.get("before_b64")
    path = record.get("path")
    if not isinstance(before_b64, str) or not isinstance(path, str):
        raise RemoteError("REMOTE_NOT_FOUND", "该操作没有可用的 before 快照。")
    target = session.resolve(path, write=True)
    data = base64.b64decode(before_b64)

    def run():
        with PathLock(target):
            before = file_version(target)[0] if os.path.exists(target) else None
            response = publish_locked(target, data, request["op_id"], "fs.restore", before)
            response["restored_from"] = snapshot_id
            return response

    return replay_or_run(request, run)


# --------------------------------------------------------------------------- #
# search / list
# --------------------------------------------------------------------------- #

def _include_file(rel, name, include, exclude):
    for pattern in exclude:
        if fnmatch.fnmatch(rel, pattern) or fnmatch.fnmatch(name, pattern):
            return False
    if len(include) == 0:
        return True
    for pattern in include:
        if fnmatch.fnmatch(rel, pattern) or fnmatch.fnmatch(name, pattern):
            return True
    return False


def _iter_files(start):
    if os.path.isfile(start):
        yield start
        return
    for root, dirs, files in os.walk(start, followlinks=False):
        dirs[:] = [d for d in dirs if d not in DEFAULT_EXCLUDE_DIRS]
        for name in files:
            path = os.path.join(root, name)
            if os.path.islink(path):
                continue
            yield path


def op_search_grep(request, session):
    pattern = need_str(request, "pattern")
    if len(pattern) > 4096:
        raise RemoteError("REMOTE_INVALID_PATTERN", "pattern 过长。")
    flags = 0 if opt_bool(request, "case_sensitive", False) else re.IGNORECASE
    try:
        regex = re.compile(pattern, flags)
    except re.error as exc:
        raise RemoteError("REMOTE_INVALID_PATTERN", "正则无效：%s" % exc)
    start = session.resolve(arg(request, "path") or ".", write=False)
    include = arg(request, "include") or []
    exclude = arg(request, "exclude") or []
    if not isinstance(include, list) or not isinstance(exclude, list):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "include/exclude 必须是字符串数组。")
    context = opt_int(request, "context", 0, 0, 10)
    max_results = opt_int(request, "max_results", 100, 1, 500)
    offset = opt_int(request, "offset", 0, 0, 100000)
    if not os.path.exists(start):
        raise RemoteError("REMOTE_NOT_FOUND", "路径不存在：%s" % start)
    deadline = time.monotonic() + SEARCH_DEADLINE_SECONDS
    matches = []
    total = 0
    scanned = 0
    skipped = {"binary": 0, "large": 0}
    timed_out = False
    for path in _iter_files(start):
        if time.monotonic() > deadline:
            timed_out = True
            break
        rel = session.relative(path)
        name = os.path.basename(path)
        if not _include_file(rel, name, include, exclude):
            continue
        if os.path.splitext(name)[1].lower() in BINARY_SUFFIXES:
            skipped["binary"] += 1
            continue
        try:
            if os.path.getsize(path) > 8 * 1024 * 1024:
                skipped["large"] += 1
                continue
            with open(path, "rb") as handle:
                raw = handle.read()
        except OSError:
            continue
        if b"\x00" in raw[:8192]:
            skipped["binary"] += 1
            continue
        scanned += 1
        lines = raw.decode("utf-8", "replace").split("\n")
        for index, line in enumerate(lines):
            found = regex.search(line)
            if found is None:
                continue
            total += 1
            if total <= offset:
                continue
            if len(matches) >= max_results:
                continue
            entry = {
                "path": rel,
                "abs_path": path,
                "line": index + 1,
                "col": found.start() + 1,
                "text": line[:MAX_RESULT_LINE_CHARS],
            }
            if context > 0:
                entry["before"] = [item[:MAX_RESULT_LINE_CHARS] for item in lines[max(0, index - context): index]]
                entry["after"] = [item[:MAX_RESULT_LINE_CHARS] for item in lines[index + 1: index + 1 + context]]
            matches.append(entry)
    return {
        "matches": matches,
        "total": total,
        "offset": offset,
        "truncated": timed_out or total > offset + len(matches),
        "timed_out": timed_out,
        "scanned_files": scanned,
        "skipped": skipped,
        "backend": "python",
    }


def op_search_glob(request, session):
    pattern = need_str(request, "pattern")
    start = session.resolve(arg(request, "path") or ".", write=False)
    max_results = opt_int(request, "max_results", 200, 1, 1000)
    if not os.path.exists(start):
        raise RemoteError("REMOTE_NOT_FOUND", "路径不存在：%s" % start)
    by_basename = "/" not in pattern
    entries = []
    total = 0
    for path in _iter_files(start):
        rel = session.relative(path)
        name = os.path.basename(path)
        target = name if by_basename else rel
        if not fnmatch.fnmatch(target, pattern):
            continue
        total += 1
        try:
            info = os.stat(path)
        except OSError:
            continue
        entries.append({"path": rel, "abs_path": path, "size": info.st_size, "mtime": mtime_iso(info.st_mtime)})
        if len(entries) >= max_results * 4:
            break
    entries.sort(key=lambda item: item["mtime"], reverse=True)
    return {
        "paths": [item["path"] for item in entries[:max_results]],
        "entries": entries[:max_results],
        "total": total,
        "truncated": total > max_results,
    }


def op_fs_list(request, session):
    path = session.resolve(arg(request, "path") or ".", write=False)
    depth = opt_int(request, "depth", 1, 1, 8)
    limit = opt_int(request, "limit", 200, 1, 1000)
    dirs_only = opt_bool(request, "dirs_only", False)
    include_hidden = opt_bool(request, "include_hidden", True)
    if not os.path.isdir(path):
        raise RemoteError("REMOTE_NOT_FOUND", "目录不存在：%s" % path)
    entries = []
    queue = [(path, 0)]
    truncated = False
    while queue:
        current, level = queue.pop(0)
        if level >= depth:
            continue
        try:
            names = sorted(os.listdir(current))
        except OSError:
            continue
        for name in names:
            if not include_hidden and name.startswith("."):
                continue
            child = os.path.join(current, name)
            try:
                info = os.lstat(child)
            except OSError:
                continue
            if stat.S_ISDIR(info.st_mode):
                kind = "dir"
            elif stat.S_ISLNK(info.st_mode):
                kind = "symlink"
            elif stat.S_ISREG(info.st_mode):
                kind = "file"
            else:
                kind = "other"
            if dirs_only and kind != "dir":
                continue
            entry = {
                "path": session.relative(child),
                "name": name,
                "type": kind,
                "size": info.st_size if kind == "file" else 0,
                "mtime": mtime_iso(info.st_mtime),
                "mode": "%04o" % stat.S_IMODE(info.st_mode),
            }
            if kind == "symlink":
                try:
                    entry["target"] = os.readlink(child)
                except OSError:
                    entry["target"] = None
            entries.append(entry)
            if len(entries) >= limit:
                truncated = True
                break
            if kind == "dir" and not os.path.islink(child):
                queue.append((child, level + 1))
        if truncated:
            break
    return {"entries": entries, "truncated": truncated, "depth": depth}


# --------------------------------------------------------------------------- #
# patch
# --------------------------------------------------------------------------- #

HUNK_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(.*)$")


def parse_patch(text):
    files = []
    current = None
    lines = text.split("\n")
    index = 0
    while index < len(lines):
        line = lines[index]
        if line.startswith("+++ "):
            raw = line[4:].split("\t")[0].strip()
            path = raw
            if path.startswith("b/"):
                path = path[2:]
            elif path.startswith("a/"):
                path = path[2:]
            if path == "/dev/null":
                path = None
            current = {"path": path, "hunks": []}
            files.append(current)
        elif line.startswith("@@ "):
            match = HUNK_RE.match(line)
            if match is None:
                raise RemoteError("REMOTE_PATCH_MISMATCH", "无法解析 hunk 头：%s" % line[:120])
            old_start = int(match.group(1))
            old_count = int(match.group(2) or "1")
            new_start = int(match.group(3))
            new_count = int(match.group(4) or "1")
            if current is None:
                raise RemoteError("REMOTE_PATCH_MISMATCH", "hunk 出现在文件头之前。")
            current["hunks"].append({"old_start": old_start, "old_count": old_count,
                                     "new_start": new_start, "new_count": new_count, "lines": []})
            index += 1
            while index < len(lines):
                body = lines[index]
                if body.startswith("@@ ") or body.startswith("diff --git") or body.startswith("--- ") or body.startswith("+++ "):
                    break
                if body.startswith("\\"):
                    index += 1
                    continue
                if body == "" and index == len(lines) - 1:
                    break
                if body[:1] in (" ", "+", "-"):
                    current["hunks"][-1]["lines"].append(body)
                index += 1
            continue
        index += 1
    files = [item for item in files if item["path"] and item["hunks"]]
    if len(files) == 0:
        raise RemoteError("REMOTE_PATCH_MISMATCH", "补丁里没有可应用的 hunk。")
    return files


def apply_hunks(path, hunks):
    with open(path, "r", encoding="utf-8", errors="surrogateescape") as handle:
        original = handle.read()
    lines = original.split("\n")
    result = list(lines)
    delta = 0
    for hunk in hunks:
        old_lines = [line[1:] for line in hunk["lines"] if line[:1] in (" ", "-")]
        new_lines = [line[1:] for line in hunk["lines"] if line[:1] in (" ", "+")]
        if len(old_lines) != hunk["old_count"]:
            raise RemoteError("REMOTE_PATCH_MISMATCH", "hunk 声明 %d 行旧内容，实际 %d 行。" % (hunk["old_count"], len(old_lines)))
        start = hunk["old_start"] - 1 + delta
        candidates = []
        if 0 <= start <= len(result) - len(old_lines) and result[start:start + len(old_lines)] == old_lines:
            candidates = [start]
        else:
            for position in range(0, len(result) - len(old_lines) + 1):
                if result[position:position + len(old_lines)] == old_lines:
                    candidates.append(position)
            if len(candidates) > 1:
                raise RemoteError("REMOTE_PATCH_MISMATCH", "hunk 在文件中匹配到 %d 处，无法确定位置。" % len(candidates))
            if len(candidates) == 0:
                raise RemoteError("REMOTE_PATCH_MISMATCH", "hunk 上下文不匹配：%s" % path)
        position = candidates[0]
        result = result[:position] + new_lines + result[position + len(old_lines):]
        delta += len(new_lines) - len(old_lines)
    return "\n".join(result)


def op_fs_patch(request, session):
    patch = arg(request, "patch")
    if not isinstance(patch, str) or patch == "":
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "patch 不能为空。")
    if len(patch.encode("utf-8")) > MAX_PATCH_BYTES:
        raise RemoteError("REMOTE_TOO_LARGE", "补丁超过 1 MiB。")
    dry_run = opt_bool(request, "dry_run", False)
    expected_versions = arg(request, "expected_versions") or {}
    if not isinstance(expected_versions, dict):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "expected_versions 必须是对象。")
    parsed = parse_patch(patch)
    prepared = []
    for item in parsed:
        target = session.resolve(item["path"], write=True)
        if not os.path.exists(target):
            raise RemoteError("REMOTE_NOT_FOUND", "补丁目标不存在：%s" % item["path"])
        current, _ = file_version(target)
        expected = expected_versions.get(item["path"])
        if expected is not None and expected != current:
            raise RemoteError("REMOTE_STALE_VERSION", "版本冲突：%s" % item["path"], {"current": current})
        new_text = apply_hunks(target, item["hunks"])
        prepared.append({
            "path": item["path"],
            "abs_path": target,
            "before": current,
            "new_text": new_text,
            "new_version": hash_bytes(new_text.encode("utf-8", "surrogateescape")),
            "lines": len(item["hunks"]),
        })
    if dry_run:
        return {"dry_run": True, "would_apply": [{"path": item["path"], "new_version": item["new_version"]} for item in prepared]}
    results = []
    for index, item in enumerate(prepared):
        data = item["new_text"].encode("utf-8", "surrogateescape")
        if len(data) > MAX_WRITE_BYTES:
            raise RemoteError("REMOTE_TOO_LARGE", "补丁结果超过写入上限：%s" % item["path"])
        try:
            response = commit_file(
                item["abs_path"], data, expected=item["before"], create_only=False,
                op_id="%s.f%d" % (request["op_id"], index), kind="fs.patch",
            )
            results.append({"path": item["path"], "status": "applied", "new_version": response["version"]})
        except RemoteError as exc:
            results.append({"path": item["path"], "status": "failed", "code": exc.code, "detail": exc.message})
    response = {
        "applied": [item["path"] for item in prepared if any(r["path"] == item["path"] and r["status"] == "applied" for r in results)],
        "failed": [r for r in results if r["status"] != "applied"],
        "files": results,
    }
    _record(request["op_id"], "fs.patch", None, None, None, "committed", response=response)
    return response


# --------------------------------------------------------------------------- #
# job provenance (git snapshot + config hash)
# --------------------------------------------------------------------------- #

PROVENANCE_CONFIG_MAX = 1024 * 1024


def op_provenance(request, session):
    """Capture the reproducibility facts a detached job should carry."""
    job_id = request.get("job_id") or request.get("op_id")
    if not _op_id_valid(job_id):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "provenance 需要合法 job_id。")
    path = session.resolve(arg(request, "path") or ".", write=False)
    facts = {"captured_at": now_iso(), "path": path, "repo": None, "checkpoint": None}
    try:
        repo = _repo_root(session, path, write=False)
    except RemoteError as exc:
        if exc.code in ("REMOTE_NOT_FOUND", "REMOTE_SCOPE_DENIED"):
            facts["reason"] = exc.message
            return facts
        raise
    facts["repo"] = repo
    head = _git(repo, ["rev-parse", "HEAD"])
    if head["exit_code"] != 0:
        facts["reason"] = "仓库还没有提交"
        return facts
    facts["head"] = head["stdout"].strip()
    branch = _git(repo, ["rev-parse", "--abbrev-ref", "HEAD"])
    facts["branch"] = branch["stdout"].strip() if branch["exit_code"] == 0 else None
    status = _git(repo, ["status", "--porcelain=v1"])
    porcelain = status["stdout"]
    staged = unstaged = untracked = 0
    for line in porcelain.splitlines():
        if line.startswith("??"):
            untracked += 1
            continue
        if len(line) > 1:
            if line[0] not in (" ", "!"):
                staged += 1
            if line[1] not in (" ", "!"):
                unstaged += 1
    diff = _git(repo, ["diff", "--no-color", "--no-ext-diff"])
    cached = _git(repo, ["diff", "--cached", "--no-color", "--no-ext-diff"])
    digest = hashlib.sha256()
    digest.update(porcelain.encode("utf-8", "replace"))
    digest.update(diff["stdout"].encode("utf-8", "replace"))
    digest.update(cached["stdout"].encode("utf-8", "replace"))
    facts["dirty"] = {
        "staged": staged, "unstaged": unstaged, "untracked": untracked,
        "sha256": digest.hexdigest(),
    }
    stash = _git(repo, ["stash", "create"])
    commit = stash["stdout"].strip() if stash["exit_code"] == 0 else ""
    clean = commit == ""
    if clean:
        commit = facts["head"]
    ref = "refs/dsh/jobs/%s" % job_id
    updated = _git(repo, ["update-ref", ref, commit])
    if updated["exit_code"] == 0:
        facts["checkpoint"] = {"ref": ref, "commit": commit, "clean": clean}
    config_path = arg(request, "config_path")
    if isinstance(config_path, str) and config_path:
        target = session.resolve(config_path, write=False)
        if os.path.isfile(target):
            if os.path.getsize(target) > PROVENANCE_CONFIG_MAX:
                raise RemoteError("REMOTE_TOO_LARGE", "config 文件超过 1 MiB。")
            with open(target, "rb") as handle:
                data = handle.read()
            facts["config"] = {"path": session.relative(target), "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
        else:
            facts["config"] = {"path": config_path, "missing": True}
    return facts


# --------------------------------------------------------------------------- #
# transfers (chunked, resumable)
# --------------------------------------------------------------------------- #

TRANSFER_DIR = os.path.join(STATE_DIR, "transfers")
TRANSFER_CHUNK_MAX = 4 * 1024 * 1024


def _transfer_id(raw):
    if not _op_id_valid(raw):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "transfer_id 不合法：%r" % (raw,))
    return raw


def _transfer_files(tid):
    os.makedirs(TRANSFER_DIR, mode=0o700, exist_ok=True)
    return os.path.join(TRANSFER_DIR, tid + ".json"), os.path.join(TRANSFER_DIR, tid + ".part")


def _transfer_load(tid):
    record_path, part_path = _transfer_files(tid)
    record = _read_json(record_path)
    if not isinstance(record, dict):
        raise RemoteError("REMOTE_NOT_FOUND", "没有这个传输记录：%s" % tid)
    return record, record_path, part_path


def op_transfer(request, session):
    sub = need_str(request, "sub").lower()
    tid = _transfer_id(request.get("id") or request.get("op_id"))
    record_path, part_path = _transfer_files(tid)

    if sub == "begin":
        direction = need_str(request, "direction")
        if direction not in ("upload", "download"):
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "direction 必须是 upload/download。")
        path = session.resolve(need_str(request, "path"), write=direction == "upload")
        previous = _read_json(record_path)
        if isinstance(previous, dict) and previous.get("direction") == direction:
            if previous.get("path") != path:
                raise RemoteError("REMOTE_INVALID_ARGUMENT", "这个 transfer_id 已用于另一次传输。")
            if direction == "upload":
                requested = opt_int(request, "size", 0, 0)
                if requested and previous.get("size") != requested:
                    raise RemoteError("REMOTE_INVALID_ARGUMENT", "这个 transfer_id 已用于另一个大小。")
                offset = os.path.getsize(part_path) if os.path.isfile(part_path) else 0
                return {"id": tid, "direction": direction, "path": path, "offset": offset, "resumed": offset > 0, "state": "uploading"}
            return {
                "id": tid, "direction": direction, "path": path, "offset": 0, "resumed": False,
                "size": previous.get("size"), "sha256": previous.get("sha256"), "weak": previous.get("weak", False),
                "state": "downloading",
            }
        if direction == "upload":
            size = opt_int(request, "size", 0, 0)
            if size <= 0:
                raise RemoteError("REMOTE_INVALID_ARGUMENT", "上传 begin 需要 size。")
            expected = arg(request, "expected")
            overwrite = opt_bool(request, "overwrite", False)
            if os.path.exists(path):
                current, _ = file_version(path)
                if expected is None and not overwrite:
                    raise RemoteError("REMOTE_VERSION_REQUIRED", "目标已存在：先 remote_read 取版本，或显式 overwrite:true。", {"current": current})
                if expected is not None and expected != current:
                    raise RemoteError("REMOTE_STALE_VERSION", "目标已变。", {"current": current})
            parent = os.path.dirname(path) or "."
            if not os.path.isdir(parent):
                raise RemoteError("REMOTE_NOT_FOUND", "目标目录不存在：%s" % parent)
            with open(part_path, "wb") as handle:
                handle.flush()
                os.fsync(handle.fileno())
            record = {
                "id": tid, "direction": "upload", "path": path, "size": size,
                "sha256": arg(request, "sha256"), "weak": False,
                "expected": expected, "overwrite": overwrite,
                "created": time.time(), "offset": 0, "state": "uploading",
            }
            _write_json(record_path, record)
            return {"id": tid, "direction": "upload", "path": path, "offset": 0, "resumed": False, "size": size, "state": "uploading"}
        # download
        if not os.path.isfile(path):
            raise RemoteError("REMOTE_NOT_FOUND", "源文件不存在：%s" % path)
        size = os.path.getsize(path)
        version, weak = file_version(path)
        record = {
            "id": tid, "direction": "download", "path": path, "size": size,
            "sha256": (version or "").split("sha256:")[-1], "weak": weak,
            "created": time.time(), "offset": 0, "state": "downloading",
        }
        _write_json(record_path, record)
        return {"id": tid, "direction": "download", "path": path, "offset": 0, "resumed": False, "size": size, "sha256": record["sha256"], "weak": weak, "state": "downloading"}

    if sub == "write":
        record, _, part_path = _transfer_load(tid)
        if record.get("direction") != "upload":
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "该传输不是 upload。")
        offset = opt_int(request, "offset", -1, 0)
        data_b64 = need_str(request, "data")
        try:
            data = base64.b64decode(data_b64, validate=True)
        except Exception:
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "data 不是合法 base64。")
        if len(data) > TRANSFER_CHUNK_MAX:
            raise RemoteError("REMOTE_TOO_LARGE", "单个分块超过 %d 字节。" % TRANSFER_CHUNK_MAX)
        current = os.path.getsize(part_path) if os.path.isfile(part_path) else 0
        if offset != current:
            raise RemoteError("REMOTE_CONFLICT", "偏移不符：服务端 %d，请求 %d。用 transfer status 续传。" % (current, offset))
        if current + len(data) > record.get("size", 0):
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "写入超过声明的文件大小。")
        with open(part_path, "r+b") as handle:
            handle.seek(current)
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        record["offset"] = current + len(data)
        _write_json(record_path, record)
        return {"id": tid, "offset": record["offset"], "size": record["size"]}

    if sub == "finish":
        record, _, part_path = _transfer_load(tid)
        if record.get("direction") != "upload":
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "该传输不是 upload。")
        if not os.path.isfile(part_path):
            raise RemoteError("REMOTE_NOT_FOUND", "没有上传分块：%s" % tid)
        size = os.path.getsize(part_path)
        if size != record.get("size"):
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "上传不完整：%d/%d 字节。" % (size, record.get("size")))
        digest = hashlib.sha256()
        with open(part_path, "rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
        actual = digest.hexdigest()
        expected_sha = arg(request, "sha256") or record.get("sha256")
        if expected_sha and actual != expected_sha:
            raise RemoteError("REMOTE_CHECKSUM_MISMATCH", "sha256 不符。", {"actual": actual, "expected": expected_sha})
        target = record["path"]
        with PathLock(target):
            before = file_version(target)[0] if os.path.exists(target) else None
            expected = record.get("expected")
            overwrite = record.get("overwrite", False)
            if os.path.exists(target):
                if expected is None and not overwrite:
                    raise RemoteError("REMOTE_VERSION_REQUIRED", "目标已存在：先取版本，或 overwrite:true。", {"current": before})
                if expected is not None and expected != before:
                    raise RemoteError("REMOTE_STALE_VERSION", "目标在传输期间被修改。", {"current": before})
            after = "sha256:" + actual
            _record(tid, "fs.transfer", target, before, after, "prepared")
            os.replace(part_path, target)
            _fsync_dir(os.path.dirname(target) or ".")
            response = {"id": tid, "path": target, "version": after, "bytes": size, "sha256": actual, "replaced": before is not None}
            _record(tid, "fs.transfer", target, before, after, "committed", response=response)
            record["state"] = "done"
            record["offset"] = size
            _write_json(record_path, record)
            return response

    if sub == "read":
        record, _, _ = _transfer_load(tid)
        if record.get("direction") != "download":
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "该传输不是 download。")
        offset = opt_int(request, "offset", 0, 0)
        max_bytes = opt_int(request, "max_bytes", 1024 * 1024, 1024, TRANSFER_CHUNK_MAX)
        size = record.get("size", 0)
        try:
            with open(record["path"], "rb") as handle:
                handle.seek(min(offset, size))
                data = handle.read(max_bytes)
        except OSError:
            raise RemoteError("REMOTE_NOT_FOUND", "源文件已不存在：%s" % record.get("path"))
        next_offset = min(offset, size) + len(data)
        return {
            "id": tid, "offset": min(offset, size), "next_offset": next_offset,
            "size": size, "data": base64.b64encode(data).decode("ascii"),
            "eof": next_offset >= size,
        }

    if sub == "status":
        record, _, part_path = _transfer_load(tid)
        offset = os.path.getsize(part_path) if record.get("direction") == "upload" and os.path.isfile(part_path) else record.get("offset", 0)
        return {"id": tid, **{key: record.get(key) for key in ("direction", "path", "size", "state", "sha256", "weak")}, "offset": offset}

    if sub == "cancel":
        record, record_path, part_path = _transfer_load(tid)
        for path in (part_path, record_path):
            try:
                os.unlink(path)
            except OSError:
                pass
        return {"id": tid, "cancelled": True, "direction": record.get("direction")}

    if sub == "close":
        record, record_path, part_path = _transfer_load(tid)
        for path in (part_path, record_path):
            try:
                os.unlink(path)
            except OSError:
                pass
        return {"id": tid, "closed": True, "direction": record.get("direction")}

    raise RemoteError("REMOTE_INVALID_ARGUMENT", "未知 transfer 子命令：%s" % sub)


# --------------------------------------------------------------------------- #
# git
# --------------------------------------------------------------------------- #

GIT_MAX_OUTPUT = 256 * 1024
GIT_REF_RE = re.compile(r"^[A-Za-z0-9._/-]{1,200}$")


def _git(repo, argv, timeout=30, max_bytes=GIT_MAX_OUTPUT):
    env = dict(os.environ)
    env.update({
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_PAGER": "cat",
        "PAGER": "cat",
        "LC_ALL": "C",
    })
    try:
        finished = subprocess.run(
            ["git", "-C", repo, "--no-pager"] + list(argv),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout, env=env, check=False,
        )
    except subprocess.TimeoutExpired:
        raise RemoteError("REMOTE_TIMEOUT", "git 命令超时（%ss）。" % timeout)
    except OSError as exc:
        raise RemoteError("REMOTE_UNSUPPORTED", "远端没有可用的 git：%s" % exc)
    stdout = finished.stdout.decode("utf-8", "replace")
    stderr = finished.stderr.decode("utf-8", "replace")
    truncated = False
    if len(stdout.encode("utf-8")) > max_bytes:
        stdout = stdout[:max_bytes]
        truncated = True
    return {
        "exit_code": finished.returncode,
        "stdout": stdout,
        "stderr": stderr[:32 * 1024],
        "truncated": truncated,
    }


def _repo_root(session, raw_path, write=False):
    start = session.resolve(raw_path or ".", write=write)
    if os.path.isfile(start):
        start = os.path.dirname(start)
    probe = _git(start, ["rev-parse", "--show-toplevel"])
    if probe["exit_code"] != 0:
        raise RemoteError("REMOTE_NOT_FOUND", "不是 git 仓库：%s" % start, {"stderr": probe["stderr"].strip()[:300]})
    root = os.path.realpath(probe["stdout"].strip())
    allowed = session.writable_roots if write else session.roots
    if not any(root == item or root.startswith(item.rstrip(os.sep) + os.sep) for item in allowed):
        raise RemoteError(
            "REMOTE_SCOPE_DENIED",
            "仓库根 %s 在绑定根之外（绑定的根：%s）。把绑定根指向仓库根，或在其内部初始化仓库。" % (root, ", ".join(session.roots)),
            {"repo_root": root, "roots": session.roots},
        )
    return root


def _check_paths(repo, paths):
    rows = []
    for item in paths:
        if not isinstance(item, str) or item == "":
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "paths 里必须是非空字符串。")
        if item.startswith("-") or "\x00" in item or "\n" in item:
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "路径不能以 - 开头或含控制字符：%r" % item)
        absolute = os.path.realpath(os.path.join(repo, item))
        if not (absolute == repo or absolute.startswith(repo + os.sep)):
            raise RemoteError("REMOTE_SCOPE_DENIED", "路径越出仓库：%s" % item)
        rows.append(item)
    return rows


def _valid_name(raw, fallback):
    name = raw if isinstance(raw, str) and raw.strip() else fallback
    if re.fullmatch(r"[A-Za-z0-9._-]{1,64}", name) is None:
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "checkpoint 名字不合法：%r" % name)
    return name


def op_git(request, session):
    sub = need_str(request, "sub").lower()
    mutation = sub in ("checkpoint", "restore", "commit", "worktree_add", "worktree_remove")
    repo = _repo_root(session, arg(request, "path"), write=mutation)
    if mutation:
        op_id = request.get("op_id")
        if not _op_id_valid(op_id):
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "git 写操作缺少合法 op_id。")

    if sub == "status":
        return {"repo": repo, "sub": sub, **_git(repo, ["status", "--porcelain=v1", "-b"])}
    if sub == "diff":
        argv = ["diff", "--no-color", "--no-ext-diff"]
        if opt_bool(request, "staged", False):
            argv.append("--staged")
        paths = arg(request, "paths")
        if isinstance(paths, list) and paths:
            argv += ["--"] + _check_paths(repo, paths)
        return {"repo": repo, "sub": sub, **_git(repo, argv)}
    if sub == "log":
        limit = opt_int(request, "limit", 20, 1, 200)
        argv = ["log", "--oneline", "--decorate", "--no-color", "-n", str(limit)]
        ref = arg(request, "ref")
        if isinstance(ref, str) and ref:
            argv.append(ref)
        return {"repo": repo, "sub": sub, **_git(repo, argv)}
    if sub == "show":
        ref = arg(request, "ref") or "HEAD"
        return {"repo": repo, "sub": sub, "ref": ref, **_git(repo, ["show", "--stat", "--oneline", "--no-color", ref])}
    if sub == "blame":
        path = need_str(request, "file")
        _check_paths(repo, [path])
        start = opt_int(request, "line_start", 1, 1, 1000000)
        end = opt_int(request, "line_end", start + 199, start, 1000000)
        return {
            "repo": repo, "sub": sub, "file": path,
            **_git(repo, ["blame", "--line-porcelain", "-L", "%d,%d" % (start, end), "--", path]),
        }
    if sub == "branch":
        return {"repo": repo, "sub": sub, **_git(repo, ["branch", "-vv", "--no-color"])}
    if sub == "worktree_list":
        return {"repo": repo, "sub": sub, **_git(repo, ["worktree", "list", "--porcelain"])}
    if sub == "worktree_add":
        # An experiment worktree lives beside the repo, never inside it: a
        # checkout inside the repository would show up as untracked noise in
        # every status of the parent.
        name = _valid_name(arg(request, "name"), request.get("op_id") or "exp")
        base = arg(request, "ref") or "HEAD"
        if not isinstance(base, str) or GIT_REF_RE.fullmatch(base) is None:
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "worktree 基线 ref 不合法：%r" % (base,))
        dest_arg = arg(request, "dest")
        if isinstance(dest_arg, str) and dest_arg.strip():
            dest = session.resolve(dest_arg, write=True)
        else:
            default_parent = os.path.join(os.path.dirname(repo), ".dsh-worktrees")
            try:
                parent_real = session.resolve(default_parent, write=True)
            except RemoteError:
                raise RemoteError(
                    "REMOTE_SCOPE_DENIED",
                    "默认 worktree 目录 %s 不在可写根内；请用 dest 指定工作区内的路径。" % default_parent,
                )
            dest = os.path.join(parent_real, name)
        if os.path.exists(dest):
            raise RemoteError("REMOTE_EXISTS", "worktree 目标已存在：%s" % dest)
        detach = opt_bool(request, "detach", False)
        branch = None
        if detach:
            argv = ["worktree", "add", "--detach", dest, base]
        else:
            branch = arg(request, "branch") or ("dsh/wt-%s" % name)
            if not isinstance(branch, str) or GIT_REF_RE.fullmatch(branch) is None:
                raise RemoteError("REMOTE_INVALID_ARGUMENT", "worktree 分支名不合法：%r" % (branch,))
            existing = _git(repo, ["rev-parse", "--verify", "--quiet", "refs/heads/%s" % branch])
            if existing["exit_code"] == 0:
                raise RemoteError("REMOTE_EXISTS", "分支已存在：%s（换 name，或传 branch 指定新分支）" % branch)
            argv = ["worktree", "add", "-b", branch, dest, base]
        os.makedirs(os.path.dirname(dest), mode=0o700, exist_ok=True)
        result = _git(repo, argv, timeout=120)
        if result["exit_code"] != 0:
            raise RemoteError("REMOTE_UNSUPPORTED", "git worktree add 失败。", {"stderr": result["stderr"][:400]})
        head = _git(dest, ["rev-parse", "HEAD"]).get("stdout", "").strip()
        try:
            shown = session.relative(dest)
        except (ValueError, RemoteError):
            shown = dest
        return {
            "repo": repo, "sub": sub, "created": True,
            "worktree": {"path": shown, "abs_path": dest, "branch": branch, "commit": head},
            **result,
        }
    if sub == "worktree_remove":
        dest = session.resolve(need_str(request, "dest"), write=True)
        listed = _git(repo, ["worktree", "list", "--porcelain"]).get("stdout", "")
        if ("worktree %s" % os.path.realpath(dest)) not in listed:
            raise RemoteError("REMOTE_NOT_FOUND", "没有这个 worktree：%s" % dest)
        argv = ["worktree", "remove"]
        if opt_bool(request, "force", False):
            argv.append("--force")
        argv.append(dest)
        result = _git(repo, argv, timeout=120)
        if result["exit_code"] != 0:
            raise RemoteError(
                "REMOTE_UNSUPPORTED",
                "git worktree remove 失败（工作树有未提交改动时需要 force=true）。",
                {"stderr": result["stderr"][:400]},
            )
        return {"repo": repo, "sub": sub, "removed": True, "dest": dest, **result}
    if sub == "checkpoints":
        return {
            "repo": repo, "sub": sub,
            **_git(repo, ["for-each-ref", "--format=%(refname:short) %(objectname:short) %(creatordate:iso-strict)", "refs/dsh/ckpt"]),
        }
    if sub == "checkpoint":
        name = _valid_name(arg(request, "name"), request["op_id"])
        ref = "refs/dsh/ckpt/%s" % name
        stash = _git(repo, ["stash", "create"])
        if stash["exit_code"] != 0:
            raise RemoteError("REMOTE_UNSUPPORTED", "git stash create 失败。", {"stderr": stash["stderr"][:300]})
        commit = stash["stdout"].strip()
        clean = commit == ""
        if clean:
            head = _git(repo, ["rev-parse", "HEAD"])
            if head["exit_code"] != 0:
                raise RemoteError("REMOTE_UNSUPPORTED", "仓库还没有提交，无法 checkpoint。")
            commit = head["stdout"].strip()
        update = _git(repo, ["update-ref", ref, commit])
        if update["exit_code"] != 0:
            raise RemoteError("REMOTE_UNSUPPORTED", "无法写 checkpoint ref。", {"stderr": update["stderr"][:300]})
        return {
            "repo": repo, "sub": sub, "name": name, "ref": ref, "commit": commit,
            "clean": clean, "exit_code": 0, "stdout": "", "stderr": "", "truncated": False,
        }
    if sub == "restore":
        ref = need_str(request, "ref")
        if GIT_REF_RE.fullmatch(ref) is None:
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "ref 不合法：%r" % ref)
        paths = arg(request, "paths")
        if not isinstance(paths, list) or len(paths) == 0:
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "restore 需要 paths（不支持整仓回滚）。")
        checked = _check_paths(repo, paths)
        result = _git(repo, ["checkout", ref, "--"] + checked)
        return {"repo": repo, "sub": sub, "ref": ref, "paths": checked, "restored": result["exit_code"] == 0, **result}
    if sub == "commit":
        message = need_str(request, "message")
        if "\n" in message or len(message) > 500:
            raise RemoteError("REMOTE_INVALID_ARGUMENT", "commit message 不能含换行且不超过 500 字。")
        paths = arg(request, "paths")
        if isinstance(paths, list) and len(paths) > 0:
            checked = _check_paths(repo, paths)
            staged = _git(repo, ["add", "-A", "--"] + checked)
        else:
            staged = _git(repo, ["add", "-A"])
        if staged["exit_code"] != 0:
            return {"repo": repo, "sub": sub, "committed": False, **staged}
        commit = _git(repo, ["commit", "-m", message])
        if commit["exit_code"] != 0:
            return {"repo": repo, "sub": sub, "committed": False, **commit}
        head = _git(repo, ["rev-parse", "HEAD"]).get("stdout", "").strip()
        return {"repo": repo, "sub": sub, "committed": True, "commit": head, **commit}
    if sub == "push":
        raise RemoteError("REMOTE_UNSUPPORTED", "push 暂未开放：请在远端手动 push，或等审批策略接入后再启用。")
    raise RemoteError("REMOTE_INVALID_ARGUMENT", "未知 git 子命令：%s" % sub)


# --------------------------------------------------------------------------- #
# language servers (one short-lived server per request)
# --------------------------------------------------------------------------- #

LSP_SERVERS = {
    ".py": ["pyright-langserver", "--stdio"],
    ".pyi": ["pyright-langserver", "--stdio"],
    ".ts": ["typescript-language-server", "--stdio"],
    ".tsx": ["typescript-language-server", "--stdio"],
    ".js": ["typescript-language-server", "--stdio"],
    ".jsx": ["typescript-language-server", "--stdio"],
    ".go": ["gopls"],
    ".rs": ["rust-analyzer"],
    ".c": ["clangd"],
    ".h": ["clangd"],
    ".cc": ["clangd"],
    ".cpp": ["clangd"],
    ".cxx": ["clangd"],
    ".hpp": ["clangd"],
}

LSP_LANGUAGE = {
    ".py": "python", ".pyi": "python",
    ".ts": "typescript", ".tsx": "typescriptreact",
    ".js": "javascript", ".jsx": "javascriptreact",
    ".go": "go", ".rs": "rust",
    ".c": "c", ".h": "c", ".cc": "cpp", ".cpp": "cpp", ".cxx": "cpp", ".hpp": "cpp",
}

LSP_INSTALL_HINTS = {
    "pyright-langserver": "uv pip install pyright（或 npm i -g pyright），确认 pyright-langserver 在 PATH",
    "typescript-language-server": "npm i -g typescript typescript-language-server",
    "gopls": "go install golang.org/x/tools/gopls@latest",
    "clangd": "apt install clangd（或 dnf install clang-tools-extra）",
    "rust-analyzer": "rustup component add rust-analyzer",
}

LSP_TIMEOUT_S = 25.0
LSP_MAX_MESSAGE = 4 * 1024 * 1024
LSP_MAX_TEXT = 2 * 1024 * 1024


def _lsp_file_uri(path):
    return "file://" + urllib.parse.quote(path)


def _lsp_path_from_uri(uri):
    if not isinstance(uri, str) or not uri.startswith("file://"):
        return None
    raw = urllib.parse.unquote(uri[len("file://"):])
    return os.path.normpath(raw) if raw else None


def _lsp_within(path, roots):
    real = os.path.realpath(path)
    return any(real == root or real.startswith(root.rstrip(os.sep) + os.sep) for root in roots)


def _lsp_preview(path, line):
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            for index, text in enumerate(handle, start=1):
                if index == line:
                    return text.rstrip("\n")[:300]
    except OSError:
        return None
    return None


def _lsp_write(proc, payload):
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    if len(body) > LSP_MAX_MESSAGE:
        raise RemoteError("REMOTE_TOO_LARGE", "LSP 消息超过 4 MiB。")
    proc.stdin.write(b"Content-Length: %d\r\n\r\n" % len(body))
    proc.stdin.write(body)
    proc.stdin.flush()


def _lsp_fill(fd, need, deadline):
    data = b""
    while len(data) < need:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RemoteError("REMOTE_TIMEOUT", "语言服务器在 %ss 内没有响应。" % LSP_TIMEOUT_S)
        ready, _, _ = select.select([fd], [], [], remaining)
        if not ready:
            raise RemoteError("REMOTE_TIMEOUT", "语言服务器在 %ss 内没有响应。" % LSP_TIMEOUT_S)
        chunk = os.read(fd.fileno(), min(65536, need - len(data)))
        if not chunk:
            raise RemoteError("REMOTE_UNSUPPORTED", "语言服务器提前退出（检查命令与依赖）。")
        data += chunk
    return data


def _lsp_read(proc, deadline):
    header = b""
    while b"\r\n\r\n" not in header:
        header += _lsp_fill(proc.stdout, 1, deadline)
        if len(header) > 65536:
            raise RemoteError("REMOTE_UNSUPPORTED", "语言服务器头部异常。")
    length = None
    for line in header.decode("ascii", "replace").split("\r\n"):
        if line.lower().startswith("content-length:"):
            try:
                length = int(line.split(":", 1)[1].strip())
            except ValueError:
                length = None
    if length is None or length < 0 or length > LSP_MAX_MESSAGE:
        raise RemoteError("REMOTE_UNSUPPORTED", "语言服务器头部缺少合法的 Content-Length。")
    body = _lsp_fill(proc.stdout, length, deadline)
    try:
        return json.loads(body.decode("utf-8", "replace"))
    except ValueError:
        raise RemoteError("REMOTE_UNSUPPORTED", "语言服务器返回了非 JSON 消息。")


def _lsp_wait(proc, msg_id, deadline):
    while True:
        message = _lsp_read(proc, deadline)
        if message.get("id") != msg_id:
            continue
        if message.get("error") is not None:
            raise RemoteError(
                "REMOTE_UNSUPPORTED",
                "语言服务器报错：%s" % json.dumps(message["error"], ensure_ascii=False)[:300],
            )
        return message.get("result")


def _lsp_hover_text(contents):
    if contents is None:
        return None
    if isinstance(contents, str):
        return contents
    if isinstance(contents, dict):
        value = contents.get("value")
        if isinstance(value, str):
            return value
        return json.dumps(contents, ensure_ascii=False)
    if isinstance(contents, list):
        parts = [_lsp_hover_text(item) for item in contents]
        return "\n".join(part for part in parts if part)
    return None


def _lsp_locations(rows, session, limit):
    out = []
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        uri = row.get("uri") or row.get("targetUri")
        rng = row.get("range") or row.get("targetSelectionRange") or {}
        start = rng.get("start") or {}
        try:
            line = int(start.get("line", 0)) + 1
            character = int(start.get("character", 0)) + 1
        except (TypeError, ValueError):
            line, character = 1, 1
        path = _lsp_path_from_uri(uri)
        preview = None
        if path is not None and _lsp_within(path, session.roots):
            preview = _lsp_preview(path, line)
        out.append({"path": path, "line": line, "character": character, "preview": preview})
        if len(out) >= limit:
            break
    return out


def op_lsp(request, session):
    action = need_str(request, "action").lower()

    if action == "capabilities":
        rows = []
        seen = set()
        for ext, argv in sorted(LSP_SERVERS.items()):
            if argv[0] in seen:
                continue
            seen.add(argv[0])
            rows.append({
                "server": argv[0],
                "installed": shutil.which(argv[0]) is not None,
                "extensions": sorted(item for item, candidate in LSP_SERVERS.items() if candidate[0] == argv[0]),
                "install": LSP_INSTALL_HINTS.get(argv[0]),
            })
        # A pyright install is the default for .py, but pylsp is the one the
        # lab hosts can actually install (pure Python, no npm): list it so the
        # probe answers the question the user is really asking.
        rows.append({
            "server": "pylsp",
            "installed": shutil.which("pylsp") is not None,
            "extensions": [".py"],
            "install": "uv pip install python-lsp-server（然后用 server 指向 venv 里的 pylsp）",
        })
        return {"action": action, "python": sys.version.split()[0], "servers": rows}

    if action not in ("hover", "definition", "references"):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "未知 lsp action：%s" % action)

    path = session.resolve(need_str(request, "path"), write=False)
    if not os.path.isfile(path):
        raise RemoteError("REMOTE_NOT_FOUND", "文件不存在：%s" % path)
    if os.path.getsize(path) > LSP_MAX_TEXT:
        raise RemoteError("REMOTE_TOO_LARGE", "文件超过 2 MiB，LSP 不做全文同步。")
    line = opt_int(request, "line", 1, 1, 10000000)
    character = opt_int(request, "character", 1, 1, 1000000)
    limit = opt_int(request, "limit", 50, 1, 200)
    timeout_ms = request.get("timeout_ms")
    timeout = min(120.0, max(5.0, float(timeout_ms) / 1000.0)) if isinstance(timeout_ms, (int, float)) else LSP_TIMEOUT_S

    ext = os.path.splitext(path)[1].lower()
    server = arg(request, "server")
    if isinstance(server, str) and server.strip():
        argv = shlex.split(server)
    else:
        argv = list(LSP_SERVERS.get(ext) or [])
    if not argv:
        raise RemoteError(
            "REMOTE_UNSUPPORTED",
            "没有为 %s 配置语言服务器；用 server 指定命令（如 pylsp 或 \"python3 /path/to/server.py\"）。" % (ext or "(无扩展名)"),
        )
    if shutil.which(argv[0]) is None:
        raise RemoteError(
            "REMOTE_UNSUPPORTED",
            "远端没有 %s。" % argv[0],
            {"install": LSP_INSTALL_HINTS.get(argv[0]), "probe": "remote_lsp op=capabilities"},
        )

    with open(path, "rb") as handle:
        raw = handle.read()
    text = raw.decode("utf-8", "replace")
    uri = _lsp_file_uri(path)
    language = LSP_LANGUAGE.get(ext, ext.lstrip(".") or "plaintext")
    root = session.workspace_root
    deadline = time.monotonic() + timeout
    stderr_sink = tempfile.TemporaryFile()

    proc = subprocess.Popen(
        argv,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=stderr_sink,
        cwd=os.path.dirname(path),
    )
    result = None
    try:
        _lsp_write(proc, {
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "processId": os.getpid(),
                "rootUri": _lsp_file_uri(root),
                "workspaceFolders": [{"uri": _lsp_file_uri(root), "name": os.path.basename(root) or "workspace"}],
                "capabilities": {"textDocument": {"hover": {"contentFormat": ["markdown", "plaintext"]}}},
            },
        })
        _lsp_wait(proc, 1, deadline)
        _lsp_write(proc, {"jsonrpc": "2.0", "method": "initialized", "params": {}})
        _lsp_write(proc, {
            "jsonrpc": "2.0", "method": "textDocument/didOpen",
            "params": {"textDocument": {"uri": uri, "languageId": language, "version": 1, "text": text}},
        })
        method = {
            "hover": "textDocument/hover",
            "definition": "textDocument/definition",
            "references": "textDocument/references",
        }[action]
        params = {
            "textDocument": {"uri": uri},
            "position": {"line": line - 1, "character": character - 1},
        }
        if action == "references":
            params["context"] = {"includeDeclaration": True}
        _lsp_write(proc, {"jsonrpc": "2.0", "id": 2, "method": method, "params": params})
        result = _lsp_wait(proc, 2, deadline)
    finally:
        try:
            _lsp_write(proc, {"jsonrpc": "2.0", "id": 99, "method": "shutdown", "params": None})
            _lsp_wait(proc, 99, time.monotonic() + 5)
        except Exception:
            pass
        try:
            _lsp_write(proc, {"jsonrpc": "2.0", "method": "exit", "params": None})
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        stderr_sink.seek(0)
        stderr_text = stderr_sink.read(4000).decode("utf-8", "replace").strip()
        stderr_sink.close()

    payload = {
        "action": action,
        "path": session.relative(path),
        "abs_path": path,
        "language": language,
        "line": line,
        "character": character,
        "server": argv,
        "stderr": stderr_text or None,
    }
    if action == "hover":
        # A Hover result is `{contents, range?}`; the markup itself is inside.
        contents = result.get("contents") if isinstance(result, dict) and "contents" in result else result
        payload["hover"] = _lsp_hover_text(contents)
    else:
        rows = result if isinstance(result, list) else ([result] if result else [])
        payload["locations"] = _lsp_locations(rows, session, limit)
        payload["count"] = len(payload["locations"])
    return payload


# --------------------------------------------------------------------------- #
# detached jobs
# --------------------------------------------------------------------------- #

def _job_dir(job_id):
    if not _op_id_valid(job_id):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "job_id 不合法：%r。" % (job_id,))
    return os.path.join(JOBS_DIR, job_id)


def _read_json(path):
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return None


def _write_json(path, payload):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def _pid_alive(pid):
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError as exc:
        return exc.errno == errno.EPERM
    return True


def job_state(directory):
    meta = _read_json(os.path.join(directory, "meta.json")) or {}
    rc = None
    try:
        with open(os.path.join(directory, "rc"), "r", encoding="utf-8") as handle:
            rc = int(handle.read().strip())
    except (OSError, ValueError):
        rc = None
    pid = None
    try:
        with open(os.path.join(directory, "pid"), "r", encoding="utf-8") as handle:
            pid = int(handle.read().strip())
    except (OSError, ValueError):
        pid = None
    cancelled = os.path.exists(os.path.join(directory, "cancelled"))
    alive = _pid_alive(pid) if rc is None else False
    if rc is None and alive:
        state = "running"
    elif rc is None and not alive:
        state = "unknown"
    elif cancelled and rc in (137, 143):
        state = "cancelled"
    elif rc == 0:
        state = "succeeded"
    else:
        state = "failed"
    log_size = 0
    try:
        log_size = os.path.getsize(os.path.join(directory, "log"))
    except OSError:
        pass
    started = meta.get("created")
    duration = None
    if isinstance(started, (int, float)):
        duration = max(0, int(time.time() - started))
    return {
        "job_id": os.path.basename(directory),
        "state": state,
        "rc": rc,
        "pid": pid,
        "alive": alive,
        "cancelled": cancelled,
        "log_bytes": log_size,
        "duration_s": duration,
        "label": meta.get("label"),
    }


def start_detached_job(job_id, command, cwd, env, conda, label, shell=None, provenance=None):
    """Create one job directory and spawn its detached supervisor.

    Shared by ``job.start`` (stateless request) and the broker queue, so both
    paths produce the same pid/rc/log layout and the same cancellation surface.
    """
    directory = _job_dir(job_id)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    try:
        os.chmod(directory, 0o700)
    except OSError:
        pass
    meta = {
        "job_id": job_id,
        "cmd": command,
        "cwd": cwd,
        "env": {str(key): str(value) for key, value in env.items()},
        "conda": conda or None,
        "shell": shell or "/bin/bash",
        "label": label or command.split("\n")[0][:80],
        "provenance": provenance or None,
        "created": time.time(),
    }
    _write_json(os.path.join(directory, "meta.json"), meta)
    script = os.path.join(directory, "cmd.sh")
    with open(script, "w", encoding="utf-8") as handle:
        handle.write(command)
    try:
        os.chmod(script, 0o700)
    except OSError:
        pass
    for stale in ("rc", "rc.tmp", "cancelled", "pid"):
        try:
            os.unlink(os.path.join(directory, stale))
        except OSError:
            pass
    log = open(os.path.join(directory, "log"), "ab")
    try:
        child_env = dict(os.environ)
        child_env.update(meta["env"])
        child = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), "job-exec", directory],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log,
            start_new_session=True, close_fds=True, env=child_env,
            cwd="/",
        )
    finally:
        log.close()
    # The supervisor publishes pid after installing its signal handlers; waiting
    # here closes the window where a status/cancel would see a half-started job.
    pid = None
    for _ in range(40):
        try:
            with open(os.path.join(directory, "pid"), "r", encoding="utf-8") as handle:
                pid = int(handle.read().strip())
            break
        except (OSError, ValueError):
            pass
        if os.path.exists(os.path.join(directory, "rc")):
            break
        time.sleep(0.05)
    return {
        "job_id": job_id,
        "pid": pid if pid is not None else child.pid,
        "directory": directory,
        "state": job_state(directory)["state"],
        "started": True,
    }


def _job_has_record(directory):
    return any(
        os.path.exists(os.path.join(directory, name))
        for name in ("meta.json", "cmd.sh", "pid", "rc")
    )


def op_job_start(request, session):
    job_id = request.get("job_id") or request.get("op_id")
    if not _op_id_valid(job_id):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "job_id 不合法。")
    command = need_str(request, "cmd")
    directory = _job_dir(job_id)
    if _job_has_record(directory):
        # Any existing record wins, including a completed or crashed one: a
        # retried request must never re-run the command. `job.retry` is the
        # only deliberate re-run path.
        return dict(job_state(directory), existing=True)
    cwd = arg(request, "cwd")
    if isinstance(cwd, str) and cwd:
        if session is not None:
            cwd = session.resolve(cwd, write=False)
        else:
            expanded = os.path.expanduser(cwd)
            cwd = os.path.normpath(expanded if os.path.isabs(expanded) else os.path.join(HOME, expanded))
    elif session is not None:
        cwd = session.workspace_root
    else:
        cwd = HOME
    env = arg(request, "env") or {}
    if not isinstance(env, dict):
        raise RemoteError("REMOTE_INVALID_ARGUMENT", "env 必须是对象。")
    return start_detached_job(
        job_id, command, cwd, env,
        arg(request, "conda") or None,
        arg(request, "label") or command.split("\n")[0][:80],
        arg(request, "shell") or "/bin/bash",
        arg(request, "provenance") or None,
    )


def op_job_retry(request, session):
    job_id = need_str(request, "job_id")
    directory = _job_dir(job_id)
    if not os.path.isdir(directory):
        raise RemoteError("REMOTE_NOT_FOUND", "没有这个作业：%s" % job_id)
    state = job_state(directory)
    if state["state"] == "running":
        raise RemoteError("REMOTE_CONFLICT", "作业仍在运行；先 job.cancel 再重试。")
    meta = _read_json(os.path.join(directory, "meta.json"))
    if not isinstance(meta, dict) or not isinstance(meta.get("cmd"), str):
        raise RemoteError("REMOTE_NOT_FOUND", "作业记录缺少命令，无法重试。")
    cwd = meta.get("cwd") or HOME
    if session is not None:
        try:
            cwd = session.resolve(cwd, write=False)
        except RemoteError:
            cwd = meta.get("cwd") or HOME
    return dict(start_detached_job(
        job_id,
        meta["cmd"],
        cwd,
        meta.get("env") or {},
        meta.get("conda"),
        meta.get("label") or job_id,
        meta.get("shell") or "/bin/bash",
        meta.get("provenance"),
    ), retried=True)


def op_job_status(request, session):
    job_id = need_str(request, "job_id")
    directory = _job_dir(job_id)
    if not os.path.isdir(directory):
        raise RemoteError("REMOTE_NOT_FOUND", "没有这个作业：%s" % job_id)
    return job_state(directory)


def op_job_list(request, session):
    limit = opt_int(request, "limit", 100, 1, 500)
    if not os.path.isdir(JOBS_DIR):
        return {"jobs": []}
    rows = []
    for name in os.listdir(JOBS_DIR):
        directory = os.path.join(JOBS_DIR, name)
        if not os.path.isdir(directory):
            continue
        try:
            rows.append(job_state(directory))
        except OSError:
            continue
    rows.sort(key=lambda item: item.get("job_id") or "", reverse=True)
    return {"jobs": rows[:limit], "total": len(rows)}


def op_job_log(request, session):
    job_id = need_str(request, "job_id")
    directory = _job_dir(job_id)
    log_path = os.path.join(directory, "log")
    if not os.path.isfile(log_path):
        raise RemoteError("REMOTE_NOT_FOUND", "作业还没有日志：%s" % job_id)
    offset = opt_int(request, "offset", 0, 0)
    max_bytes = opt_int(request, "max_bytes", 65536, 1024, 1024 * 1024)
    size = os.path.getsize(log_path)
    with open(log_path, "rb") as handle:
        handle.seek(min(offset, size))
        data = handle.read(max_bytes)
    text = data.decode("utf-8", "replace")
    next_offset = min(offset, size) + len(data)
    state = job_state(directory)
    return {
        "job_id": job_id,
        "text": text,
        "offset": min(offset, size),
        "next_offset": next_offset,
        "total_bytes": size,
        "eof": next_offset >= size and state["state"] not in ("running",),
        "state": state["state"],
    }


def op_job_cancel(request, session):
    job_id = need_str(request, "job_id")
    directory = _job_dir(job_id)
    if not os.path.isdir(directory):
        raise RemoteError("REMOTE_NOT_FOUND", "没有这个作业：%s" % job_id)
    state = job_state(directory)
    if state["state"] not in ("running",):
        return dict(state, cancelled_now=False)
    with open(os.path.join(directory, "cancelled"), "a", encoding="utf-8") as handle:
        handle.write(now_iso() + "\n")
    pid = state.get("pid")
    signalled = False
    if isinstance(pid, int) and pid > 0:
        try:
            os.killpg(os.getpgid(pid), signal.SIGTERM)
            signalled = True
        except OSError:
            try:
                os.kill(pid, signal.SIGTERM)
                signalled = True
            except OSError:
                signalled = False
    return {"job_id": job_id, "cancelled_now": True, "signalled": signalled, "pid": pid}


# --------------------------------------------------------------------------- #
# hello / ping / resource
# --------------------------------------------------------------------------- #

def _which(command):
    path = shutil.which(command)
    return path


def _version_of(command, args):
    path = _which(command)
    if path is None:
        return None
    try:
        finished = subprocess.run(
            [path] + list(args), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            timeout=5, check=False,
        )
        text = finished.stdout.decode("utf-8", "replace").strip().splitlines()
        return text[0][:160] if text else path
    except Exception:
        return path


def _hardlink_works():
    probe = os.path.join(STATE_DIR, ".link-probe-%d" % os.getpid())
    try:
        with open(probe, "w") as handle:
            handle.write("x")
        os.link(probe, probe + ".2")
        os.unlink(probe + ".2")
        return True
    except OSError:
        return False
    finally:
        try:
            os.unlink(probe)
        except OSError:
            pass


def op_hello(request, session):
    ensure_state_dirs()
    runner_sha = None
    try:
        with open(os.path.abspath(__file__), "rb") as handle:
            runner_sha = hashlib.sha256(handle.read()).hexdigest()
    except OSError:
        pass
    return {
        "runner": RUNNER_VERSION,
        "protocol": PROTOCOL,
        "python": sys.version.split()[0],
        "platform": sys.platform,
        "hostname": os.uname().nodename if hasattr(os, "uname") else "",
        "home": HOME,
        "state_dir": STATE_DIR,
        "runner_path": os.path.abspath(__file__),
        "runner_sha256": runner_sha,
        "features": {
            "flock": True,
            "hardlink": _hardlink_works(),
            "sha256": True,
            "setsid": _which("setsid") is not None,
            "base64": _which("base64") is not None,
            "broker": BROKER_PROTOCOL,
            "rg": _version_of("rg", ["--version"]),
            "fd": _version_of("fd", ["--version"]),
            "git": _version_of("git", ["--version"]),
            "rsync": _version_of("rsync", ["--version"]),
            "grep": _which("grep") is not None,
            "find": _which("find") is not None,
        },
        "limits": {
            "max_request_bytes": MAX_REQUEST_BYTES,
            "max_write_bytes": MAX_WRITE_BYTES,
            "max_patch_bytes": MAX_PATCH_BYTES,
            "hash_max_bytes": HASH_MAX_BYTES,
            "snapshot_max_bytes": SNAPSHOT_MAX_BYTES,
            "lock_timeout_s": LOCK_TIMEOUT_SECONDS,
        },
    }


def op_ping(request, session):
    return {"pong": True, "runner": RUNNER_VERSION, "ts": now_iso()}


def op_resource(request, session):
    facts = {"ts": now_iso(), "hostname": os.uname().nodename}
    try:
        with open("/proc/loadavg", "r") as handle:
            load = handle.read().split()
        facts["loadavg"] = load[:3]
    except OSError:
        facts["loadavg"] = None
    try:
        memory = {}
        with open("/proc/meminfo", "r") as handle:
            for line in handle:
                key, value = line.split(":", 1)
                if key in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
                    memory[key] = int(value.strip().split()[0]) * 1024
        facts["memory"] = memory
    except (OSError, ValueError):
        facts["memory"] = None
    try:
        usage = shutil.disk_usage(HOME)
        facts["disk"] = {"total": usage.total, "used": usage.used, "free": usage.free, "path": HOME}
    except OSError:
        facts["disk"] = None
    facts["cpu_count"] = os.cpu_count()
    gpu = None
    executable = shutil.which("nvidia-smi")
    if executable is not None:
        try:
            finished = subprocess.run(
                [executable, "--query-gpu=index,memory.used,memory.total,utilization.gpu", "--format=csv,noheader"],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=6, check=False,
            )
            if finished.returncode == 0:
                gpu = [line.strip() for line in finished.stdout.decode("utf-8", "replace").splitlines() if line.strip()]
        except Exception:
            gpu = None
    facts["gpu"] = gpu
    return facts


# --------------------------------------------------------------------------- #
# detached job supervisor
# --------------------------------------------------------------------------- #

def job_exec(directory):
    """Supervise one detached job: run the command, write rc, forward signals."""
    ensure_state_dirs()
    os.makedirs(directory, mode=0o700, exist_ok=True)
    meta = _read_json(os.path.join(directory, "meta.json"))
    if not isinstance(meta, dict):
        _write_rc(directory, 96)
        return 0
    cwd = meta.get("cwd") or HOME
    env = dict(os.environ)
    env.update({str(key): str(value) for key, value in (meta.get("env") or {}).items()})
    shell = meta.get("shell") or "/bin/bash"
    command = meta.get("cmd") or ""
    conda = meta.get("conda")
    if isinstance(conda, str) and conda:
        command = (
            'if command -v conda >/dev/null 2>&1; then '
            'eval "$(conda shell.bash hook)" >/dev/null 2>&1 && conda activate %s >/dev/null 2>&1; fi\n%s'
            % (shlex.quote(conda), command)
        )
    state = {"proc": None, "terminate_at": None}

    def on_signal(_signum, _frame):
        # A signal handler only FORWARDS. Waiting or escalating inside it would
        # re-enter Popen.wait() while the main loop holds its waitpid lock,
        # which is exactly how a cancel turns into a multi-second stall.
        proc = state["proc"]
        if proc is None or proc.poll() is not None:
            return
        state["terminate_at"] = time.monotonic() + 5.0
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except OSError:
            pass

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    # A cancel that arrived before the supervisor existed is honoured without
    # ever running the command; the pid file is published only after the
    # handlers are in place, so a SIGTERM can never find an unprotected process.
    with open(os.path.join(directory, "pid"), "w", encoding="utf-8") as handle:
        handle.write(str(os.getpid()))
    if os.path.exists(os.path.join(directory, "cancelled")):
        _write_rc(directory, 143)
        return 0
    log = open(os.path.join(directory, "log"), "ab")
    rc = 97
    try:
        proc = subprocess.Popen(
            [shell, "-lc", command], cwd=cwd, env=env,
            stdin=subprocess.DEVNULL, stdout=log, stderr=log,
            start_new_session=True, close_fds=True,
        )
        state["proc"] = proc
        while True:
            rc = proc.poll()
            if rc is not None:
                break
            deadline = state["terminate_at"]
            if deadline is not None and time.monotonic() >= deadline:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except OSError:
                    pass
                state["terminate_at"] = None
            time.sleep(0.1)
    except (OSError, ValueError):
        rc = 97
    finally:
        log.close()
    if rc is None:
        rc = 143
    if rc < 0:
        rc = 128 - rc
    _write_rc(directory, rc)
    return 0


def _write_rc(directory, rc):
    tmp = os.path.join(directory, "rc.tmp")
    with open(tmp, "w", encoding="utf-8") as handle:
        handle.write(str(int(rc)))
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, os.path.join(directory, "rc"))


# --------------------------------------------------------------------------- #
# state retention
# --------------------------------------------------------------------------- #

PRUNE_INTERVAL = 3600.0
STATE_RETENTION = 7 * 24 * 3600
LOCK_RETENTION = 30 * 24 * 3600


def _job_pid_of(directory):
    try:
        with open(os.path.join(directory, "pid"), "r", encoding="utf-8") as handle:
            return int(handle.read().strip())
    except (OSError, ValueError):
        return None


def _prune_state():
    """Drop finished/abandoned state older than the retention window.

    Only files and finished job directories are touched; a live job, an active
    transfer part (recently modified), and a lock younger than 30 days stay.
    """
    now = time.time()
    cutoff = now - STATE_RETENTION
    for directory in (OPS_DIR, TRANSFER_DIR):
        try:
            names = os.listdir(directory)
        except OSError:
            continue
        for name in names:
            path = os.path.join(directory, name)
            try:
                if os.path.isfile(path) and os.path.getmtime(path) < cutoff:
                    os.unlink(path)
            except OSError:
                pass
    try:
        job_names = os.listdir(JOBS_DIR)
    except OSError:
        job_names = []
    for name in job_names:
        directory = os.path.join(JOBS_DIR, name)
        if not os.path.isdir(directory):
            continue
        try:
            rc_path = os.path.join(directory, "rc")
            if os.path.exists(rc_path):
                if os.path.getmtime(rc_path) < cutoff:
                    shutil.rmtree(directory, ignore_errors=True)
            elif not _pid_alive(_job_pid_of(directory)) and os.path.getmtime(directory) < cutoff:
                shutil.rmtree(directory, ignore_errors=True)
        except OSError:
            pass


def maybe_prune():
    stamp = os.path.join(STATE_DIR, ".last-prune")
    try:
        if time.time() - os.path.getmtime(stamp) < PRUNE_INTERVAL:
            return
    except OSError:
        pass
    _prune_state()
    try:
        with open(stamp, "w", encoding="utf-8") as handle:
            handle.write(str(int(time.time())))
    except OSError:
        pass


# --------------------------------------------------------------------------- #
# broker: the only resident process
#
# Charter (docs/QUEUE-v3.md §三): queueing/allocation, durable submission, and
# task status/log serving. It deliberately does NOT serve files, search, Git,
# transfer or LSP — those stay one-shot requests on the stateless runner, so a
# broken broker can only degrade queueing and async submission.
#
# Transport is a UNIX socket in ``~/.dsh/remote/run`` (0700 dir, 0600 socket).
# The client reaches it through ``broker-client`` running on the far side of an
# SSH channel; no TCP port is ever opened.
# --------------------------------------------------------------------------- #

def _broker_log(message):
    try:
        ensure_state_dirs()
        with open(BROKER_LOG, "a", encoding="utf-8") as handle:
            handle.write("%s %s\n" % (now_iso(), message))
    except OSError:
        pass


def _broker_rotate_log():
    try:
        if os.path.getsize(BROKER_LOG) < BROKER_LOG_MAX_BYTES:
            return
        backup = BROKER_LOG + ".1"
        try:
            os.unlink(backup)
        except OSError:
            pass
        os.replace(BROKER_LOG, backup)
    except OSError:
        pass


def _broker_write(conn, payload):
    conn.sendall((json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))


def _broker_read_line(conn, limit):
    """Read exactly one newline-terminated line, bounded by ``limit`` bytes."""
    chunks = []
    total = 0
    while True:
        try:
            data = conn.recv(65536)
        except socket.timeout:
            raise RemoteError("BROKER_BAD_REQUEST", "读取请求超时。")
        if not data:
            break
        total += len(data)
        if total > limit:
            raise RemoteError("BROKER_BAD_REQUEST", "请求超过 %d 字节。" % limit)
        chunks.append(data)
        if b"\n" in data:
            break
    line = b"".join(chunks).split(b"\n", 1)[0].strip()
    if not line:
        raise RemoteError("BROKER_BAD_REQUEST", "空请求。")
    return line


def _broker_read_request(conn):
    line = _broker_read_line(conn, MAX_REQUEST_BYTES)
    try:
        return json.loads(line.decode("utf-8", "replace"))
    except ValueError:
        raise RemoteError("BROKER_BAD_REQUEST", "请求不是合法 JSON。")


def _broker_peer_uid(conn):
    """Peer uid when the platform exposes it; None means "cannot tell"."""
    if not hasattr(socket, "SO_PEERCRED"):
        return None
    try:
        data = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        _pid, uid, _gid = struct.unpack("3i", data)
        return uid
    except (OSError, struct.error):
        return None


def _broker_pid():
    try:
        with open(BROKER_PID, "r", encoding="utf-8") as handle:
            return int(handle.read().strip())
    except (OSError, ValueError):
        return None


def _broker_pid_alive(pid):
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError as exc:
        return exc.errno == errno.EPERM


def _broker_pid_is_ours(pid):
    """Never signal a recycled pid: confirm the command line names this runner."""
    if not _broker_pid_alive(pid):
        return False
    try:
        if os.path.isdir("/proc"):
            with open("/proc/%d/cmdline" % pid, "rb") as handle:
                cmdline = handle.read().decode("utf-8", "replace")
            return "runner-v1.py" in cmdline and "broker" in cmdline
        finished = subprocess.run(
            ["ps", "-p", str(pid), "-o", "command="],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=5, check=False,
        )
        text = finished.stdout.decode("utf-8", "replace")
        return "runner-v1.py" in text and "broker" in text
    except Exception:  # noqa: BLE001 - a failed check must not authorize a signal
        return False


def _broker_call_direct(request, timeout=BROKER_CONNECT_TIMEOUT):
    """One request/response over the socket, used by ensure/doctor probes."""
    payload = (json.dumps(request, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    conn.settimeout(timeout)
    try:
        conn.connect(BROKER_SOCK)
        conn.sendall(payload)
        line = _broker_read_line(conn, BROKER_MAX_RESPONSE_BYTES)
        return json.loads(line.decode("utf-8", "replace"))
    except (OSError, RemoteError, ValueError):
        return None
    finally:
        try:
            conn.close()
        except OSError:
            pass


def _broker_gpu_facts():
    executable = shutil.which("nvidia-smi")
    if executable is None:
        return {"error": "nvidia-smi not found"}
    try:
        finished = subprocess.run(
            [executable, "-L"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=6, check=False,
        )
    except Exception as exc:  # noqa: BLE001 - doctor must never throw
        return {"error": "%s: %s" % (type(exc).__name__, exc)}
    if finished.returncode != 0:
        return {"error": "nvidia-smi exit %d" % finished.returncode}
    return [line.strip() for line in finished.stdout.decode("utf-8", "replace").splitlines() if line.strip()]


def _broker_doctor(state):
    try:
        disk_free_mb = int(shutil.disk_usage(BASE_DIR).free / (1024 * 1024))
    except OSError:
        disk_free_mb = None
    return {
        "python": sys.version.split()[0],
        "platform": sys.platform,
        "hostname": os.uname().nodename if hasattr(os, "uname") else "",
        "uid": os.getuid() if hasattr(os, "getuid") else None,
        "pid": os.getpid(),
        "flock": True,
        "gpu": _broker_gpu_facts(),
        "disk_free_mb": disk_free_mb,
        "run_dir": RUN_DIR,
        "state_dir": STATE_DIR,
        "socket": BROKER_SOCK,
        "uptime_s": int(time.time() - state["started"]),
        "requests": state["requests"],
        "queue": {
            "pending": len(_queue_read_bucket("pending")),
            "running": len(_queue_read_bucket("running")),
            "done": len(_queue_read_bucket("done")),
        },
    }


# --------------------------------------------------------------------------- #
# queue: policy, placement and task records
#
# All state is on disk (pending/running/done + reservations.json) and the broker
# is its only writer: every mutation happens under state["queue_lock"], so a
# concurrent status/cancel never observes a half-written record. A crash leaves
# at worst an unclaimed pending record (retried) or a claimed running record
# without started_at (moved back to pending by the next tick).
# --------------------------------------------------------------------------- #

DEFAULT_QUEUE_POLICY = {
    "max_cards": 0,
    "excluded_cards": [],
    "preferred_cards": [],
    "share_default": "deny",
    "shared_placement": "own_first",
    "max_shared_per_card": 2,
    "max_queue": 64,
    "scan_seconds": 10,
    "vram_margin_mb": 1024,
    "max_non_gpu": 0,
    "dedupe_seconds": 300,
    "task_retention_days": 7,
}

QUEUE_TERMINAL = ("succeeded", "failed", "cancelled")


def _clamp_int(value, default, minimum, maximum):
    try:
        number = int(value)
    except (TypeError, ValueError):
        number = default
    return max(minimum, min(maximum, number))


def _queue_policy_normalize(policy):
    source = dict(DEFAULT_QUEUE_POLICY)
    if isinstance(policy, dict):
        source.update({key: policy[key] for key in DEFAULT_QUEUE_POLICY if key in policy})
    excluded = source.get("excluded_cards")
    if isinstance(excluded, str):
        excluded = re.split(r"[,\s]+", excluded)
    if not isinstance(excluded, list):
        excluded = []
    tokens = []
    for token in excluded:
        text = str(token).strip().lower()
        if text and text not in tokens:
            tokens.append(text)
    preferred = source.get("preferred_cards")
    if isinstance(preferred, str):
        preferred = preferred.split(",")
    if not isinstance(preferred, list):
        preferred = []
    preferred_tokens = []
    for token in preferred:
        # Only commas split: a model name may contain spaces ("RTX 4090").
        text = str(token).strip().lower()
        if text and text not in preferred_tokens:
            preferred_tokens.append(text)
    placement = str(source.get("shared_placement") or "own_first").strip().lower()
    if placement in ("own", "own_first", "reuse"):
        placement = "own_first"
    elif placement in ("others", "busy", "busy_first", "consolidate"):
        placement = "busy_first"
    elif placement in ("spread", "even"):
        placement = "spread"
    else:
        placement = "own_first"
    return {
        "max_cards": _clamp_int(source.get("max_cards"), 0, 0, 64),
        "excluded_cards": tokens,
        "preferred_cards": preferred_tokens,
        "share_default": "allow" if str(source.get("share_default")).lower() == "allow" else "deny",
        "shared_placement": placement,
        "max_shared_per_card": _clamp_int(source.get("max_shared_per_card"), 2, 0, 64),
        "max_queue": _clamp_int(source.get("max_queue"), 64, 1, 1000),
        "scan_seconds": _clamp_int(source.get("scan_seconds"), 10, 2, 300),
        "vram_margin_mb": _clamp_int(source.get("vram_margin_mb"), 1024, 0, 65536),
        "max_non_gpu": _clamp_int(source.get("max_non_gpu"), 0, 0, 1000),
        "dedupe_seconds": _clamp_int(source.get("dedupe_seconds"), 300, 0, 86400),
        "task_retention_days": _clamp_int(source.get("task_retention_days"), 7, 1, 90),
    }


def _queue_policy():
    stored = None
    try:
        with open(QUEUE_POLICY_FILE, "r", encoding="utf-8") as handle:
            stored = json.load(handle)
    except (OSError, ValueError):
        stored = None
    return _queue_policy_normalize(stored)


def _queue_policy_save(policy):
    normalized = _queue_policy_normalize(policy)
    _write_json(QUEUE_POLICY_FILE, normalized)
    return normalized


def _queue_bucket_dir(bucket):
    if bucket == "pending":
        return QUEUE_PENDING_DIR
    if bucket == "running":
        return QUEUE_RUNNING_DIR
    return QUEUE_DONE_DIR


def _queue_task_path(bucket, task_id):
    return os.path.join(_queue_bucket_dir(bucket), task_id + ".json")


def _queue_read_bucket(bucket):
    directory = _queue_bucket_dir(bucket)
    rows = []
    try:
        names = sorted(os.listdir(directory))
    except OSError:
        return rows
    for name in names:
        if not name.endswith(".json"):
            continue
        try:
            with open(os.path.join(directory, name), "r", encoding="utf-8") as handle:
                row = json.load(handle)
        except (OSError, ValueError):
            continue
        if isinstance(row, dict) and isinstance(row.get("task_id"), str):
            rows.append(row)
    rows.sort(key=lambda row: (str(row.get("created") or ""), str(row.get("task_id"))))
    return rows


def _queue_read_task(task_id):
    for bucket in ("done", "running", "pending"):
        try:
            with open(_queue_task_path(bucket, task_id), "r", encoding="utf-8") as handle:
                row = json.load(handle)
        except (OSError, ValueError):
            continue
        if isinstance(row, dict):
            return bucket, row
    return None, None


def _queue_write_task(bucket, row):
    row["updated_at"] = now_iso()
    _write_json(_queue_task_path(bucket, row["task_id"]), row)
    return row


def _queue_positions():
    return {row["task_id"]: index + 1 for index, row in enumerate(_queue_read_bucket("pending"))}


def _queue_batch_ids(batch_id):
    ids = []
    for bucket in ("running", "pending", "done"):
        for row in _queue_read_bucket(bucket):
            if row.get("batch_id") == batch_id and row["task_id"] not in ids:
                ids.append(row["task_id"])
    return ids


def _queue_reservations():
    try:
        with open(QUEUE_RESERVATIONS_FILE, "r", encoding="utf-8") as handle:
            stored = json.load(handle)
    except (OSError, ValueError):
        stored = None
    tasks = stored.get("tasks") if isinstance(stored, dict) else None
    return tasks if isinstance(tasks, dict) else {}


def _queue_reservations_save(reservations):
    _write_json(QUEUE_RESERVATIONS_FILE, {"updated_at": now_iso(), "tasks": reservations})


def _queue_card_key(card):
    return str(card.get("uuid") or "#%s" % card.get("index"))


def _queue_card_excluded(card, tokens):
    index = str(card.get("index"))
    uuid = str(card.get("uuid") or "").lower()
    for token in tokens:
        if token == index:
            return True
        if uuid and (uuid == token or uuid.startswith(token)):
            return True
        if uuid.startswith("gpu-") and uuid[4:].startswith(token):
            return True
    return False


def _queue_name_key(text):
    """Normalize a model name for matching: lowercase, no spaces/hyphens."""
    lowered = str(text or "").lower()
    return re.sub(r"[\s_\-]+", "", lowered)


def _queue_card_preferred(card, tokens):
    """Soft preference match: index, uuid (prefix), or model-name substring.

    Model names reported by nvidia-smi carry spaces ("RTX 4090") while people
    type them without ("rtx4090"); both sides are normalized for the substring
    check so either spelling matches. A spaced token list item survives as one
    token (the policy splitter only splits on commas).
    """
    if not tokens:
        return False
    index = str(card.get("index"))
    uuid = str(card.get("uuid") or "").lower()
    name_key = _queue_name_key(card.get("name"))
    for token in tokens:
        raw = str(token).strip().lower()
        if not raw:
            continue
        if raw == index:
            return True
        if uuid and (uuid == raw or uuid.startswith(raw)):
            return True
        if uuid.startswith("gpu-") and uuid[4:].startswith(raw):
            return True
        key = _queue_name_key(raw)
        if len(key) >= 2 and name_key and key in name_key:
            return True
    return False


def _queue_snapshot():
    """Cards + compute-process counts, or an explicit reason they are unknown."""
    executable = shutil.which("nvidia-smi")
    if executable is None:
        return {"ok": False, "error": "服务器上没有 nvidia-smi", "cards": []}
    try:
        finished = subprocess.run(
            [executable, "--query-gpu=index,uuid,name,memory.total,memory.used,utilization.gpu",
             "--format=csv,noheader,nounits"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=8, check=False,
        )
    except Exception as exc:  # noqa: BLE001 - placement must be able to answer "unknown"
        return {"ok": False, "error": "%s: %s" % (type(exc).__name__, exc), "cards": []}
    if finished.returncode != 0:
        return {"ok": False, "error": "nvidia-smi 退出码 %d" % finished.returncode, "cards": []}
    cards = []
    for line in finished.stdout.decode("utf-8", "replace").splitlines():
        text = line.strip()
        if not text:
            continue
        parts = [part.strip() for part in text.split(",")]
        if len(parts) < 6:
            continue
        try:
            index = int(parts[0])
            total = int(float(parts[-3]))
            used = int(float(parts[-2]))
            util = int(float(parts[-1]))
        except (TypeError, ValueError):
            continue
        cards.append({
            "index": index,
            "uuid": parts[1],
            "name": ",".join(parts[2:-3]) or "gpu",
            "total_mb": total,
            "used_mb": used,
            "free_mb": max(0, total - used),
            "util": util,
            "processes": 0,
        })
    cards.sort(key=lambda card: card["index"])
    if not cards:
        return {"ok": False, "error": "没有枚举到显卡", "cards": []}
    by_uuid = {card["uuid"]: card for card in cards}
    try:
        proc = subprocess.run(
            [executable, "--query-compute-apps=gpu_uuid,pid,process_name,used_memory",
             "--format=csv,noheader,nounits"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=8, check=False,
        )
        if proc.returncode == 0:
            for line in proc.stdout.decode("utf-8", "replace").splitlines():
                parts = [part.strip() for part in line.strip().split(",")]
                if len(parts) < 4:
                    continue
                card = by_uuid.get(parts[0])
                if card is not None:
                    card["processes"] += 1
    except Exception:  # noqa: BLE001 - process enumeration is best effort
        pass
    return {"ok": True, "cards": cards}


def _queue_reserved_sets(reservations):
    keys = set()
    exclusive = set()
    for row in reservations.values():
        mode = str(row.get("mode") or "shared")
        for card in row.get("cards") or []:
            key = _queue_card_key(card)
            keys.add(key)
            if mode == "exclusive":
                exclusive.add(key)
    return keys, exclusive


def plan_placement(request, cards, reservations, policy):
    """Pure placement decision (unit-tested through the ``queue.plan`` op)."""
    policy = _queue_policy_normalize(policy)
    mode = str(request.get("mode") or policy["share_default"])
    mode = "allow" if mode == "allow" else "deny"
    count = _clamp_int(request.get("count"), 1, 1, 64)
    vram = max(0, _clamp_int(request.get("vram_mb"), 0, 0, 1000000))
    preferred = request.get("preferred")
    preferred = [int(value) for value in preferred if isinstance(value, (int, float))] if isinstance(preferred, list) else []
    tokens = policy["excluded_cards"]
    eligible = [card for card in (cards or []) if not _queue_card_excluded(card, tokens)]
    eligible.sort(key=lambda card: int(card.get("index") or 0))
    if not eligible:
        return {"ok": False, "fatal": True, "reason": "没有可用的卡（全部被排除或不可见）。"}
    if preferred:
        known = {int(card.get("index") or 0) for card in cards or []}
        excluded_indexes = {
            int(card.get("index") or 0)
            for card in cards or []
            if _queue_card_excluded(card, tokens)
        }
        impossible = [index for index in preferred if index not in known or index in excluded_indexes]
        if impossible:
            return {
                "ok": False, "fatal": True,
                "reason": "指定的卡不可用：%s。" % ", ".join(str(index) for index in impossible),
            }
        wanted = set(preferred)
        eligible = [card for card in eligible if int(card.get("index") or 0) in wanted]
        if not eligible:
            return {"ok": False, "fatal": True, "reason": "指定的卡不在候选里。"}
    held_keys, exclusive_keys = _queue_reserved_sets(reservations)
    budget = policy["max_cards"]
    held = len(held_keys)
    if mode == "deny":
        idle = [
            card for card in eligible
            if int(card.get("processes") or 0) == 0
            and int(card.get("util") or 0) == 0
            and _queue_card_key(card) not in held_keys
        ]
        policy_pref = [str(token).strip().lower() for token in (policy.get("preferred_cards") or []) if str(token).strip()]
        if policy_pref and not preferred:
            # Soft preference: preferred-model cards stay first among the idle
            # ones, but any fully idle card is still eligible.
            idle.sort(key=lambda card: (0 if _queue_card_preferred(card, policy_pref) else 1, int(card.get("index") or 0)))
        if len(idle) < count:
            return {"ok": False, "reason": "独占需要 %d 张完全空闲的卡，现在只有 %d 张。" % (count, len(idle))}
        if budget and held + count > budget:
            return {
                "ok": False,
                "reason": "本机已占用 %d 张卡，max_cards=%d，这单还要新增 %d 张。" % (held, budget, count),
            }
        return {"ok": True, "cards": idle[:count], **({"policy": {"placement": policy.get("shared_placement", "own_first"), "preferred_cards": policy_pref, "max_shared_per_card": policy.get("max_shared_per_card", 0)}} if policy_pref else {})}
    if vram <= 0:
        return {"ok": False, "reason": "共享模式需要 vram_mb。"}
    need = vram + policy["vram_margin_mb"]
    max_shared = policy.get("max_shared_per_card") or 0
    fits = [
        card for card in eligible
        if _queue_card_key(card) not in exclusive_keys and int(card.get("free_mb") or 0) >= need
    ]
    if len(fits) < count:
        return {
            "ok": False,
            "reason": "共享需要 %d 张剩余显存 ≥ %dMB 的卡，现在只有 %d 张。" % (count, need, len(fits)),
        }
    load = {}
    for row in reservations.values():
        for card in row.get("cards") or []:
            key = _queue_card_key(card)
            load[key] = load.get(key, 0) + 1
    if max_shared > 0:
        fit_keys = {_queue_card_key(card) for card in fits}
        shared_load = {}
        for row in reservations.values():
            if str(row.get("mode") or "shared") != "shared":
                continue
            for card in row.get("cards") or []:
                key = _queue_card_key(card)
                if key in fit_keys:
                    shared_load[key] = shared_load.get(key, 0) + 1
        under_cap = [card for card in fits if shared_load.get(_queue_card_key(card), 0) < max_shared]
        if len(under_cap) < count:
            return {
                "ok": False,
                "reason": "共享并发上限：每卡最多 %d 个本机共享任务，当前有 %d 张卡未满（需要 %d 张）。" % (
                    max_shared, len(under_cap), count
                ),
            }
        fits = under_cap
    placement = str(request.get("placement") or policy.get("shared_placement") or "own_first")
    if placement not in ("own_first", "busy_first", "spread"):
        placement = policy.get("shared_placement") or "own_first"
    pref = policy.get("preferred_cards") or []

    def _pref_rank(card):
        return 0 if (pref and _queue_card_preferred(card, pref)) else (1 if pref else 0)

    def _load_of(card):
        return load.get(_queue_card_key(card), 0)

    def _free_of(card):
        return int(card.get("free_mb") or 0)

    def _busy_of(card):
        return 1 if int(card.get("processes") or 0) > 0 else 0

    held_of = lambda card: _queue_card_key(card) in held_keys  # noqa: E731

    def _is_empty(card):
        """An idle card: no compute process and no reservation of ours on it."""
        return (
            int(card.get("processes") or 0) == 0
            and int(card.get("util") or 0) == 0
            and not held_of(card)
        )

    # 空卡永远是第一优先级: an idle card is tried before ANY card that already
    # carries work (ours or someone else's), as long as taking it does not
    # push this machine past `max_cards`. Only when no idle card can be used
    # (none fits, or the budget does not allow another new card) do the
    # selected placement strategy and preferred_cards decide among non-idle
    # cards. Within the idle tier, preferred_cards still rank first.
    empty_sorted = sorted(
        [card for card in fits if _is_empty(card)],
        key=lambda card: (_pref_rank(card), _load_of(card), -_free_of(card), int(card.get("index") or 0)),
    )
    rest = [card for card in fits if not _is_empty(card)]
    if placement == "own_first":
        # Non-idle fallback: reuse a card this machine already holds first,
        # otherwise the least-loaded non-idle card.
        held_sorted = sorted(
            [card for card in rest if held_of(card)],
            key=lambda card: (_pref_rank(card), _load_of(card), -_free_of(card), int(card.get("index") or 0)),
        )
        other_sorted = sorted(
            [card for card in rest if not held_of(card)],
            key=lambda card: (_pref_rank(card), _load_of(card), -_free_of(card), int(card.get("index") or 0)),
        )
        rest_sorted = held_sorted + other_sorted
    elif placement == "busy_first":
        rest_sorted = sorted(
            rest,
            key=lambda card: (
                _pref_rank(card),
                0 if int(card.get("processes") or 0) > 0 else 1,
                -_load_of(card),
                -_free_of(card),
                int(card.get("index") or 0),
            ),
        )
    else:  # spread
        rest_sorted = sorted(
            rest,
            key=lambda card: (
                _pref_rank(card),
                _load_of(card),
                _busy_of(card),
                -_free_of(card),
                int(card.get("index") or 0),
            ),
        )

    chosen = []
    new_cards = 0
    for card in empty_sorted + rest_sorted:
        if len(chosen) >= count:
            break
        cost = 0 if held_of(card) else 1
        if budget and (held + new_cards + cost) > budget:
            # Taking this card would exceed max_cards. Skip it: an idle card
            # under budget is still preferred over a non-idle card already
            # held (cost 0).
            continue
        chosen.append(card)
        new_cards += cost
    if len(chosen) < count:
        if budget and held + new_cards + 1 > budget:
            return {
                "ok": False,
                "reason": "本机已占用 %d 张卡，max_cards=%d，这单还要新增 %d 张。" % (
                    held, budget, max(0, count - new_cards)
                ),
            }
        return {
            "ok": False,
            "reason": "共享需要 %d 张可用卡，当前满足条件的只有 %d 张。" % (count, len(chosen)),
        }
    return {
        "ok": True,
        "cards": chosen,
        "policy": {
            "placement": placement,
            "preferred_cards": pref,
            "max_shared_per_card": max_shared,
            "empty_first": True,
        },
    }

def _queue_task_from_request(request, policy):
    task_id = request.get("task_id") or request.get("op_id") or ("t-%s" % os.urandom(6).hex())
    if not _op_id_valid(task_id):
        raise RemoteError("QUEUE_INVALID", "task_id 不合法（4-96 位 [A-Za-z0-9_.-]）。")
    command = need_str(request, "cmd")
    cwd = arg(request, "cwd")
    if cwd is not None and not isinstance(cwd, str):
        raise RemoteError("QUEUE_INVALID", "cwd 必须是字符串。")
    env = arg(request, "env") or {}
    if not isinstance(env, dict):
        raise RemoteError("QUEUE_INVALID", "env 必须是对象。")
    gpus = None
    raw = arg(request, "gpus")
    if isinstance(raw, dict):
        raw_mode = raw.get("mode")
        mode = "allow" if raw_mode == "allow" else "deny" if raw_mode == "deny" else policy["share_default"]
        preferred = raw.get("cards")
        placement = raw.get("placement")
        if placement not in ("own_first", "busy_first", "spread"):
            placement = None
        gpus = {
            "mode": mode,
            "count": _clamp_int(raw.get("count"), 1, 1, 64),
            "vram_mb": max(0, _clamp_int(raw.get("vram_mb"), 0, 0, 1000000)),
            "preferred": [int(value) for value in preferred if isinstance(value, (int, float))]
            if isinstance(preferred, list) else [],
            **({"placement": placement} if placement else {}),
        }
        if mode == "allow" and gpus["vram_mb"] <= 0:
            raise RemoteError("QUEUE_INVALID", "共享模式必须给 vram_mb。")
    batch_id = arg(request, "batch_id")
    if batch_id is not None and not isinstance(batch_id, str):
        raise RemoteError("QUEUE_INVALID", "batch_id 必须是字符串。")
    normalized_env = {str(key): str(value) for key, value in env.items()}
    key_material = "\0".join([
        str(arg(request, "session") or ""),
        command,
        str(cwd or ""),
        str(arg(request, "conda") or ""),
        json.dumps(normalized_env, sort_keys=True, ensure_ascii=False),
    ])
    return {
        "task_id": task_id,
        "batch_id": batch_id,
        "session": arg(request, "session"),
        "dedupe_key": hashlib.sha256(key_material.encode("utf-8", "replace")).hexdigest(),
        "created_ts": time.time(),
        "label": arg(request, "label") or command.split("\n")[0][:80],
        "cmd": command,
        "cwd": cwd,
        "env": normalized_env,
        "conda": arg(request, "conda") or None,
        "gpus": gpus,
        "provenance": arg(request, "provenance") if isinstance(arg(request, "provenance"), dict) else None,
        "state": "queued",
        "reason": None,
        "created": now_iso(),
        "updated_at": now_iso(),
    }


def _queue_is_terminal(state_name):
    return state_name in QUEUE_TERMINAL


def _queue_status(state, task_id):
    bucket, row = _queue_read_task(task_id)
    if row is None:
        raise RemoteError("QUEUE_TASK_NOT_FOUND", "没有这个任务：%s。" % task_id)
    result = dict(row)
    result["bucket"] = bucket
    if bucket == "pending":
        result["position"] = _queue_positions().get(task_id)
    if bucket == "running":
        job = job_state(os.path.join(JOBS_DIR, task_id))
        job_name = job.get("state")
        if _queue_is_terminal(job_name):
            result["state"] = job_name
            result["settled"] = False
        else:
            result["state"] = "running"
        result["job_state"] = job_name
        result["rc"] = job.get("rc")
        result["pid"] = job.get("pid") or result.get("pid")
        result["log_bytes"] = job.get("log_bytes", 0)
        result["alive"] = job.get("alive")
    return result


def _queue_wait(state, request):
    hold = request.get("hold_seconds")
    try:
        hold = float(hold if hold is not None else 30)
    except (TypeError, ValueError):
        hold = 30.0
    hold = max(0.5, min(90.0, hold))
    deadline = time.time() + hold
    task_ids = request.get("task_ids")
    batch_id = request.get("batch_id")
    if not isinstance(task_ids, list) and not isinstance(batch_id, str):
        raise RemoteError("QUEUE_INVALID", "task_ids 或 batch_id 至少给一个。")
    # `wake_on_growth`: return early when a non-terminal member's state or
    # log_bytes changes, so a coordinator can stream live output instead of
    # showing it only at the end of a held wait. Counts are compared against
    # the first pass; a real log append or state transition returns at once.
    wake_on_growth = request.get("wake_on_growth") is True
    growth_seen = {}
    while True:
        ids = [str(item) for item in task_ids] if isinstance(task_ids, list) else _queue_batch_ids(batch_id)
        statuses = []
        for task_id in ids:
            try:
                statuses.append(_queue_status(state, task_id))
            except RemoteError:
                continue
        terminal = bool(statuses) and all(_queue_is_terminal(row.get("state")) for row in statuses)
        grew = False
        if wake_on_growth:
            for row in statuses:
                if _queue_is_terminal(row.get("state")):
                    continue
                signature = (row.get("state"), row.get("log_bytes"))
                previous = growth_seen.get(row.get("task_id"))
                if previous is None:
                    growth_seen[row.get("task_id")] = signature
                elif previous != signature:
                    grew = True
                    growth_seen[row.get("task_id")] = signature
        if terminal or grew or time.time() >= deadline:
            return {
                "terminal": terminal,
                **({"grew": True} if grew else {}),
                "waited_s": round(min(hold, hold - max(0.0, deadline - time.time())), 1),
                "tasks": statuses,
            }
        time.sleep(0.5)


def _queue_note(state, task, reason):
    row = dict(task)
    row["reason"] = reason
    row["checked_at"] = now_iso()
    try:
        _queue_write_task("pending", row)
    except OSError:
        pass


def _queue_fail(state, task, reason):
    task_id = task["task_id"]
    row = dict(task)
    row.update({"state": "failed", "reason": reason, "finished_at": now_iso()})
    try:
        _queue_write_task("done", row)
    except OSError:
        pass
    for bucket in ("pending", "running"):
        try:
            os.unlink(_queue_task_path(bucket, task_id))
        except OSError:
            pass


def _queue_requeue_unstarted(state):
    """A claim without started_at never launched: put it back for placement."""
    for row in _queue_read_bucket("running"):
        if row.get("state") == "running" and row.get("started_at"):
            continue
        try:
            os.replace(
                _queue_task_path("running", row["task_id"]),
                _queue_task_path("pending", row["task_id"]),
            )
        except OSError:
            continue


def _queue_reap(state):
    reservations = _queue_reservations()
    changed = False
    for row in _queue_read_bucket("running"):
        task_id = row["task_id"]
        job = job_state(os.path.join(JOBS_DIR, task_id))
        if not _queue_is_terminal(job.get("state")):
            continue
        finished = dict(row)
        finished.update({
            "state": job["state"],
            "rc": job.get("rc"),
            "log_bytes": job.get("log_bytes", 0),
            "finished_at": now_iso(),
        })
        try:
            _queue_write_task("done", finished)
            os.unlink(_queue_task_path("running", task_id))
        except OSError:
            pass
        if task_id in reservations:
            reservations.pop(task_id, None)
            changed = True
    if changed:
        _queue_reservations_save(reservations)


def _queue_prune(policy):
    cutoff = time.time() - policy["task_retention_days"] * 86400
    try:
        names = os.listdir(QUEUE_DONE_DIR)
    except OSError:
        return
    for name in names:
        if not name.endswith(".json"):
            continue
        path = os.path.join(QUEUE_DONE_DIR, name)
        try:
            if os.path.getmtime(path) < cutoff:
                os.unlink(path)
        except OSError:
            continue


def _queue_launch(state, task, cards):
    """Claim a task (atomic rename) and start its detached job exactly once."""
    task_id = task["task_id"]
    pending_path = _queue_task_path("pending", task_id)
    running_path = _queue_task_path("running", task_id)
    os.replace(pending_path, running_path)
    mode = "exclusive" if (task.get("gpus") or {}).get("mode") == "deny" else "shared"
    env = dict(task.get("env") or {})
    if cards:
        env.setdefault("CUDA_VISIBLE_DEVICES", ",".join(str(card["index"]) for card in cards))
    row = dict(task)
    row.update({
        "state": "running",
        "reason": None,
        "started_at": now_iso(),
        "placement": {
            "mode": mode if cards else "none",
            "cards": [
                {
                    "index": card.get("index"),
                    "uuid": card.get("uuid"),
                    "name": card.get("name"),
                    "total_mb": card.get("total_mb"),
                }
                for card in (cards or [])
            ],
        },
    })
    _write_json(running_path, row)
    directory = os.path.join(JOBS_DIR, task_id)
    existing = job_state(directory) if os.path.isdir(directory) else {"state": "missing"}
    if existing.get("state") in ("running", "succeeded", "failed", "cancelled"):
        launched = {"pid": existing.get("pid")}
    else:
        launched = start_detached_job(
            task_id,
            task["cmd"],
            task.get("cwd") or HOME,
            env,
            task.get("conda"),
            task.get("label") or task_id,
            "/bin/bash",
            task.get("provenance"),
        )
    row["pid"] = launched.get("pid")
    _write_json(running_path, row)
    if cards:
        reservations = _queue_reservations()
        reservations[task_id] = {
            "mode": mode,
            "cards": [{"index": card.get("index"), "uuid": card.get("uuid")} for card in cards],
            "vram_mb": (task.get("gpus") or {}).get("vram_mb") or 0,
            "started_at": row["started_at"],
            "batch_id": task.get("batch_id"),
        }
        _queue_reservations_save(reservations)
    return row


def _queue_sample_usage(running):
    """Record per-task memory on the cards it holds (peak/avg over ticks)."""
    holders = [row for row in running if (row.get("placement") or {}).get("cards")]
    if not holders:
        return
    snapshot = _queue_snapshot()
    if snapshot.get("ok") is not True:
        return
    by_index = {int(card.get("index")): card for card in snapshot["cards"]}
    for row in holders:
        used = 0
        known = False
        for card in row["placement"]["cards"]:
            live = by_index.get(int(card.get("index", -1)))
            if live is None:
                continue
            used += int(live.get("used_mb") or 0)
            known = True
        if not known:
            continue
        usage = row.get("usage") or {}
        samples = int(usage.get("samples") or 0)
        peak = max(int(usage.get("peak_mb") or 0), used)
        avg = int((int(usage.get("avg_mb") or 0) * samples + used) / (samples + 1))
        row["usage"] = {
            "samples": samples + 1,
            "peak_mb": peak,
            "avg_mb": avg,
            "cards": row["placement"]["cards"],
        }
        _queue_write_task("running", row)


def _queue_tick(state):
    """One scheduler pass: reap, then start what placement allows."""
    if not state["tick_lock"].acquire(False):
        return {"skipped": True}
    try:
        with state["queue_lock"]:
            policy = _queue_policy()
            _queue_requeue_unstarted(state)
            _queue_reap(state)
            _queue_prune(policy)
            # Drop reservations whose task is no longer running (e.g. the task
            # record vanished or a crash left a stale entry). Without this a
            # leaked exclusive reservation keeps a physically idle card out of
            # placement forever; broker startup reconciles once, but leaks can
            # appear while running.
            try:
                _queue_reconcile_reservations()
            except Exception as exc:  # noqa: BLE001 - a bad reservation file must not stop dispatch
                _broker_log("reservation reconcile failed: %s: %s" % (type(exc).__name__, exc))
            pending = _queue_read_bucket("pending")
            running = _queue_read_bucket("running")
            _queue_sample_usage(running)
            started = 0
            non_gpu_running = len([row for row in running if not row.get("gpus")])
            for task in pending:
                if task.get("gpus"):
                    continue
                if policy["max_non_gpu"] and non_gpu_running >= policy["max_non_gpu"]:
                    break
                try:
                    _queue_launch(state, task, [])
                    non_gpu_running += 1
                    started += 1
                except Exception as exc:  # noqa: BLE001 - one bad task must not stall the queue
                    _queue_fail(state, task, "启动失败：%s: %s" % (type(exc).__name__, exc))
            snapshot = None
            for task in pending:
                if not task.get("gpus"):
                    continue
                if snapshot is None:
                    snapshot = _queue_snapshot()
                if snapshot.get("ok") is not True:
                    _queue_note(state, task, "GPU 不可用：%s" % snapshot.get("error"))
                    break
                plan = plan_placement(
                    task["gpus"], snapshot["cards"], _queue_reservations(), policy
                )
                if plan.get("ok") is True:
                    try:
                        _queue_launch(state, task, plan["cards"])
                        started += 1
                    except Exception as exc:  # noqa: BLE001
                        _queue_fail(state, task, "启动失败：%s: %s" % (type(exc).__name__, exc))
                    continue
                _queue_note(state, task, plan.get("reason"))
                if plan.get("fatal") is True:
                    _queue_fail(state, task, plan.get("reason"))
                    continue
                break
            return {
                "started": started,
                "pending": len(_queue_read_bucket("pending")),
                "running": len(_queue_read_bucket("running")),
            }
    finally:
        state["tick_lock"].release()


def _queue_loop(state):
    while not state["stop"].is_set():
        try:
            _queue_tick(state)
        except Exception as exc:  # noqa: BLE001 - the loop must survive any one pass
            _broker_log("queue tick failed: %s: %s" % (type(exc).__name__, exc))
        try:
            policy = _queue_policy()
        except Exception:  # noqa: BLE001
            policy = {"scan_seconds": 10}
        state["stop"].wait(max(2, policy["scan_seconds"]))


def _queue_reconcile_reservations():
    reservations = _queue_reservations()
    running = {row["task_id"]: row for row in _queue_read_bucket("running")}
    changed = False
    for task_id in list(reservations):
        if task_id not in running:
            reservations.pop(task_id, None)
            changed = True
    for task_id, row in running.items():
        if task_id in reservations:
            continue
        placement = row.get("placement") or {}
        cards = placement.get("cards") or []
        if not cards:
            continue
        reservations[task_id] = {
            "mode": placement.get("mode") or "shared",
            "cards": cards,
            "vram_mb": (row.get("gpus") or {}).get("vram_mb") or 0,
            "started_at": row.get("started_at"),
            "batch_id": row.get("batch_id"),
        }
        changed = True
    if changed:
        _queue_reservations_save(reservations)


def _queue_find_duplicate(task, policy):
    """Same session + command + cwd + conda inside the dedupe window."""
    seconds = policy["dedupe_seconds"]
    if seconds <= 0:
        return None
    cutoff = time.time() - seconds
    key = task.get("dedupe_key")
    if not key:
        return None
    for bucket in ("running", "pending", "done"):
        for row in _queue_read_bucket(bucket):
            if row.get("dedupe_key") != key:
                continue
            if (row.get("session") or None) != (task.get("session") or None):
                continue
            if row.get("state") in ("failed", "cancelled"):
                continue
            try:
                created = float(row.get("created_ts") or 0)
            except (TypeError, ValueError):
                continue
            if created < cutoff:
                continue
            return row
    return None


def _queue_submit(state, request):
    policy = _queue_policy()
    task = _queue_task_from_request(request, policy)
    existing_bucket, existing = _queue_read_task(task["task_id"])
    if existing is not None:
        return _queue_status(state, task["task_id"])
    # A batch is a deliberate set of submissions; identical commands inside it
    # are legal (e.g. the same script with different env), so only single
    # submissions take part in the accidental-duplicate window.
    if request.get("allow_duplicate") is not True and not task.get("batch_id"):
        duplicate = _queue_find_duplicate(task, policy)
        if duplicate is not None:
            result = _queue_status(state, duplicate["task_id"])
            result["deduped"] = True
            return result
    if len(_queue_read_bucket("pending")) + len(_queue_read_bucket("running")) >= policy["max_queue"]:
        raise RemoteError("QUEUE_FULL", "队列已满（%d）。" % policy["max_queue"])
    _queue_write_task("pending", task)
    _queue_tick(state)
    return _queue_status(state, task["task_id"])


def _queue_cancel(state, task_id):
    bucket, row = _queue_read_task(task_id)
    if row is None:
        raise RemoteError("QUEUE_TASK_NOT_FOUND", "没有这个任务：%s。" % task_id)
    if bucket == "done":
        return {"task_id": task_id, "cancelled": False, "state": row.get("state")}
    if bucket == "pending":
        try:
            os.unlink(_queue_task_path("pending", task_id))
        except OSError:
            pass
        row = dict(row)
        row.update({"state": "cancelled", "reason": "取消于启动前", "finished_at": now_iso()})
        _queue_write_task("done", row)
        return {"task_id": task_id, "cancelled": True, "was": "queued"}
    result = op_job_cancel({"job_id": task_id}, None)
    return {
        "task_id": task_id,
        "cancelled": result.get("signalled") is True,
        "was": "running",
        "signalled": result.get("signalled") is True,
        "pid": result.get("pid"),
    }


def _queue_log(state, request):
    """Read one queue task's remote job log (non-consuming; byte offset)."""
    task_id = need_str(request, "task_id")
    bucket, row = _queue_read_task(task_id)
    if row is None:
        raise RemoteError("QUEUE_TASK_NOT_FOUND", "没有这个任务：%s。" % task_id)
    if bucket == "pending":
        return {
            "task_id": task_id,
            "text": "",
            "offset": 0,
            "next_offset": 0,
            "total_bytes": 0,
            "eof": False,
            "state": "queued",
        }
    directory = os.path.join(JOBS_DIR, task_id)
    log_path = os.path.join(directory, "log")
    if not os.path.isfile(log_path):
        # A fresh task may not have created its log file yet.
        state_name = _queue_status(state, task_id).get("state", "unknown")
        return {
            "task_id": task_id,
            "text": "",
            "offset": 0,
            "next_offset": 0,
            "total_bytes": 0,
            "eof": _queue_is_terminal(state_name),
            "state": state_name,
        }
    offset = opt_int(request, "offset", 0, 0)
    max_bytes = opt_int(request, "max_bytes", 65536, 1024, 1024 * 1024)
    size = os.path.getsize(log_path)
    with open(log_path, "rb") as handle:
        handle.seek(min(offset, size))
        data = handle.read(max_bytes)
    text = data.decode("utf-8", "replace")
    next_offset = min(offset, size) + len(data)
    job = job_state(directory)
    return {
        "task_id": task_id,
        "text": text,
        "offset": min(offset, size),
        "next_offset": next_offset,
        "total_bytes": size,
        "eof": next_offset >= size and not _queue_is_terminal(job.get("state")),
        "state": job.get("state") or "running",
    }


def _queue_list(state, request):
    limit = _clamp_int(request.get("limit"), 100, 1, 500)
    rows = []
    for bucket in ("running", "pending", "done"):
        for row in _queue_read_bucket(bucket):
            item = dict(row)
            item["bucket"] = bucket
            rows.append(item)
    rows.sort(key=lambda row: str(row.get("created") or ""), reverse=True)
    return {"tasks": rows[:limit], "count": len(rows)}


def _queue_policy_set(state, policy):
    merged = _queue_policy()
    if isinstance(policy, dict):
        merged.update({key: policy[key] for key in DEFAULT_QUEUE_POLICY if key in policy})
    return {"policy": _queue_policy_save(merged)}


def _queue_plan_probe(state, request):
    policy = request.get("policy") if isinstance(request.get("policy"), dict) else _queue_policy()
    cards = request.get("cards") if isinstance(request.get("cards"), list) else []
    reservations = request.get("reservations") if isinstance(request.get("reservations"), dict) else {}
    placement = request.get("request") if isinstance(request.get("request"), dict) else {}
    return {"plan": plan_placement(placement, cards, reservations, policy)}


def _broker_handle(request, state):
    if not isinstance(request, dict):
        raise RemoteError("BROKER_BAD_REQUEST", "请求不是 JSON 对象。")
    protocol = request.get("protocol")
    if protocol != BROKER_PROTOCOL:
        raise RemoteError(
            "BROKER_PROTOCOL_MISMATCH",
            "broker 协议不符：请求 %r，broker %r。" % (protocol, BROKER_PROTOCOL),
        )
    if state.get("draining") is True:
        raise RemoteError("BROKER_DRAINING", "broker 正在退出，请重试。")
    op = request.get("op")
    with state["lock"]:
        state["requests"] += 1
    if op == "hello":
        return {
            "protocol": BROKER_PROTOCOL,
            "version": BROKER_VERSION,
            "pid": os.getpid(),
            "started_at": mtime_iso(state["started"]),
            "uid": os.getuid() if hasattr(os, "getuid") else None,
            "socket": BROKER_SOCK,
            "uptime_s": int(time.time() - state["started"]),
            "requests": state["requests"],
            # Capability flags: a client must not submit queue work to a broker
            # that does not advertise it. durable_submit turns on in P0-3.
            "capabilities": {"queue": True, "durable_submit": True, "queue_log": True, "queue_placement_v2": True},
        }
    if op == "ping":
        return {"pong": True, "pid": os.getpid()}
    if op == "doctor":
        return _broker_doctor(state)
    if op == "queue.submit":
        with state["queue_lock"]:
            return _queue_submit(state, request)
    if op == "queue.status":
        with state["queue_lock"]:
            return _queue_status(state, need_str(request, "task_id"))
    if op == "queue.wait":
        return _queue_wait(state, request)
    if op == "queue.log":
        with state["queue_lock"]:
            return _queue_log(state, request)
    if op == "queue.cancel":
        with state["queue_lock"]:
            return _queue_cancel(state, need_str(request, "task_id"))
    if op == "queue.list":
        with state["queue_lock"]:
            return _queue_list(state, request)
    if op == "queue.policy.get":
        return {"policy": _queue_policy()}
    if op == "queue.policy.set":
        with state["queue_lock"]:
            return _queue_policy_set(state, request.get("policy"))
    if op == "queue.tick":
        return _queue_tick(state)
    if op == "queue.plan":
        return _queue_plan_probe(state, request)
    if op == "drain":
        state["draining"] = True
        state["stop"].set()
        server = state.get("server")
        if server is not None:
            try:
                server.close()
            except OSError:
                pass
        return {"draining": True, "pid": os.getpid()}
    raise RemoteError("BROKER_UNSUPPORTED", "未知 broker 操作：%r" % (op,))


def _broker_connection(conn, state, active):
    with active["lock"]:
        active["count"] += 1
        active["idle"].clear()
    request_id = None
    try:
        conn.settimeout(BROKER_READ_TIMEOUT)
        uid = _broker_peer_uid(conn)
        if uid is not None and hasattr(os, "getuid") and uid != os.getuid():
            _broker_write(conn, {
                "ok": False, "protocol": BROKER_PROTOCOL,
                "code": "BROKER_UNAUTHORIZED", "message": "socket 只接受同 uid 连接。",
            })
            return
        request = _broker_read_request(conn)
        if isinstance(request, dict):
            request_id = request.get("id")
        result = _broker_handle(request, state)
        _broker_write(conn, {"ok": True, "protocol": BROKER_PROTOCOL, "id": request_id, "result": result})
    except RemoteError as exc:
        try:
            _broker_write(conn, {
                "ok": False, "protocol": BROKER_PROTOCOL, "id": request_id,
                "code": exc.code, "message": exc.message,
            })
        except OSError:
            pass
    except Exception as exc:  # noqa: BLE001 - the wire must always answer
        _broker_log("connection error: %s: %s" % (type(exc).__name__, exc))
        try:
            _broker_write(conn, {
                "ok": False, "protocol": BROKER_PROTOCOL, "id": request_id,
                "code": "BROKER_INTERNAL", "message": "%s: %s" % (type(exc).__name__, exc),
            })
        except OSError:
            pass
    finally:
        try:
            conn.close()
        except OSError:
            pass
        with active["lock"]:
            active["count"] -= 1
            if active["count"] <= 0:
                active["idle"].set()


def broker_serve():
    """Run the broker until SIGTERM/SIGINT, or until another instance owns it."""
    ensure_state_dirs()
    _broker_rotate_log()
    lock_fd = os.open(BROKER_LOCK, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        _broker_log("another broker holds the lock; exiting")
        os.close(lock_fd)
        return 0

    state = {
        "started": time.time(),
        "requests": 0,
        "draining": False,
        "stop": threading.Event(),
        "lock": threading.Lock(),
        "queue_lock": threading.RLock(),
        "tick_lock": threading.Lock(),
        "server": None,
    }
    active = {"count": 0, "lock": threading.Lock(), "idle": threading.Event()}
    active["idle"].set()

    try:
        os.unlink(BROKER_SOCK)
    except OSError:
        pass
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        server.bind(BROKER_SOCK)
        os.chmod(BROKER_SOCK, 0o600)
        server.listen(32)
        server.settimeout(0.5)
        state["server"] = server
        with open(BROKER_PID, "w", encoding="utf-8") as handle:
            handle.write(str(os.getpid()))
        _broker_log("broker started pid=%d protocol=%d" % (os.getpid(), BROKER_PROTOCOL))

        # Rebuild the reservation table from durable task records, then start
        # the scheduler loop. Both happen before the socket accepts work so a
        # submit never races an empty reservation table.
        try:
            _queue_reconcile_reservations()
        except Exception as exc:  # noqa: BLE001 - a corrupt record must not block startup
            _broker_log("reservation reconcile failed: %s: %s" % (type(exc).__name__, exc))
        threading.Thread(target=_queue_loop, args=(state,), daemon=True).start()

        def _stop(_signum, _frame):
            state["draining"] = True
            state["stop"].set()
            try:
                server.close()
            except OSError:
                pass

        signal.signal(signal.SIGTERM, _stop)
        signal.signal(signal.SIGINT, _stop)

        while not state["stop"].is_set():
            try:
                conn, _address = server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(
                target=_broker_connection, args=(conn, state, active), daemon=True
            ).start()
        # Drain: stop accepting here; in-flight requests get a bounded grace.
        try:
            server.close()
        except OSError:
            pass
        active["idle"].wait(BROKER_STOP_GRACE)
    finally:
        try:
            server.close()
        except OSError:
            pass
        for path in (BROKER_SOCK, BROKER_PID):
            try:
                os.unlink(path)
            except OSError:
                pass
        os.close(lock_fd)
        _broker_log("broker stopped pid=%d" % os.getpid())
    return 0


def _broker_ensure_lock(timeout=15.0):
    fd = os.open(BROKER_ENSURE_LOCK, os.O_CREAT | os.O_RDWR, 0o600)
    deadline = time.time() + timeout
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
        except OSError:
            if time.time() >= deadline:
                os.close(fd)
                return None
            time.sleep(0.1)


def _broker_ensure():
    """Reuse a matching broker, or restart one; returns a result dict."""
    ensure_state_dirs()
    _broker_rotate_log()
    lock_fd = _broker_ensure_lock()
    if lock_fd is None:
        return {"ok": False, "code": "BROKER_UNAVAILABLE", "message": "等待 broker ensure 锁超时。"}
    try:
        status = _broker_call_direct({"protocol": BROKER_PROTOCOL, "op": "hello"}, timeout=0.8)
        if (
            status is not None
            and status.get("ok") is True
            and (status.get("result") or {}).get("protocol") == BROKER_PROTOCOL
        ):
            return {"ok": True, "reused": True, "status": status.get("result") or {}}

        # A live pid that answers nothing (or the wrong protocol) is drained
        # before replacement. SIGTERM runs the broker's own drain path; only a
        # broker that ignores it for 3s is killed.
        pid = _broker_pid()
        if _broker_pid_is_ours(pid):
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass
            deadline = time.time() + 3.0
            while time.time() < deadline and _broker_pid_alive(pid):
                time.sleep(0.1)
            if _broker_pid_alive(pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass
                time.sleep(0.2)
        for path in (BROKER_SOCK, BROKER_PID):
            try:
                os.unlink(path)
            except OSError:
                pass

        log = open(BROKER_LOG, "ab")
        try:
            subprocess.Popen(
                [sys.executable, os.path.abspath(__file__), "broker"],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log,
                start_new_session=True, close_fds=True, cwd="/",
            )
        finally:
            log.close()

        deadline = time.time() + 6.0
        while time.time() < deadline:
            status = _broker_call_direct({"protocol": BROKER_PROTOCOL, "op": "hello"}, timeout=0.5)
            if status is not None and status.get("ok") is True:
                return {"ok": True, "reused": False, "status": status.get("result") or {}}
            time.sleep(0.1)
        return {"ok": False, "code": "BROKER_UNAVAILABLE", "message": "broker 启动后没有响应。"}
    finally:
        os.close(lock_fd)


def broker_ensure_command():
    ensured = _broker_ensure()
    if ensured.get("ok") is not True:
        respond({
            "ok": False, "protocol": BROKER_PROTOCOL,
            "code": ensured.get("code", "BROKER_UNAVAILABLE"),
            "message": ensured.get("message", "broker 不可用。"),
        })
        return 0
    respond({
        "ok": True, "protocol": BROKER_PROTOCOL,
        "result": {"reused": ensured.get("reused", False), **(ensured.get("status") or {})},
    })
    return 0


def broker_client_command():
    """Proxy one request line to the broker socket over the caller's SSH channel."""
    raw = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
    if len(raw) > MAX_REQUEST_BYTES:
        respond({"ok": False, "protocol": BROKER_PROTOCOL, "code": "BROKER_BAD_REQUEST", "message": "请求超过上限。"})
        return 0
    line = raw.strip()
    if not line:
        respond({"ok": False, "protocol": BROKER_PROTOCOL, "code": "BROKER_BAD_REQUEST", "message": "空请求。"})
        return 0
    try:
        request = json.loads(line.decode("utf-8", "replace"))
    except ValueError:
        respond({"ok": False, "protocol": BROKER_PROTOCOL, "code": "BROKER_BAD_REQUEST", "message": "请求不是合法 JSON。"})
        return 0
    request_id = request.get("id") if isinstance(request, dict) else None
    conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    conn.settimeout(BROKER_CONNECT_TIMEOUT)
    try:
        conn.connect(BROKER_SOCK)
        # A queue.wait reply can take up to 90s; the client-side read must
        # outlast the broker's own hold cap.
        conn.settimeout(BROKER_CLIENT_READ_TIMEOUT)
        conn.sendall(line + b"\n")
        response_line = _broker_read_line(conn, BROKER_MAX_RESPONSE_BYTES)
    except (OSError, RemoteError) as exc:
        respond({
            "ok": False, "protocol": BROKER_PROTOCOL, "id": request_id,
            "code": "BROKER_DOWN", "message": "broker 不可达：%s" % exc,
        })
        return 0
    finally:
        try:
            conn.close()
        except OSError:
            pass
    try:
        response = json.loads(response_line.decode("utf-8", "replace"))
    except ValueError:
        respond({
            "ok": False, "protocol": BROKER_PROTOCOL, "id": request_id,
            "code": "BROKER_INTERNAL", "message": "broker 响应不是合法 JSON。",
        })
        return 0
    respond(response)
    return 0


def broker_doctor_command():
    ensured = _broker_ensure()
    if ensured.get("ok") is not True:
        respond({
            "ok": False, "protocol": BROKER_PROTOCOL,
            "code": ensured.get("code", "BROKER_UNAVAILABLE"),
            "message": ensured.get("message", "broker 不可用。"),
        })
        return 0
    status = _broker_call_direct({"protocol": BROKER_PROTOCOL, "op": "doctor"}, timeout=15.0)
    if status is None or status.get("ok") is not True:
        respond({
            "ok": False, "protocol": BROKER_PROTOCOL,
            "code": "BROKER_INTERNAL", "message": "broker doctor 没有响应。",
        })
        return 0
    respond({
        "ok": True, "protocol": BROKER_PROTOCOL,
        "result": {"reused": ensured.get("reused", False), **(status.get("result") or {})},
    })
    return 0


# --------------------------------------------------------------------------- #
# dispatch
# --------------------------------------------------------------------------- #

OPS = {
    "hello": op_hello,
    "ping": op_ping,
    "resource": op_resource,
    "fs.stat": op_fs_stat,
    "fs.hash": op_fs_hash,
    "fs.read": op_fs_read,
    "fs.write": op_fs_write,
    "fs.edit": op_fs_edit,
    "fs.mkdir": op_fs_mkdir,
    "fs.delete": op_fs_delete,
    "fs.copy": op_fs_copy,
    "fs.move": op_fs_move,
    "fs.restore": op_fs_restore,
    "fs.patch": op_fs_patch,
    "search.grep": op_search_grep,
    "search.glob": op_search_glob,
    "fs.list": op_fs_list,
    "git": op_git,
    "lsp": op_lsp,
    "transfer": op_transfer,
    "provenance": op_provenance,
    "job.start": op_job_start,
    "job.retry": op_job_retry,
    "job.status": op_job_status,
    "job.list": op_job_list,
    "job.log": op_job_log,
    "job.cancel": op_job_cancel,
}

NO_SCOPE_OPS = {
    "hello", "ping", "resource",
    "job.start", "job.retry", "job.status", "job.list", "job.log", "job.cancel",
}


def handle(request):
    global SESSION
    ensure_state_dirs()
    maybe_prune()
    if not isinstance(request, dict):
        raise RemoteError("REMOTE_PROTOCOL_MISMATCH", "请求不是 JSON 对象。")
    protocol = request.get("protocol")
    if protocol != PROTOCOL:
        raise RemoteError("REMOTE_PROTOCOL_MISMATCH", "协议版本不符：请求 %r，runner %r。" % (protocol, PROTOCOL))
    op = request.get("op")
    handler = OPS.get(op)
    if handler is None:
        raise RemoteError("REMOTE_UNSUPPORTED", "未知操作：%r" % (op,))
    SESSION = None if op in NO_SCOPE_OPS else Session(request)
    return handler(request, SESSION)


def respond(payload):
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def main(argv):
    if len(argv) >= 2 and argv[1] == "request":
        request = None
        op_id = None
        try:
            raw = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
            if len(raw) > MAX_REQUEST_BYTES:
                respond({"ok": False, "protocol": PROTOCOL, "end": True, "op_id": op_id,
                         "code": "REMOTE_TOO_LARGE", "message": "请求超过 %d 字节。" % MAX_REQUEST_BYTES})
                return 2
            request = json.loads(raw.decode("utf-8", "replace").strip() or "{}")
            if isinstance(request, dict):
                op_id = request.get("op_id")
            result = handle(request)
            respond({"ok": True, "protocol": PROTOCOL, "end": True, "op_id": op_id, "result": result})
            return 0
        except RemoteError as exc:
            respond({"ok": False, "protocol": PROTOCOL, "end": True, "op_id": op_id,
                     "code": exc.code, "message": exc.message, "detail": exc.detail})
            return 0
        except Exception as exc:  # noqa: BLE001 - the wire must always answer
            respond({"ok": False, "protocol": PROTOCOL, "end": True, "op_id": op_id,
                     "code": "REMOTE_INTERNAL", "message": "%s: %s" % (type(exc).__name__, exc)})
            return 0
    if len(argv) >= 2 and argv[1] == "job-exec" and len(argv) >= 3:
        return job_exec(argv[2])
    if len(argv) >= 2 and argv[1] == "broker":
        return broker_serve()
    if len(argv) >= 2 and argv[1] == "broker-ensure":
        return broker_ensure_command()
    if len(argv) >= 2 and argv[1] == "broker-client":
        return broker_client_command()
    if len(argv) >= 2 and argv[1] == "broker-doctor":
        return broker_doctor_command()
    if len(argv) >= 2 and argv[1] == "version":
        print(json.dumps({"runner": RUNNER_VERSION, "protocol": PROTOCOL, "broker": BROKER_PROTOCOL}))
        return 0
    sys.stderr.write(
        "usage: runner-v1.py request | job-exec <dir> | broker | broker-ensure | broker-client | broker-doctor | version\n"
    )
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
