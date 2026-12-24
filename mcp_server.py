from __future__ import annotations

import asyncio
import contextlib
import hashlib
import io
import json
import logging
import os
import secrets
import shutil
import time
import traceback
import tempfile
from starlette.concurrency import run_in_threadpool
from pathlib import Path
from urllib.request import urlopen, Request as URLRequest
from urllib.parse import urlparse

from mcp.server.fastmcp import FastMCP, Context
from mcp.server.transport_security import TransportSecuritySettings
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse, Response
from pdf2zh import translate_stream
from pdf2zh.doclayout import ModelInstance


logger = logging.getLogger("pdf2zh.mcp")

FILES_DIR = Path("/home/revc/programs/pdf2zh/pdf2zh_mcp_files")
FILES_DIR = Path(os.getenv("PDF2ZH_MCP_FILES_DIR", "/data/mcp")).expanduser().resolve()
UPLOAD_DIR = FILES_DIR / ".tempfiles"
JOBS_DIR = FILES_DIR / ".jobs"

# Fallback public host advertised when the server binds to a wildcard address.
PUBLIC_BASE_URL = os.getenv("PDF2ZH_PUBLIC_BASE_URL", "").strip().rstrip("/")
DEFAULT_PUBLIC_HOST = os.getenv("PDF2ZH_PUBLIC_HOST", "127.0.0.1")

_upload_tokens: dict[str, dict] = {}
UPLOAD_TOKEN_EXPIRY_SECONDS = 60 * 2
MAX_UPLOAD_SIZE_MB = int(os.getenv("PDF2ZH_MAX_UPLOAD_SIZE_MB", "100"))

_download_tokens: dict[str, dict] = {}
DOWNLOAD_TOKEN_EXPIRY_SECONDS = 60 * 60 * 24
# Refresh links when they are within this many seconds of expiring.
LINK_REFRESH_MARGIN_SECONDS = 60 * 60

# How long job artefacts (all versions) are kept on the server.
JOB_RETENTION_SECONDS = 60 * 60 * 24 * 7

# Translations are heavy; run them one at a time. Keeping this at 1 also makes
# the global stdout redirection inside the worker thread safe.
MAX_CONCURRENT_JOBS = 1

# job_id -> job record (also persisted to JOBS_DIR/<job_id>/job.json)
_jobs: dict[str, dict] = {}
# run_id -> running asyncio.Task, kept so tasks are not garbage collected
_job_tasks: dict[str, asyncio.Task] = {}
_jobs_loaded = False


# --------------------------------------------------------------------------- #
# Job model
#
# A job (deterministic per input + params) owns a list of *runs*. Each run is
# one translation attempt with its own version number and its own output files
# (`<name>-v<N>-mono.pdf` / `<name>-v<N>-dual.pdf`). Successful runs keep their
# files and download tokens forever (until the job is deleted / expires), so a
# re-run never invalidates previously handed out links.
# --------------------------------------------------------------------------- #
def _job_dir(job_id: str) -> Path:
    return JOBS_DIR / job_id


def _runs(job: dict) -> list[dict]:
    return job.setdefault("runs", [])


def _latest_run(job: dict) -> dict | None:
    runs = job.get("runs") or []
    return runs[-1] if runs else None


def _latest_success(job: dict) -> dict | None:
    for run in reversed(job.get("runs") or []):
        if run.get("status") == "succeeded" and run.get("outputs"):
            return run
    return None


def _find_version(job: dict, version: int) -> dict | None:
    for run in job.get("runs") or []:
        if run.get("version") == version:
            return run
    return None


def _persist_job(job: dict) -> None:
    job["updated_at"] = time.time()
    directory = _job_dir(job["job_id"])
    directory.mkdir(parents=True, exist_ok=True)
    tmp = directory / "job.json.tmp"
    tmp.write_text(
        json.dumps(job, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    tmp.replace(directory / "job.json")


def _register_download_token(token: str, path: str, expires_at: float) -> None:
    _download_tokens[token] = {"path": path, "expires_at": expires_at}


def _drop_run_tokens(run: dict) -> None:
    for out in (run.get("outputs") or {}).values():
        if out and out.get("token"):
            _download_tokens.pop(out["token"], None)


def _drop_job_tokens(job: dict) -> None:
    for run in job.get("runs") or []:
        _drop_run_tokens(run)


def _refresh_links(job: dict) -> bool:
    """Revive tokens whose link expired while the file is still on disk.

    Old links keep working (same token) and get a fresh expiry, so a long-lived
    job never "loses" a link just because 24h passed, as long as its files are
    still retained.
    """
    now = time.time()
    changed = False
    for run in job.get("runs") or []:
        for out in (run.get("outputs") or {}).values():
            if not out:
                continue
            path = out.get("path")
            if not path or not os.path.isfile(path):
                continue
            expires_at = out.get("expires_at", 0)
            if expires_at > now + LINK_REFRESH_MARGIN_SECONDS:
                continue
            token = out.get("token") or secrets.token_urlsafe(32)
            new_expiry = now + DOWNLOAD_TOKEN_EXPIRY_SECONDS
            out["token"] = token
            out["expires_at"] = new_expiry
            _register_download_token(token, path, new_expiry)
            changed = True
    return changed


# --------------------------------------------------------------------------- #
# Persistence / migration / cleanup
# --------------------------------------------------------------------------- #
def _migrate_job(job: dict) -> None:
    """Upgrade job records written by older versions of this server."""
    if "runs" not in job:
        runs: list[dict] = []
        outputs = job.pop("outputs", {}) or {}
        if job.get("status") == "succeeded" and outputs:
            runs.append(
                {
                    "run_id": secrets.token_urlsafe(8),
                    "version": 1,
                    "status": "succeeded",
                    "started_at": job.get("created_at", time.time()),
                    "finished_at": job.get("updated_at", time.time()),
                    "error": None,
                    "outputs": outputs,
                }
            )
            job["next_version"] = 2
        else:
            job["next_version"] = 1
        job["runs"] = runs
    job.setdefault("next_version", (max((r.get("version", 0) for r in job["runs"]), default=0) + 1))
    if job.get("source") == "upload":
        job.setdefault("source_upload", job.get("pdf_filename"))


def _load_jobs() -> None:
    """Restore job records and download tokens after a server restart."""
    global _jobs_loaded
    if _jobs_loaded:
        return
    _jobs_loaded = True

    if not JOBS_DIR.is_dir():
        return

    for job_file in JOBS_DIR.glob("*/job.json"):
        try:
            job = json.loads(job_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            logger.warning("Could not load job file %s", job_file)
            continue

        _migrate_job(job)

        # A queued/running run cannot survive a restart, mark it interrupted.
        for run in job.get("runs") or []:
            if run.get("status") in ("queued", "running"):
                run["status"] = "failed"
                run["error"] = "Interrupted by server restart; please re-run."
                run["finished_at"] = time.time()
        latest = _latest_run(job)
        if latest and latest.get("status") == "failed":
            job["status"] = "failed"
            job["error"] = latest.get("error")
        _persist_job(job)

        _jobs[job["job_id"]] = job

        # Restore download tokens for every version whose files still exist.
        for run in job.get("runs") or []:
            for out in (run.get("outputs") or {}).values():
                if not out:
                    continue
                if out.get("expires_at", 0) > time.time() and os.path.isfile(
                    out.get("path", "")
                ):
                    _register_download_token(
                        out["token"], out["path"], out["expires_at"]
                    )


def _cleanup_old_files() -> None:
    """Best-effort removal of stale job directories, tokens and uploads."""
    now = time.time()

    # Expired download tokens.
    for token, entry in list(_download_tokens.items()):
        if entry.get("expires_at", 0) <= now:
            _download_tokens.pop(token, None)

    if JOBS_DIR.is_dir():
        for directory in JOBS_DIR.iterdir():
            if not directory.is_dir():
                continue
            try:
                job_file = directory / "job.json"
                job = None
                if job_file.is_file():
                    try:
                        job = json.loads(job_file.read_text(encoding="utf-8"))
                        _migrate_job(job)
                    except (OSError, ValueError):
                        job = None

                if job is None:
                    # Unknown/orphan directory: fall back to file mtime.
                    if now - directory.stat().st_mtime > JOB_RETENTION_SECONDS:
                        shutil.rmtree(directory, ignore_errors=True)
                        _jobs.pop(directory.name, None)
                    continue

                latest = _latest_run(job)
                # Never remove a job with a queued/running run.
                if latest and latest.get("status") in ("queued", "running"):
                    continue

                # Retention is based on when the last run finished, not on file
                # mtime, so link rejuvenation does not keep stale jobs forever.
                moments = [
                    run.get("finished_at") or run.get("started_at") or 0
                    for run in job.get("runs") or []
                ]
                last_activity = max(moments, default=job.get("created_at", 0))
                if now - last_activity > JOB_RETENTION_SECONDS:
                    _drop_job_tokens(job)
                    shutil.rmtree(directory, ignore_errors=True)
                    _jobs.pop(directory.name, None)
            except OSError:
                pass


def _cleanup_uploads(older_than_seconds: float) -> list[str]:
    """Delete upload temp files older than the given age. Returns names."""
    removed: list[str] = []
    if not UPLOAD_DIR.is_dir():
        return removed
    now = time.time()
    for f in UPLOAD_DIR.iterdir():
        try:
            if f.is_file() and now - f.stat().st_mtime > older_than_seconds:
                f.unlink()
                removed.append(f.name)
        except OSError:
            pass
    return removed


def _hash_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            h.update(chunk)
    return h.hexdigest()


def _make_job_id(
    fingerprint: str, lang_in: str, lang_out: str, service: str
) -> str:
    """Deterministic id so that retrying the same request reuses the same job."""
    raw = f"{fingerprint}|{lang_in}|{lang_out}|{service}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def _download_pdf(url: str) -> bytes:
    req = URLRequest(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8,zh;q=0.7",
            "Accept-Encoding": "identity",
            "Connection": "keep-alive",
        },
    )
    with urlopen(req, timeout=120) as resp:
        content_type = resp.headers.get("Content-Type", "")
        if "application/pdf" not in content_type and not url.lower().endswith(
            ".pdf"
        ):
            logger.warning("Unexpected Content-Type %s for %s", content_type, url)
        return resp.read()


def _jobs_using_upload(filename: str) -> list[dict]:
    return [
        job
        for job in _jobs.values()
        if job.get("source") == "upload" and job.get("source_upload") == filename
    ]


# --------------------------------------------------------------------------- #
# URL helpers
# --------------------------------------------------------------------------- #
def _base_url_from_ctx(ctx: Context) -> str:
    if PUBLIC_BASE_URL:
        return PUBLIC_BASE_URL

    host = ctx.fastmcp.settings.host
    if host in ("0.0.0.0", "::", ""):
        host = DEFAULT_PUBLIC_HOST
    port = ctx.fastmcp.settings.port
    return f"http://{host}:{port}" if port else f"http://{host}"


def _base_url_from_request(request: Request) -> str:
    if PUBLIC_BASE_URL:
        return PUBLIC_BASE_URL
    host = request.url.hostname or "127.0.0.1"
    if host in ("0.0.0.0", "::"):
        host = DEFAULT_PUBLIC_HOST
    scheme = request.url.scheme
    port = request.url.port
    netloc = host if port is None else f"{host}:{port}"
    return f"{scheme}://{netloc}"


# --------------------------------------------------------------------------- #
# Result formatting
# --------------------------------------------------------------------------- #
def _format_duration(seconds: float) -> str:
    seconds = int(max(0, seconds))
    if seconds < 60:
        return f"{seconds}s"
    minutes, seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m{seconds:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m"


def _run_downloads(run: dict, base_url: str | None) -> list[str]:
    labels = {"mono": "translation-only pdf", "dual": "bilingual pdf"}
    lines = []
    for kind in ("mono", "dual"):
        out = (run.get("outputs") or {}).get(kind)
        if not out:
            continue
        target = (
            f"{base_url}/download/{out['token']}" if base_url else out["path"]
        )
        lines.append(f"  {labels[kind]}: {target}")
    return lines


def _format_job_result(
    job: dict,
    base_url: str | None = None,
    version: int | None = None,
    include_history: bool = True,
) -> str:
    runs = job.get("runs") or []
    latest = _latest_run(job)
    status = latest["status"] if latest else "unknown"

    lines = [
        "=========== pdf2zh translation job ===========",
        f"job_id : {job['job_id']}",
        f"status : {status}" + (f" (run v{latest['version']})" if latest else ""),
        f"file   : {job.get('pdf_filename')}",
        f"lang   : {job.get('lang_in')} -> {job.get('lang_out')}",
        f"service: {job.get('service')}",
    ]

    if latest and latest.get("status") == "running":
        lines.append(
            f"elapsed: {_format_duration(time.time() - latest.get('started_at', time.time()))}"
        )

    # Pick which run to show as "the result".
    if version is not None:
        result_run = _find_version(job, version)
        if result_run is None:
            lines.append(f"result : no such version v{version}.")
            return "\n".join(lines)
    else:
        result_run = _latest_success(job)

    # Explain when the newest run is not the one providing the links.
    if result_run is not None and latest is not None and latest is not result_run:
        if latest.get("status") in ("queued", "running"):
            lines.append(
                f"note   : run v{latest['version']} is still in progress; links "
                f"below are from the previous successful version "
                f"v{result_run['version']} and remain valid."
            )
        elif latest.get("status") == "failed":
            lines.append(
                f"note   : run v{latest['version']} failed ({latest.get('error')}); "
                f"links below are from the previous successful version "
                f"v{result_run['version']} and remain valid."
            )

    if result_run is not None and result_run.get("outputs"):
        lines.append(f"result (v{result_run['version']}):")
        lines.extend(_run_downloads(result_run, base_url))
        expires_at = (result_run.get("outputs", {}).get("mono") or {}).get(
            "expires_at"
        )
        if expires_at:
            lines.append(
                f"  link expires in: {_format_duration(expires_at - time.time())}"
            )
    elif status in ("queued", "running"):
        lines.append(
            "result : not ready yet. Call `get_translation_status` with this "
            "job_id (optionally with wait_seconds) to retrieve it later."
        )
    elif status == "failed":
        lines.append(f"error  : {job.get('error')}")

    if include_history and len(runs) > 1:
        lines.append("history (all retained versions):")
        for run in runs:
            if run.get("status") == "succeeded" and run.get("outputs"):
                lines.append(f"  v{run['version']} (succeeded):")
                lines.extend("  " + line for line in _run_downloads(run, base_url))
            else:
                note = run.get("error") or run.get("status")
                lines.append(f"  v{run['version']} ({run.get('status')}): {note}")

    return "\n".join(lines)


def _format_job_list(jobs: list[dict]) -> str:
    if not jobs:
        return "No translation jobs found."
    lines = ["=========== recent pdf2zh jobs ==========="]
    for job in jobs:
        latest = _latest_run(job)
        n_success = sum(
            1 for r in job.get("runs") or [] if r.get("status") == "succeeded"
        )
        lines.append(
            f"- {job['job_id']}  [{job.get('status')}]  "
            f"{job.get('pdf_filename')} ({job.get('lang_in')} -> "
            f"{job.get('lang_out')}, {job.get('service')})  "
            f"versions={n_success}"
            + (f"  latest=v{latest['version']}" if latest else "")
        )
    lines.append("")
    lines.append("Use `get_translation_status <job_id>` for details and links.")
    return "\n".join(lines)


def _run_to_json(run: dict, base_url: str | None) -> dict:
    outputs = run.get("outputs") or {}
    return {
        "version": run.get("version"),
        "status": run.get("status"),
        "error": run.get("error"),
        "started_at": run.get("started_at"),
        "finished_at": run.get("finished_at"),
        "downloads": {
            kind: (
                f"{base_url}/download/{out['token']}" if base_url else out["path"]
            )
            for kind, out in outputs.items()
            if out
        },
        "expires_at": (outputs.get("mono") or {}).get("expires_at"),
    }


def _job_to_json(job: dict, base_url: str | None = None) -> dict:
    """Machine readable view, used by the HTTP routes."""
    latest = _latest_run(job)
    success = _latest_success(job)
    return {
        "job_id": job["job_id"],
        "status": job.get("status"),
        "pdf_filename": job.get("pdf_filename"),
        "lang_in": job.get("lang_in"),
        "lang_out": job.get("lang_out"),
        "service": job.get("service"),
        "error": job.get("error"),
        "created_at": job.get("created_at"),
        "updated_at": job.get("updated_at"),
        "source": job.get("source"),
        "source_upload": job.get("source_upload"),
        "in_progress": bool(latest and latest.get("status") in ("queued", "running")),
        "latest_version": latest.get("version") if latest else None,
        # Downloads always point at the newest *successful* run, so a failed or
        # in-progress re-run never makes the job appear result-less.
        "result_version": success.get("version") if success else None,
        "downloads": _run_to_json(success, base_url)["downloads"] if success else {},
        "versions": [_run_to_json(run, base_url) for run in job.get("runs") or []],
    }


def _format_uploads() -> str:
    if not UPLOAD_DIR.is_dir():
        return "No uploaded files."
    files = [f for f in UPLOAD_DIR.iterdir() if f.is_file()]
    if not files:
        return "No uploaded files."
    now = time.time()
    lines = ["=========== uploaded files ==========="]
    for f in sorted(files, key=lambda p: p.stat().st_mtime, reverse=True):
        stat = f.stat()
        users = ", ".join(j["job_id"] for j in _jobs_using_upload(f.name))
        lines.append(
            f"- {f.name}  {stat.st_size / 1024 / 1024:.2f} MB  "
            f"age={_format_duration(now - stat.st_mtime)}"
            + (f"  used_by=[{users}]" if users else "")
        )
    return "\n".join(lines)


def create_mcp_app(server_mode: str = "stdio") -> FastMCP:
    mcp = FastMCP(
        "pdf2zh",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False,
        ),
    )

    job_semaphore = asyncio.Semaphore(MAX_CONCURRENT_JOBS)

    _load_jobs()
    with contextlib.suppress(Exception):
        _cleanup_old_files()

    # ------------------------------------------------------------------ #
    # Background worker
    # ------------------------------------------------------------------ #
    async def _run_translation_job(job_id: str, run_id: str) -> None:
        job = _jobs.get(job_id)
        if job is None:
            return
        run = next((r for r in job.get("runs") or [] if r["run_id"] == run_id), None)
        if run is None:
            return

        async with job_semaphore:
            run["status"] = "running"
            run["started_at"] = time.time()
            job["status"] = "running"
            _persist_job(job)
            try:
                if job.get("source") == "url":
                    pdf_bytes = await asyncio.to_thread(
                        _download_pdf, job["pdf_link"]
                    )
                    (Path(job["job_dir"]) / job["pdf_filename"]).write_bytes(
                        pdf_bytes
                    )
                else:
                    pdf_bytes = await asyncio.to_thread(
                        Path(job["source_path"]).read_bytes
                    )

                def _run() -> tuple[bytes, bytes]:
                    with contextlib.redirect_stdout(io.StringIO()):
                        return translate_stream(
                            pdf_bytes,
                            lang_in=job["lang_in"],
                            lang_out=job["lang_out"],
                            service=job["service"],
                            model=ModelInstance.value,
                            thread=4,
                        )

                doc_mono_bytes, doc_dual_bytes = await asyncio.to_thread(_run)

                # Versioned file names: a new run never overwrites old outputs.
                out_dir = Path(job["job_dir"])
                out_dir.mkdir(parents=True, exist_ok=True)
                base = os.path.splitext(job["pdf_filename"])[0]
                version = run["version"]
                mono_path = out_dir / f"{base}-v{version}-mono.pdf"
                dual_path = out_dir / f"{base}-v{version}-dual.pdf"
                mono_path.write_bytes(doc_mono_bytes)
                dual_path.write_bytes(doc_dual_bytes)

                expires_at = time.time() + DOWNLOAD_TOKEN_EXPIRY_SECONDS
                mono_token = secrets.token_urlsafe(32)
                dual_token = secrets.token_urlsafe(32)
                _register_download_token(mono_token, str(mono_path), expires_at)
                _register_download_token(dual_token, str(dual_path), expires_at)

                run["outputs"] = {
                    "mono": {
                        "path": str(mono_path),
                        "token": mono_token,
                        "expires_at": expires_at,
                    },
                    "dual": {
                        "path": str(dual_path),
                        "token": dual_token,
                        "expires_at": expires_at,
                    },
                }
                run["status"] = "succeeded"
                run["error"] = None
                run["finished_at"] = time.time()
                job["status"] = "succeeded"
                job["error"] = None
                logger.info("Job %s run %s (v%s) finished", job_id, run_id, version)
            except Exception as exc:  # noqa: BLE001 - report any failure to client
                run["status"] = "failed"
                run["error"] = f"{type(exc).__name__}: {exc}"
                run["finished_at"] = time.time()
                job["status"] = "failed"
                job["error"] = run["error"]
                # NOTE: previous successful versions and their links are kept.
                logger.exception("Job %s run %s failed", job_id, run_id)
            finally:
                _persist_job(job)
                _job_tasks.pop(run_id, None)

    def _submit(job: dict, run: dict) -> asyncio.Task:
        task = asyncio.create_task(
            _run_translation_job(job["job_id"], run["run_id"])
        )
        _job_tasks[run["run_id"]] = task
        return task

    def _start_run(job: dict) -> dict:
        version = job.get("next_version", 1)
        job["next_version"] = version + 1
        run = {
            "run_id": secrets.token_urlsafe(8),
            "version": version,
            "status": "queued",
            "started_at": time.time(),
            "finished_at": None,
            "error": None,
            "outputs": {},
        }
        _runs(job).append(run)
        job["status"] = "queued"
        job["error"] = None
        _persist_job(job)
        return run

    # ------------------------------------------------------------------ #
    # Upload / download HTTP routes
    # ------------------------------------------------------------------ #
    @mcp.tool()
    async def get_upload_url(
        filename: str,
        ctx: Context,
        expiry_seconds: int = 120,
    ) -> str:
        """
        Generate a temporary URL that you can use to upload a file.
        The returned URL accepts POST requests with the raw file bytes as the
        binary request body. The link expires after expiry_seconds (default 120s
        = 2 minutes, maximum 600s = 10 minutes).

        Use this tool to upload the PDF file to the MCP server **before** you use
        the `translate_pdf` tool to translate the PDF file, so that `translate_pdf`
        tool can read the PDF file on the MCP server.

        The uploaded file is **not consumed** by `translate_pdf`: it is copied
        into the translation job, so the same uploaded file can be reused to
        retry or submit additional translation jobs. Use `list_uploads` /
        `delete_upload` to manage uploaded files.

        Args:
            `filename`: Name under which the uploaded file will be saved.
            `expiry_seconds`: Seconds until the upload link expires
                            (default 120, max 600).
        """
        transport = server_mode
        if transport == "stdio":
            return (
                "Upload URL is only available in SSE or HTTP transport mode.\n"
                "The server is currently running in stdio mode."
            )

        filename = Path(filename).name
        if not filename:
            raise ValueError("Invalid filename")

        expiry_seconds = max(1, min(expiry_seconds, 600))
        token = secrets.token_urlsafe(32)
        _upload_tokens[token] = {
            "filename": filename,
            "expires_at": time.time() + expiry_seconds,
        }

        base_url = _base_url_from_ctx(ctx)
        upload_url = f"{base_url}/upload/{token}"

        return (
            f"Upload link ready (expires in {expiry_seconds}s):\n\n"
            f"    {upload_url}\n\n"
            f"You can use this command to send the PDF file:\n\n"
            f"    `curl -X POST --data-binary \"@{filename}\" {upload_url}`\n\n"
            f"Note: The `@` symbol should be followed by the path to the file on your (the client's) system."
        )

    @mcp.custom_route("/upload/{token}", methods=["POST"])
    async def handle_upload(request: Request) -> JSONResponse:
        token = request.path_params.get("token", "")
        entry = _upload_tokens.pop(token, None)
        if entry is None:
            return JSONResponse({"error": "Invalid or expired token"}, status_code=404)
        if time.time() > entry["expires_at"]:
            return JSONResponse({"error": "Token has expired"}, status_code=410)

        max_bytes = MAX_UPLOAD_SIZE_MB * 1024 * 1024

        # 提前检查请求声明的文件大小
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                declared_size = int(content_length)
                if declared_size < 0:
                    raise ValueError
            except ValueError:
                return JSONResponse(
                    {"error": "Invalid Content-Length"},
                    status_code=400,
                )

            if declared_size > max_bytes:
                return JSONResponse(
                    {"error": f"File too large, max {MAX_UPLOAD_SIZE_MB} MB"},
                    status_code=413,
                )

        UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
        dest = UPLOAD_DIR / entry["filename"]

        total_size = 0
        tmp_path = None

        try:
            # 创建临时文件，避免上传中断产生不完整的 PDF
            with tempfile.NamedTemporaryFile(
                dir=FILES_DIR,
                prefix=".upload-",
                suffix=".part",
                delete=False,
            ) as tmp:
                tmp_path = Path(tmp.name)

                # 流式接收，分块写入磁盘
                async for chunk in request.stream():
                    if not chunk:
                        continue

                    total_size += len(chunk)

                    # 再次检查实际接收的文件大小
                    if total_size > max_bytes:
                        return JSONResponse(
                            {"error": f"File too large, max {MAX_UPLOAD_SIZE_MB} MB"},
                            status_code=413,
                        )

                    await run_in_threadpool(tmp.write, chunk)

            if total_size == 0:
                return JSONResponse(
                    {"error": "Empty file"},
                    status_code=400,
                )

            # 上传完成后，原子替换为正式文件
            os.replace(tmp_path, dest)
            tmp_path = None

            return JSONResponse({
                "ok": True,
                "saved_as": entry["filename"],
                "size": total_size,
                "note": "This file is retained and can be reused by translate_pdf.",
            })

        finally:
            # 上传失败、中断或超过大小限制时清理临时文件
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)


    @mcp.custom_route("/download/{token}", methods=["GET"])
    async def handle_download(request: Request) -> Response:
        token = request.path_params.get("token", "")
        entry = _download_tokens.get(token)
        if entry is None:
            return JSONResponse({"error": "Invalid or expired token"}, status_code=404)
        if time.time() > entry["expires_at"]:
            # Keep the entry so a status refresh can revive the same link.
            return JSONResponse({"error": "Token has expired"}, status_code=410)

        filepath = entry["path"]
        if not os.path.isfile(filepath):
            return JSONResponse({"error": "File not found"}, status_code=404)

        filename = os.path.basename(filepath)
        return FileResponse(filepath, filename=filename, media_type="application/pdf")

    @mcp.custom_route("/status/{job_id}", methods=["GET"])
    async def handle_job_status(request: Request) -> JSONResponse:
        """HTTP fallback for clients that lost the MCP job_id response."""
        job_id = request.path_params.get("job_id", "")
        job = _jobs.get(job_id)
        if job is None:
            return JSONResponse({"error": "Unknown job_id"}, status_code=404)
        if _refresh_links(job):
            _persist_job(job)
        return JSONResponse(_job_to_json(job, _base_url_from_request(request)))

    @mcp.custom_route("/jobs", methods=["GET"])
    async def handle_job_list(request: Request) -> JSONResponse:
        base_url = _base_url_from_request(request)
        jobs = sorted(_jobs.values(), key=lambda j: j.get("created_at", 0), reverse=True)
        return JSONResponse({
            "jobs": [_job_to_json(job, base_url) for job in jobs[:50]],
        })

    # ------------------------------------------------------------------ #
    # MCP tools
    # ------------------------------------------------------------------ #
    @mcp.tool()
    async def translate_pdf(
        pdf_filename: str,
        lang_in: str,
        lang_out: str,
        ctx: Context,
        pdf_link: str = None,
        service: str = "deepseek",
        wait_seconds: int = 0,
        force: bool = False,
    ) -> str:
        """
        Start translating a PDF file and **return immediately** with a `job_id`.

        Translation is a long running task, so this tool submits a background
        job instead of blocking until it finishes. Use the returned `job_id`
        with `get_translation_status` to poll for progress and to obtain the
        download links. This means the download links can still be retrieved
        even if the client stops waiting.

        Re-running never destroys previous results. Each run gets its own
        version (`v1`, `v2`, ...) and its own output files and links. If a
        re-run is requested with `force=True`, the previous successful version
        and its download links stay valid, both while the new run is in progress
        and if the new run fails. `get_translation_status` always returns the
        newest *successful* version's links, plus the version history.

        The uploaded source file is copied, not consumed, so it can be reused.
        Submitting the same file with the same language pair and service is
        idempotent: the existing job_id is returned instead of starting a
        duplicate job (pass `force=True` to add a new version).

        Outputs per version: a translation-only PDF and a bilingual PDF.

        Note: If you are a remote client and the PDF file you need to translate is
        local to your machine, first use the `get_upload_url` tool to upload the
        PDF file, then call this tool with its `pdf_filename`.

        Args:
            `pdf_filename`: The file name of input pdf.
            `lang_in`: The translate from language, should be like google translate lang_code,
                       can be 'auto' if you can't determine input language.
            `lang_out`: The translate to language, should be like google translate lang_code.
            `pdf_link`: The link of input pdf (if using an online pdf)
                      (default None).
            `service`: The translate service
                     (default deepseek).
            `wait_seconds`: Optionally block up to this many seconds waiting for
                          completion before returning (default 0 = return
                          immediately).
            `force`: Add a new version/run even if an identical job already
                   finished (default False).
        """
        if wait_seconds:
            wait_seconds = max(0, min(int(wait_seconds), 600))

        pdf_filename = Path(pdf_filename).name
        if not pdf_filename:
            raise ValueError("Invalid filename")

        # -------------------------------------------------------------- #
        # Resolve the input source and compute a deterministic fingerprint.
        # -------------------------------------------------------------- #
        if pdf_link:
            pdf_link = pdf_link.strip()
            parsed = urlparse(pdf_link)
            if parsed.scheme not in ("http", "https"):
                raise ValueError(f"Unsupported URL scheme: {parsed.scheme}")
            source = "url"
            source_path = None
            source_upload = None
            fingerprint = hashlib.sha256(pdf_link.encode("utf-8")).hexdigest()
        else:
            upload_path = UPLOAD_DIR / pdf_filename
            if not upload_path.is_file():
                raise FileNotFoundError(
                    f"No uploaded file named {pdf_filename!r}. Use `get_upload_url` "
                    f"to upload it first, or pass `pdf_link`."
                )
            source = "upload"
            source_path = str(upload_path)
            source_upload = pdf_filename
            fingerprint = _hash_file(upload_path)

        job_id = _make_job_id(fingerprint, lang_in, lang_out, service)
        base_url = None if server_mode == "stdio" else _base_url_from_ctx(ctx)

        existing = _jobs.get(job_id)
        if existing is not None:
            latest = _latest_run(existing)
            # Always refresh/register links before answering.
            if _refresh_links(existing):
                _persist_job(existing)

            if latest is not None and latest.get("status") in ("queued", "running"):
                return (
                    _format_job_result(existing, base_url)
                    + "\n\nThis identical translation is already in progress; "
                    "not starting a duplicate run."
                )

            if not force:
                if latest is not None and latest.get("status") == "succeeded":
                    return (
                        _format_job_result(existing, base_url)
                        + "\n\nThis identical translation already exists; "
                        "returning the existing job. Pass `force=True` to add a "
                        "new version."
                    )
                if (
                    latest is not None
                    and latest.get("status") == "failed"
                    and _latest_success(existing) is not None
                ):
                    return (
                        _format_job_result(existing, base_url)
                        + "\n\nThe latest run failed, but a previous successful "
                        "version is still available above (its links stay valid). "
                        "Pass `force=True` to retry."
                    )

            # Refresh the source fields so a re-run uses the current upload/link.
            existing.update(
                {
                    "pdf_filename": pdf_filename,
                    "lang_in": lang_in,
                    "lang_out": lang_out,
                    "service": service,
                    "source": source,
                    "source_path": source_path,
                    "source_upload": source_upload,
                    "pdf_link": pdf_link,
                    "fingerprint": fingerprint,
                }
            )
            run = _start_run(existing)
            task = _submit(existing, run)
            if wait_seconds:
                try:
                    await asyncio.wait_for(asyncio.shield(task), timeout=wait_seconds)
                except asyncio.TimeoutError:
                    pass
            return _format_job_result(existing, base_url)

        # -------------------------------------------------------------- #
        # Brand new job.
        # -------------------------------------------------------------- #
        job_dir = _job_dir(job_id)
        job_dir.mkdir(parents=True, exist_ok=True)
        now = time.time()
        job = {
            "job_id": job_id,
            "status": "queued",
            "created_at": now,
            "updated_at": now,
            "pdf_filename": pdf_filename,
            "lang_in": lang_in,
            "lang_out": lang_out,
            "service": service,
            "source": source,
            "source_path": source_path,
            "source_upload": source_upload,
            "pdf_link": pdf_link,
            "fingerprint": fingerprint,
            "job_dir": str(job_dir),
            "error": None,
            "next_version": 1,
            "runs": [],
        }
        _jobs[job_id] = job
        run = _start_run(job)
        task = _submit(job, run)

        if wait_seconds:
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=wait_seconds)
            except asyncio.TimeoutError:
                pass

        return _format_job_result(job, base_url)

    @mcp.tool()
    async def get_translation_status(
        job_id: str,
        ctx: Context,
        wait_seconds: int = 0,
        version: int = None,
        include_history: bool = True,
    ) -> str:
        """
        Query the status of a translation started by `translate_pdf`, get the
        download links, and see the version history.

        By default it returns the newest **successful** version's links, so a
        job always has usable results even while a newer re-run is in progress
        or after a re-run failed. Pass `version` to fetch links for a specific
        historical version. Links are revived/refreshed automatically while the
        output files are still retained.

        Use this after `translate_pdf` returned a `job_id` but no result yet, or
        to recover a job whose original response was lost (for example because a
        client timed out). You can also use `list_translations` to discover
        recent job_ids.

        Args:
            `job_id`: The job id returned by `translate_pdf`.
            `wait_seconds`: Optionally block up to this many seconds, polling
                          until the latest run finishes (default 0 = return the
                          current status immediately).
            `version`: Show links/status for a specific version instead of the
                     newest successful one (default None).
            `include_history`: Include the per-version history (default True).
        """
        job = _jobs.get(job_id)
        if job is None:
            return (
                f"Unknown job_id: {job_id}\n\n"
                "Use `list_translations` to see recent jobs."
            )

        base_url = None if server_mode == "stdio" else _base_url_from_ctx(ctx)

        if wait_seconds:
            wait_seconds = max(0, min(int(wait_seconds), 600))
            deadline = time.time() + wait_seconds
            while job.get("status") in ("queued", "running") and time.time() < deadline:
                await asyncio.sleep(min(2.0, max(0.05, deadline - time.time())))

        if _refresh_links(job):
            _persist_job(job)

        return _format_job_result(
            job, base_url, version=version, include_history=include_history
        )

    @mcp.tool()
    async def list_translations(ctx: Context, limit: int = 10) -> str:
        """
        List recent translation jobs.

        Useful as a recovery entry point when the original `translate_pdf`
        response (and therefore the job_id) was lost because a client stopped
        waiting. Pick the matching job and call `get_translation_status` with its
        job_id to retrieve the download links.

        Args:
            `limit`: Maximum number of jobs to return (default 10, max 50).
        """
        limit = max(1, min(int(limit), 50))
        jobs = sorted(
            _jobs.values(), key=lambda j: j.get("created_at", 0), reverse=True
        )[:limit]
        return _format_job_list(jobs)

    @mcp.tool()
    async def list_uploads(ctx: Context) -> str:
        """
        List PDF files currently stored in the server's upload directory,
        including their size, age and the jobs that reference them.

        Uploaded files are kept after translation (so jobs can be re-run), so use
        this together with `delete_upload` / `cleanup_uploads` to manage disk
        usage.
        """
        return _format_uploads()

    @mcp.tool()
    async def delete_upload(filename: str, ctx: Context) -> str:
        """
        Delete a single uploaded source file from the server.

        Refused while a job currently using it is running. Existing finished
        jobs keep their results; only future re-runs of those jobs would need the
        file to be uploaded again.

        Args:
            `filename`: The uploaded file name (as shown by `list_uploads`).
        """
        filename = Path(filename).name
        if not filename:
            return "Invalid filename."
        path = UPLOAD_DIR / filename
        if not path.is_file():
            return f"No uploaded file named {filename!r}."

        for job in _jobs_using_upload(filename):
            latest = _latest_run(job)
            if latest and latest.get("status") in ("queued", "running"):
                return (
                    f"Refusing to delete {filename!r}: it is in use by running "
                    f"job {job['job_id']}."
                )
        path.unlink()
        return f"Deleted uploaded file {filename!r}."

    @mcp.tool()
    async def cleanup_uploads(ctx: Context, older_than_seconds: int = 86400) -> str:
        """
        Delete uploaded source files older than the given age.

        Args:
            `older_than_seconds`: Age threshold in seconds (default 86400 = 1
                                day, minimum 60).
        """
        older_than_seconds = max(60, int(older_than_seconds))
        removed = _cleanup_uploads(older_than_seconds)
        if not removed:
            return "No uploaded files matched the cleanup threshold."
        return "Deleted uploaded files:\n" + "\n".join(f"- {n}" for n in removed)

    @mcp.tool()
    async def delete_translation(
        job_id: str,
        ctx: Context,
        delete_upload: bool = False,
    ) -> str:
        """
        Delete a translation job, all of its versions and their stored files.

        This invalidates all download links for the job.

        Args:
            `job_id`: The job id returned by `translate_pdf` / `list_translations`.
            `delete_upload`: Also delete the uploaded source file, if this job
                           used one and no other running job needs it
                           (default False).
        """
        job = _jobs.get(job_id)
        if job is None:
            return f"Unknown job_id: {job_id}"
        if job.get("status") == "running":
            return f"Job {job_id} is still running; cannot delete it yet."

        _drop_job_tokens(job)
        shutil.rmtree(_job_dir(job_id), ignore_errors=True)
        _jobs.pop(job_id, None)

        extra = ""
        upload = job.get("source_upload")
        if delete_upload and upload:
            still_used = any(
                j["job_id"] != job_id for j in _jobs_using_upload(upload)
            )
            if still_used:
                extra = (
                    f" Uploaded file {upload!r} was kept because another job "
                    f"references it."
                )
            else:
                with contextlib.suppress(OSError):
                    (UPLOAD_DIR / upload).unlink()
                extra = f" Also deleted uploaded file {upload!r}."

        return f"Deleted job {job_id} and all its versions.{extra}"

    return mcp


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run MCP PDF2ZH server")
    parser.add_argument(
        "--transport",
        type=str,
        default="stdio",
        choices=["stdio", "sse", "http"],
        help="Transport protocol",
    )
    parser.add_argument(
        "--host", type=str, default="127.0.0.1", help="Host to bind"
    )
    parser.add_argument(
        "--port", type=int, default=3003, help="Port to bind"
    )

    args = parser.parse_args()

    host = args.host
    port = args.port
    transport = args.transport

    mcp = create_mcp_app(transport)

    if transport == "stdio":
        mcp.run(transport="stdio")
    elif transport == "sse":
        mcp.settings.host = host
        mcp.settings.port = port
        mcp.run(transport="sse")
    elif transport == "http":
        mcp.settings.host = host
        mcp.settings.port = port
        mcp.run(transport="streamable-http")
    else:
        raise ValueError(f"不支持 {transport} 模式，可用模式有：`stdio`, `sse`, `http`")
