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
from pathlib import Path
from urllib.request import urlopen, Request as URLRequest
from urllib.error import URLError
from urllib.parse import urlparse

from mcp.server.fastmcp import FastMCP, Context
from mcp.server.transport_security import TransportSecuritySettings
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse, Response
from pdf2zh import translate_stream
from pdf2zh.doclayout import ModelInstance


logger = logging.getLogger("pdf2zh.mcp")

FILES_DIR = Path("/home/revc/programs/pdf2zh/pdf2zh_mcp_files")
UPLOAD_DIR = Path("/home/revc/programs/pdf2zh/pdf2zh_mcp_files/.tempfiles")
JOBS_DIR = FILES_DIR / ".jobs"

# Fallback public host advertised when the server binds to a wildcard address.
DEFAULT_PUBLIC_HOST = "39.105.106.202"

_upload_tokens: dict[str, dict] = {}
UPLOAD_TOKEN_EXPIRY_SECONDS = 60 * 2
MAX_UPLOAD_SIZE_MB = 100

_download_tokens: dict[str, dict] = {}
DOWNLOAD_TOKEN_EXPIRY_SECONDS = 60 * 60 * 24

# How long finished job artefacts (and their files) are kept on the server.
JOB_RETENTION_SECONDS = 60 * 60 * 24 * 7

# Translations are heavy; run them one at a time. Keeping this at 1 also makes
# the global stdout redirection inside the worker thread safe.
MAX_CONCURRENT_JOBS = 1

# job_id -> job record (also persisted to JOBS_DIR/<job_id>/job.json)
_jobs: dict[str, dict] = {}
# job_id -> running asyncio.Task, kept so tasks are not garbage collected
_job_tasks: dict[str, asyncio.Task] = {}
_jobs_loaded = False


# --------------------------------------------------------------------------- #
# Job persistence / bookkeeping
# --------------------------------------------------------------------------- #
def _job_dir(job_id: str) -> Path:
    return JOBS_DIR / job_id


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

        # A queued/running job cannot survive a restart, mark it interrupted.
        if job.get("status") in ("queued", "running"):
            job["status"] = "failed"
            job["error"] = "Interrupted by server restart; please submit again."
            _persist_job(job)

        _jobs[job["job_id"]] = job

        # Restore download tokens for finished jobs whose files still exist.
        outputs = job.get("outputs") or {}
        for out in outputs.values():
            if not out:
                continue
            if out.get("expires_at", 0) > time.time() and os.path.isfile(
                out.get("path", "")
            ):
                _register_download_token(out["token"], out["path"], out["expires_at"])


def _cleanup_old_files() -> None:
    """Best-effort removal of stale job directories and upload temp files."""
    now = time.time()

    if JOBS_DIR.is_dir():
        for directory in JOBS_DIR.iterdir():
            if not directory.is_dir():
                continue
            try:
                if now - directory.stat().st_mtime > JOB_RETENTION_SECONDS:
                    job_file = directory / "job.json"
                    status = None
                    if job_file.is_file():
                        try:
                            status = json.loads(
                                job_file.read_text(encoding="utf-8")
                            ).get("status")
                        except (OSError, ValueError):
                            status = None
                    # Only remove jobs that are done (never a running one).
                    if status in ("succeeded", "failed", None):
                        shutil.rmtree(directory, ignore_errors=True)
                        _jobs.pop(directory.name, None)
            except OSError:
                pass

    # Uploaded files are only consumed by copying; drop ones older than a day.
    if UPLOAD_DIR.is_dir():
        for f in UPLOAD_DIR.iterdir():
            try:
                if f.is_file() and now - f.stat().st_mtime > 60 * 60 * 24:
                    f.unlink()
            except OSError:
                pass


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


# --------------------------------------------------------------------------- #
# URL helpers
# --------------------------------------------------------------------------- #
def _base_url_from_ctx(ctx: Context) -> str:
    host = ctx.fastmcp.settings.host
    if host in ("0.0.0.0", "::", ""):
        host = DEFAULT_PUBLIC_HOST
    port = ctx.fastmcp.settings.port
    return f"http://{host}:{port}" if port else f"http://{host}"


def _base_url_from_request(request: Request) -> str:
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


def _format_job_result(job: dict, base_url: str | None = None) -> str:
    status = job.get("status", "unknown")
    lines = [
        "=========== pdf2zh translation job ===========",
        f"job_id : {job['job_id']}",
        f"status : {status}",
        f"file   : {job.get('pdf_filename')}",
        f"lang   : {job.get('lang_in')} -> {job.get('lang_out')}",
        f"service: {job.get('service')}",
    ]

    if status == "succeeded":
        outputs = job.get("outputs") or {}
        lines.append("result :")
        labels = {"mono": "translation-only pdf", "dual": "bilingual pdf"}
        for kind in ("mono", "dual"):
            out = outputs.get(kind)
            if not out:
                continue
            target = (
                f"{base_url}/download/{out['token']}" if base_url else out["path"]
            )
            lines.append(f"  {labels[kind]}: {target}")
        expires_at = (outputs.get("mono") or {}).get("expires_at")
        if expires_at:
            lines.append(
                f"  link expires in: {_format_duration(expires_at - time.time())}"
            )
    elif status in ("queued", "running"):
        elapsed = time.time() - job.get("created_at", time.time())
        lines.append(f"elapsed: {_format_duration(elapsed)}")
        lines.append(
            "result : not ready yet. Call `get_translation_status` with this "
            "job_id (optionally with wait_seconds) to retrieve it later."
        )
    elif status == "failed":
        lines.append(f"error  : {job.get('error')}")

    return "\n".join(lines)


def _format_job_list(jobs: list[dict]) -> str:
    if not jobs:
        return "No translation jobs found."
    lines = ["=========== recent pdf2zh jobs ==========="]
    for job in jobs:
        lines.append(
            f"- {job['job_id']}  [{job.get('status')}]  "
            f"{job.get('pdf_filename')} ({job.get('lang_in')} -> "
            f"{job.get('lang_out')}, {job.get('service')})"
        )
    lines.append("")
    lines.append("Use `get_translation_status <job_id>` for details and links.")
    return "\n".join(lines)


def _job_to_json(job: dict, base_url: str | None = None) -> dict:
    """Machine readable view, used by the HTTP /status route."""
    outputs = job.get("outputs") or {}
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
        "downloads": {
            kind: (
                f"{base_url}/download/{out['token']}" if base_url else out["path"]
            )
            for kind, out in outputs.items()
            if out
        },
        "expires_at": (outputs.get("mono") or {}).get("expires_at"),
    }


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
    async def _run_translation_job(job_id: str) -> None:
        job = _jobs[job_id]
        async with job_semaphore:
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

                out_dir = Path(job["job_dir"])
                base = os.path.splitext(job["pdf_filename"])[0]
                mono_path = out_dir / f"{base}-mono.pdf"
                dual_path = out_dir / f"{base}-dual.pdf"
                mono_path.write_bytes(doc_mono_bytes)
                dual_path.write_bytes(doc_dual_bytes)

                expires_at = time.time() + DOWNLOAD_TOKEN_EXPIRY_SECONDS
                mono_token = secrets.token_urlsafe(32)
                dual_token = secrets.token_urlsafe(32)
                _register_download_token(mono_token, str(mono_path), expires_at)
                _register_download_token(dual_token, str(dual_path), expires_at)

                job["outputs"] = {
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
                job["status"] = "succeeded"
                job["error"] = None
                logger.info("Job %s finished", job_id)
            except Exception as exc:  # noqa: BLE001 - report any failure to client
                job["status"] = "failed"
                job["error"] = f"{type(exc).__name__}: {exc}"
                job["traceback"] = traceback.format_exc()
                logger.exception("Job %s failed", job_id)
            finally:
                _persist_job(job)
                _job_tasks.pop(job_id, None)

    def _submit(job: dict) -> asyncio.Task:
        task = asyncio.create_task(_run_translation_job(job["job_id"]))
        _job_tasks[job["job_id"]] = task
        return task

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
        retry or submit additional translation jobs.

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

        body = await request.body()
        max_bytes = MAX_UPLOAD_SIZE_MB * 1024 * 1024
        if len(body) > max_bytes:
            return JSONResponse(
                {"error": f"File too large, max {MAX_UPLOAD_SIZE_MB} MB"},
                status_code=413,
            )

        UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
        dest = UPLOAD_DIR / entry["filename"]
        dest.write_bytes(body)
        return JSONResponse({
            "ok": True,
            "saved_as": entry["filename"],
            "size": len(body),
            "note": "This file is retained and can be reused by translate_pdf.",
        })

    @mcp.custom_route("/download/{token}", methods=["GET"])
    async def handle_download(request: Request) -> Response:
        token = request.path_params.get("token", "")
        entry = _download_tokens.get(token)
        if entry is None:
            return JSONResponse({"error": "Invalid or expired token"}, status_code=404)
        if time.time() > entry["expires_at"]:
            _download_tokens.pop(token, None)
            return JSONResponse({"error": "Token has expired"}, status_code=410)

        filepath = entry["path"]
        if not os.path.isfile(filepath):
            _download_tokens.pop(token, None)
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
        even if the client stops waiting, and the same request can be retried
        without re-uploading the PDF (the uploaded file is copied, not consumed).

        Submitting the same file with the same language pair and service is
        idempotent: the existing job_id is returned instead of starting a
        duplicate job. Pass `force=True` to run it again anyway (e.g. to
        regenerate files or after a failed job).

        If you prefer a single blocking call, set `wait_seconds` to the maximum
        number of seconds you are willing to wait. If the job is not finished by
        then, the job_id is still returned and you can poll later.

        Outputs: a translation-only PDF and a bilingual comparison PDF.
        Download links are valid for 24 hours by default; after expiration a new
        job (or a fresh link) must be produced.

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
            `force`: Re-run even if an identical job already exists
                   (default False).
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
            fingerprint = _hash_file(upload_path)

        job_id = _make_job_id(fingerprint, lang_in, lang_out, service)
        base_url = None if server_mode == "stdio" else _base_url_from_ctx(ctx)

        # -------------------------------------------------------------- #
        # Reuse an existing job when possible (idempotent / recoverable).
        # -------------------------------------------------------------- #
        existing = _jobs.get(job_id)
        if existing is not None:
            if existing.get("status") in ("queued", "running"):
                return (
                    _format_job_result(existing, base_url)
                    + "\n\nThis identical translation is already in progress; "
                    "not starting a duplicate job."
                )
            if existing.get("status") == "succeeded" and not force:
                outputs = existing.get("outputs") or {}
                files_ok = all(
                    out and os.path.isfile(out.get("path", ""))
                    for out in outputs.values()
                )
                if files_ok:
                    return (
                        _format_job_result(existing, base_url)
                        + "\n\nThis identical translation already exists; "
                        "returning the existing job. Pass `force=True` to re-run."
                    )

        # -------------------------------------------------------------- #
        # Create (or reset) the job and launch the background task.
        # -------------------------------------------------------------- #
        job_dir = _job_dir(job_id)
        if job_dir.exists():
            shutil.rmtree(job_dir, ignore_errors=True)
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
            "pdf_link": pdf_link,
            "fingerprint": fingerprint,
            "job_dir": str(job_dir),
            "error": None,
            "outputs": {},
        }
        _jobs[job_id] = job
        _persist_job(job)

        task = _submit(job)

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
    ) -> str:
        """
        Query the status of a translation started by `translate_pdf` and get the
        download links once it is done.

        Use this after `translate_pdf` returned a `job_id` but no result yet, or
        to recover a job whose original response was lost (for example because a
        client timed out). You can also use `list_translations` to discover
        recent job_ids.

        Args:
            `job_id`: The job id returned by `translate_pdf`.
            `wait_seconds`: Optionally block up to this many seconds, polling
                          until the job finishes (default 0 = return the
                          current status immediately).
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

        return _format_job_result(job, base_url)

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
    async def delete_translation(job_id: str, ctx: Context) -> str:
        """
        Delete a translation job and its stored files.

        Args:
            `job_id`: The job id returned by `translate_pdf` / `list_translations`.
        """
        job = _jobs.get(job_id)
        if job is None:
            return f"Unknown job_id: {job_id}"
        if job.get("status") == "running":
            return f"Job {job_id} is still running; cannot delete it yet."

        for out in (job.get("outputs") or {}).values():
            if out:
                _download_tokens.pop(out.get("token", ""), None)
        shutil.rmtree(_job_dir(job_id), ignore_errors=True)
        _jobs.pop(job_id, None)
        return f"Deleted job {job_id}."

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
