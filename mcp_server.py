from __future__ import annotations

import base64
import binascii
import re
from pathlib import Path
import subprocess
import contextlib
import io
import os
import time
import secrets
from urllib.request import urlopen, Request as URLRequest
from urllib.error import URLError
from urllib.parse import urlparse

from mcp.server.fastmcp import FastMCP, Context
from mcp.server.transport_security import TransportSecuritySettings
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse
from pdf2zh import translate_stream
from pdf2zh.doclayout import ModelInstance


FILES_DIR = Path("/home/revc/programs/pdf2zh/pdf2zh_mcp_files")
UPLOAD_DIR = Path("/home/revc/programs/pdf2zh/pdf2zh_mcp_files/.tempfiles")

_upload_tokens: dict[str, dict] = {}
UPLOAD_TOKEN_EXPIRY_SECONDS = 60 * 2
MAX_UPLOAD_SIZE_MB = 100
_download_tokens: dict[str, dict] = {}
DOWNLOAD_TOKEN_EXPIRY_SECONDS = 60 * 60 * 24

KEEP_ONELINE_PDF = False


def create_mcp_app(server_mode: str = "stdio") -> FastMCP:
    mcp = FastMCP(
        "pdf2zh",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False,
        ),
    )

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

        host = ctx.fastmcp.settings.host
        if host == "0.0.0.0":
            host = "39.105.106.202"
        port = ctx.fastmcp.settings.port
        upload_url = f"http://{host}:{port}/upload/{token}"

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

    @mcp.tool()
    async def translate_pdf(
        pdf_filename: str,
        lang_in: str,
        lang_out: str,
        ctx: Context,
        pdf_link: str = None,
        service: str = "deepseek",
    ) -> str:
        """
        Translate the PDF file uploaded by the user.
        Generate both a translation-only version and a bilingual comparison version as outputs.
        Each version shall be provided as an independent PDF file,
        along with a directly downloadable link.

        It is recommended that a single PDF file should not exceed 50 MB.
        The download link is valid for 24 hours by default;
        after expiration, a new link must be regenerated.

        Note: If you are a remote client and the PDF file you need to translate is
        local to your machine, you (client) need to first use `get_upload_url` tool
        to upload the PDF file before you can use this tool for translation.
        
        Args:
            `pdf_filename`: The file name of input pdf.
            `lang_in`: The translate from language, should be like google translate lang_code,
                       can be 'auto' if you can't determine input language.
            `lang_out`: The translate to language, should be like google translate lang_code.
            `pdf_link`: The link of input pdf (if using an online pdf)
                      (default None).
            `service`: The translate service
                     (default deepseek).
        """
        timestamp = str(int(time.time()))
        FILES_DIR_T = FILES_DIR / timestamp
        FILES_DIR_T.mkdir(parents=True, exist_ok=True)

        pdf_filename = Path(pdf_filename).name
        if not pdf_filename:
            raise ValueError("Invalid filename")
        pdf_path = FILES_DIR_T / pdf_filename

        if pdf_link:
            pdf_link = pdf_link.strip()
            try:
                parsed = urlparse(pdf_link)
                if parsed.scheme not in ("http", "https"):
                    raise ValueError(f"Unsupported URL scheme: {parsed.scheme}")
                req = URLRequest(
                    pdf_link,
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
                    if "application/pdf" not in content_type and not pdf_link.lower().endswith(".pdf"):
                        await ctx.log(
                            level="warning",
                            message=f"Unexpected Content-Type: {content_type}, proceeding anyway",
                        )
                    pdf_bytes = resp.read()
                await ctx.log(level="info", message=f"Got the pdf from {pdf_link}")
                if KEEP_ONELINE_PDF:
                    pdf_path.write_bytes(resp.read())
                    await ctx.log(level="info", message=f"Downloaded the pdf from {pdf_link} to {pdf_path.absolute()}")
            except URLError as e:
                raise RuntimeError(f"Failed to download PDF from URL: {e}") from e
            except ValueError:
                raise
        else:
            pdf_temp_path = UPLOAD_DIR / pdf_filename
            pdf_temp_path.rename(pdf_path)
            pdf_bytes = pdf_path.read_bytes()

        await ctx.log(level="info", message=f"start translate {pdf_filename} with service={service}")
        with contextlib.redirect_stdout(io.StringIO()):
            doc_mono_bytes, doc_dual_bytes = translate_stream(
                pdf_bytes,
                lang_in=lang_in,
                lang_out=lang_out,
                service=service,
                model=ModelInstance.value,
                thread=4,
            )
        await ctx.log(level="info", message="translate complete")
        output_path = pdf_path.parent
        pdf_basename = os.path.splitext(pdf_filename)[0]
        doc_mono = output_path / f"{pdf_basename}-mono.pdf"
        doc_dual = output_path / f"{pdf_basename}-dual.pdf"
        with open(doc_mono, "wb") as f:
            f.write(doc_mono_bytes)
        with open(doc_dual, "wb") as f:
            f.write(doc_dual_bytes)

        if server_mode == "stdio":
            return (
                f"--------------"
                f"Translate Complete\n"
                f"    mono pdf file:\n\n"
                f"        [ {doc_mono} ]\n\n"
                f"    dual pdf file:\n\n"
                f"        [ {doc_dual} ]"
            )

        mono_token = secrets.token_urlsafe(32)
        dual_token = secrets.token_urlsafe(32)
        _download_tokens[mono_token] = {
            "path": str(doc_mono),
            "expires_at": time.time() + DOWNLOAD_TOKEN_EXPIRY_SECONDS,
        }
        _download_tokens[dual_token] = {
            "path": str(doc_dual),
            "expires_at": time.time() + DOWNLOAD_TOKEN_EXPIRY_SECONDS,
        }

        host = ctx.fastmcp.settings.host
        if host == "0.0.0.0":
            host = "39.105.106.202"
        port = ctx.fastmcp.settings.port
        mono_url = f"http://{host}:{port}/download/{mono_token}"
        dual_url = f"http://{host}:{port}/download/{dual_token}"

        return (
            f"--------------"
            f"Translate Complete\n"
            f"    mono pdf file download link:\n\n"
            f"        [ {mono_url} ]\n\n"
            f"    dual pdf file download link:\n\n"
            f"        [ {dual_url} ]"
        )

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

