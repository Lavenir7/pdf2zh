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

from mcp.server.fastmcp import FastMCP, Context
from mcp.server.transport_security import TransportSecuritySettings
from starlette.requests import Request
from starlette.responses import JSONResponse
from pdf2zh import translate_stream
from pdf2zh.doclayout import ModelInstance


FILES_DIR = Path("/home/revc/programs/pdf2zh/pdf2zh_mcp_files")
UPLOAD_DIR = Path("/home/revc/programs/pdf2zh/pdf2zh_mcp_files/.tempfiles")
UPLOAD_TOKEN_EXPIRY_SECONDS = 120
MAX_UPLOAD_SIZE_MB = 100

_upload_tokens: dict[str, dict] = {}


def get_pdf_filename(filename: str) -> str:
    """
    只允许普通 PDF 文件名，防止 ../../xxx 这类路径穿越攻击。
    """
    filename = filename.strip()

    if not filename:
        raise ValueError("文件名不能为空")

    # 只取文件名，不接受路径
    name = Path(filename).name

    if name != filename:
        raise ValueError("只能传文件名，不能传路径")

    if not name.lower().endswith(".pdf"):
        name += ".pdf"

    # Windows 下比较安全的一组字符
    if not re.fullmatch(r"[A-Za-z0-9._\-\u4e00-\u9fff ]+\.pdf", name):
        raise ValueError("文件名包含不允许的字符")

    return name


def run_cmd(cmd, error_message: str = None) -> None:
    if error_message:
        error_message += '\n'
    else:
        error_message = ''
    try:
        _ = subprocess.run(cmd, check=True, capture_output=True, text=True)
    except subprocess.CalledProcessError as e:
        raise ValueError(f"Error: {error_message}\n{cmd}\n错误码：{e.returncode} | 错误信息：{e.stderr}")

def upload_pdf(pdf_path: Path, server_mode: str, timestamp: str) -> str:
    pdf_name = pdf_path.name
    pdf_path = str(pdf_path.absolute())
    if server_mode == "stdio":
        upload_link = pdf_path
    elif server_mode in ("sse", "http"):
        remote_name = "filebox"
        remote_host = "47.113.218.185"
        remote_dir = f"pdf/{timestamp}"
        remote_file = f"{remote_dir}/{pdf_name}"

        run_cmd(["ssh", remote_name, f"mkdir -p {remote_dir}"], error_message = "创建路径失败！") # 创建路径
        run_cmd(["scp", pdf_path, f"{remote_name}:{remote_file}"], error_message = "上传文件失败！") # 上传文件

        upload_link = f"http://{remote_host}/{remote_file}"
    else:
        raise ValueError(f"不支持 {server_mode} 模式，可用模式有：`stdio`, `sse`, `http`")

    return upload_link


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
            filename: Name under which the uploaded file will be saved.
            expiry_seconds: Seconds until the upload link expires
                           (default 120, max 600).
        """
        transport = server_mode
        if transport == "stdio":
            return (
                "Upload URL is only available in SSE or HTTP transport mode. "
                "The server is currently running in stdio mode."
            )

        sanitised = Path(filename).name
        if not sanitised:
            raise ValueError("Invalid filename")

        expiry_seconds = max(1, min(expiry_seconds, 600))
        token = secrets.token_urlsafe(32)
        _upload_tokens[token] = {
            "filename": sanitised,
            "expires_at": time.time() + expiry_seconds,
        }

        host = ctx.fastmcp.settings.host
        if host == "0.0.0.0":
            host = "39.105.106.202"
        port = ctx.fastmcp.settings.port
        upload_url = f"http://{host}:{port}/upload/{token}"

        return (
            f"Upload link ready (expires in {expiry_seconds}s):\n"
            f"  {upload_url}\n"
            f"You can use this command to send the PDF file:\n"
            f"  `curl -X POST --data-binary @{sanitised} {upload_url}`"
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
            "saved_as": str(dest),
            "size": len(body),
        })

    @mcp.tool()
    async def translate_pdf(
        pdf_filename: str,
        lang_in: str,
        lang_out: str,
        ctx: Context,
        service: str = "deepseek",
    ) -> str:
        """
        translate given pdf. Argument `pdf_filename` is the file name of input pdf,
        `lang_in` and `lang_out` is translate from and to language,
        and should be like google translate lang_code.
        `lang_in` can be `auto` if you can't determine input language.
        """
        timestamp = str(int(time.time()))
        FILES_DIR_T = FILES_DIR / timestamp
        FILES_DIR_T.mkdir(parents=True, exist_ok=True)

        pdf_filename = get_pdf_filename(pdf_filename)
        pdf_temp_path = UPLOAD_DIR / pdf_filename
        pdf_path = FILES_DIR_T / pdf_filename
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

        doc_mono_link = upload_pdf(doc_mono, server_mode, timestamp)
        doc_dual_link = upload_pdf(doc_dual, server_mode, timestamp)

        return f"""------------
    translate complete
    mono pdf file download link: {doc_mono_link}
    dual pdf file download link: {doc_dual_link}
    """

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

