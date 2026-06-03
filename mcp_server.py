from __future__ import annotations

import base64
import binascii
import re
from pathlib import Path
import subprocess
import contextlib
import io
import os

from mcp.server import Server
from mcp.server.fastmcp import FastMCP, Context
from mcp.server.sse import SseServerTransport
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.routing import Mount, Route
from pdf2zh import translate_stream
from pdf2zh.doclayout import ModelInstance


FILES_DIR = Path("/home/revc/programs/pdf2zh/pdf2zh_mcp_files")
MAX_UPLOAD_SIZE_MB = 100


def safe_pdf_filename(filename: str) -> str:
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


def decode_pdf_base64(pdf_base64: str) -> bytes:
    try:
        data = base64.b64decode(pdf_base64, validate=True)
    except binascii.Error as exc:
        raise ValueError("pdf_base64 不是合法的 base64") from exc

    if not data.startswith(b"%PDF"):
        raise ValueError("上传内容不像合法 PDF：文件头不是 %PDF")

    max_bytes = MAX_UPLOAD_SIZE_MB * 1024 * 1024
    if len(data) > max_bytes:
        raise ValueError(f"PDF 太大，最大允许 {MAX_UPLOAD_SIZE_MB} MB")

    return data


def upload_pdf(pdf_path: Path, server_mode: str) -> str:
    pdf_name = pdf_path.name
    pdf_path = str(pdf_path.absolute())
    if server_mode == "stdio":
        upload_link = pdf_path
    elif server_mode == "sse":
        remote_name = "filebox"
        remote_host = "47.113.218.185"
        remote_path_str = f"filebox/{pdf_name}"

        scp_cmd = [
            "scp",
            pdf_path,
            f"{remote_name}:{remote_path_str}"
        ]
        try:
            _ = subprocess.run(scp_cmd, check=True, capture_output=True, text=True)
        except subprocess.CalledProcessError as e:
            raise ValueError(f"上传失败！错误码：{e.returncode} | 错误信息：{e.stderr}")

        upload_link = f"http://{remote_host}/{remote_path_str}"
    else:
        raise ValueError(f"不支持 {server_mode} 模式，可用模式有：`stdio`, `sse`")

    return upload_link


def create_mcp_app(server_mode: str = "stdio") -> FastMCP:
    mcp = FastMCP("pdf2zh")

    @mcp.tool()
    async def translate_pdf(
        pdf_base64: str,
        pdf_filename: str,
        lang_in: str,
        lang_out: str,
        ctx: Context,
        service: str = "deepseek",
    ) -> str:
        """
        translate given pdf. Argument `pdf_base64` is the base64 code of input pdf,
        `pdf_filename` is the file name of input pdf, `lang_in` and `lang_out` is
        translate from and to language, and should be like google translate lang_code.
        `lang_in` can be `auto` if you can't determine input language.
        """
        FILES_DIR.mkdir(parents=True, exist_ok=True)

        pdf_filename = safe_pdf_filename(pdf_filename)
        pdf_path = FILES_DIR / pdf_filename
        pdf_bytes = decode_pdf_base64(pdf_base64)
        pdf_path.write_bytes(pdf_bytes)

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

        doc_mono_link = upload_pdf(doc_mono, server_mode)
        doc_dual_link = upload_pdf(doc_dual, server_mode)

        return f"""------------
    translate complete
    mono pdf file download link: {doc_mono_link}
    dual pdf file download link: {doc_dual_link}
    """

    return mcp


def create_starlette_app(mcp_server: Server, *, debug: bool = False) -> Starlette:
    sse = SseServerTransport("/messages/")

    async def handle_sse(request: Request) -> None:
        async with sse.connect_sse(request.scope, request.receive, request._send) as (
            read_stream,
            write_stream,
        ):
            await mcp_server.run(
                read_stream, write_stream, mcp_server.create_initialization_options()
            )

    return Starlette(
        debug=debug,
        routes=[
            Route("/sse", endpoint=handle_sse),
            Mount("/messages/", app=sse.handle_post_message),
        ],
    )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run MCP SSE-based PDF2ZH server")

    parser.add_argument(
        "--sse",
        default=False,
        action="store_true",
        help="Run the server with SSE transport or STDIO",
    )
    parser.add_argument(
        "--host", type=str, default="127.0.0.1", required=False, help="Host to bind"
    )
    parser.add_argument(
        "--port", type=int, default=3003, required=False, help="Port to bind"
    )

    args = parser.parse_args()

    if args.sse:
        mcp = create_mcp_app("sse")
    else:
        mcp = create_mcp_app("stdio")
    mcp_server = mcp._mcp_server
    if args.sse and args.host and args.port:
        import uvicorn

        starlette_app = create_starlette_app(mcp_server, debug=True)
        uvicorn.run(starlette_app, host=args.host, port=args.port)
    else:
        mcp.run()

