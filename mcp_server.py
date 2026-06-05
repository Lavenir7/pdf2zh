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

from mcp.server.fastmcp import FastMCP, Context
from mcp.server.transport_security import TransportSecuritySettings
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
        timestamp = str(int(time.time()))
        FILES_DIR_T = FILES_DIR / timestamp
        FILES_DIR_T.mkdir(parents=True, exist_ok=True)

        pdf_filename = safe_pdf_filename(pdf_filename)
        pdf_path = FILES_DIR_T / pdf_filename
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

