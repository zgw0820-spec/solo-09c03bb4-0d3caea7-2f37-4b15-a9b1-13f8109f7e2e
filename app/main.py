"""RAW 镜像恢复 API

上传 gzip 压缩的 RAW 镜像，边解压边写入稀疏临时盘（全零 4 KiB 块留空洞），
只有当压缩流完整、逻辑长度与声明一致、SHA-256 吻合后，才原子替换现行盘。
任何失败（超额 / 数据损坏 / 写盘失败）都会清掉临时盘，旧盘不受影响。

设计要点：
- 不保存上传的压缩包，也不生成密实的解压副本；磁盘上只有稀疏临时盘。
- 全程分块流式处理，单次解压输出有上限，内存占用不随盘长增长。
- 全局恢复锁保证一次只恢复一盘。
- 下载在请求开始时打开文件描述符：已开始的下载读完旧盘，新下载读现行盘。
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import re
import uuid
import zlib
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from starlette.concurrency import run_in_threadpool
from starlette.requests import ClientDisconnect

BLOCK_SIZE = 4096                    # 稀疏块粒度：4 KiB
ZERO_BLOCK = b"\x00" * BLOCK_SIZE
IO_CHUNK = 1024 * 1024               # 下载分块大小
DECOMPRESS_MAX = 8 * 1024 * 1024     # 单次解压输出上限，防止高压缩比数据撑爆内存

DISK_DIR = Path(os.environ.get("DISK_DIR", "/data/disks"))
# 空间额度：按新盘的非零块计（全零空洞不计），默认 1 GiB，可用环境变量覆盖
QUOTA_BYTES = int(os.environ.get("RESTORE_QUOTA_BYTES", str(1 << 30)))

DISK_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")

# 全局恢复锁：一次只允许恢复一盘
restore_lock = asyncio.Lock()


class RestoreError(Exception):
    """可预期的恢复失败（客户端数据问题）。"""

    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code


class RestoreSession:
    """一次恢复的状态：流式解压 -> 稀疏写 -> 校验。所有方法都是同步的，放到线程池执行。"""

    def __init__(self, tmp_path: Path, declared_size: int, expected_sha256: str, quota_bytes: int):
        self.tmp_path = tmp_path
        self.declared_size = declared_size
        self.expected_sha256 = expected_sha256
        self.quota_blocks = quota_bytes // BLOCK_SIZE
        self.decomp = zlib.decompressobj(wbits=31)  # gzip 格式，自动校验 CRC 与长度
        self.hasher = hashlib.sha256()
        self.f = open(tmp_path, "wb")
        self.pending = bytearray()   # 不足一块的残余，最大 < 4 KiB
        self.total_out = 0           # 已解压字节数
        self.nonzero_blocks = 0      # 已写入的非零块数（计额度的依据）

    def feed(self, chunk: bytes) -> None:
        """喂入一段压缩数据。解压输出限长，内存不随盘长增长。"""
        if self.decomp.eof:
            raise RestoreError(400, "gzip 流结束后还有多余数据")
        try:
            out = self.decomp.decompress(chunk, DECOMPRESS_MAX)
            while True:
                self._consume(out)
                # 注意：eof 后必须停。此时残余输入在 unused_data / unconsumed_tail 中，
                # 由 finalize 统一判定；若继续 decompress 残余数据，zlib 不会消费它，
                # unconsumed_tail 永不清空，循环将原地空转。
                if self.decomp.eof or not self.decomp.unconsumed_tail:
                    break
                out = self.decomp.decompress(self.decomp.unconsumed_tail, DECOMPRESS_MAX)
        except zlib.error as exc:
            raise RestoreError(400, f"gzip 数据损坏: {exc}") from exc

    def _consume(self, data: bytes) -> None:
        if not data:
            return
        self.hasher.update(data)
        self.total_out += len(data)
        if self.total_out > self.declared_size:
            raise RestoreError(400, "解压长度超过声明的原盘长度")
        self.pending += data
        while len(self.pending) >= BLOCK_SIZE:
            block = bytes(self.pending[:BLOCK_SIZE])
            del self.pending[:BLOCK_SIZE]
            self._write_block(block)

    def _write_block(self, block: bytes) -> None:
        if block == ZERO_BLOCK:
            self.f.seek(BLOCK_SIZE, os.SEEK_CUR)  # 全零块留空洞，不计额度
            return
        self.nonzero_blocks += 1
        if self.nonzero_blocks > self.quota_blocks:
            raise RestoreError(
                413,
                f"新盘非零块超出空间额度（上限 {self.quota_blocks} 块 / "
                f"{self.quota_blocks * BLOCK_SIZE} 字节）",
            )
        self.f.write(block)

    def finalize(self) -> None:
        """上传结束后校验：压缩流完整、逻辑长度吻合、SHA-256 吻合。"""
        try:
            out = self.decomp.flush()
        except zlib.error as exc:
            raise RestoreError(400, f"gzip 数据损坏: {exc}") from exc
        self._consume(out)
        if not self.decomp.eof:
            raise RestoreError(400, "gzip 流不完整（被截断）")
        if self.decomp.unused_data or self.decomp.unconsumed_tail:
            raise RestoreError(400, "gzip 流后有多余数据")
        if self.total_out != self.declared_size:
            raise RestoreError(
                400, f"逻辑长度不符：声明 {self.declared_size} 字节，实际解压 {self.total_out} 字节"
            )
        digest = self.hasher.hexdigest()
        if digest != self.expected_sha256:
            raise RestoreError(400, f"SHA-256 不符：期望 {self.expected_sha256}，实际 {digest}")
        # 尾部全零块只 seek 未写入，用 truncate 补齐逻辑长度
        self.f.truncate(self.declared_size)
        self.f.flush()
        os.fsync(self.f.fileno())
        self.f.close()

    def abort(self) -> None:
        """失败清理：关掉并删掉临时盘，旧盘不动。"""
        try:
            self.f.close()
        except OSError:
            pass
        try:
            os.unlink(self.tmp_path)
        except FileNotFoundError:
            pass


@asynccontextmanager
async def lifespan(_app: FastAPI):
    DISK_DIR.mkdir(parents=True, exist_ok=True)
    yield


app = FastAPI(title="RAW 镜像恢复 API", version="1.0.0", lifespan=lifespan)


def disk_path(name: str) -> Path:
    if not DISK_NAME_RE.match(name):
        raise HTTPException(400, "非法盘名：只允许字母、数字、点、下划线、连字符")
    return DISK_DIR / f"{name}.raw"


@app.post("/disks/{name}/restore")
async def restore_disk(name: str, request: Request, size: int, sha256: str):
    """恢复一盘：请求体为 gzip 压缩的 RAW 镜像，query 附原盘长度 size 与 sha256。"""
    final_path = disk_path(name)
    if size <= 0 or size % BLOCK_SIZE != 0:
        raise HTTPException(400, f"原盘长度必须为 {BLOCK_SIZE} 字节的正整数倍")
    if not SHA256_RE.match(sha256):
        raise HTTPException(400, "sha256 必须是 64 位十六进制字符串")
    if restore_lock.locked():
        raise HTTPException(409, "已有恢复任务在进行，一次只能恢复一盘")

    async with restore_lock:
        tmp_path = DISK_DIR / f".{name}.restore-{uuid.uuid4().hex}.tmp"
        try:
            session = RestoreSession(tmp_path, size, sha256.lower(), QUOTA_BYTES)
        except OSError as exc:
            raise HTTPException(500, f"创建临时盘失败: {exc}") from exc
        try:
            async for chunk in request.stream():
                if chunk:
                    await run_in_threadpool(session.feed, chunk)
            await run_in_threadpool(session.finalize)
            # 压缩流完整、长度与摘要都吻合 —— 原子启用新盘
            os.replace(tmp_path, final_path)
            dir_fd = os.open(DISK_DIR, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except RestoreError as exc:
            session.abort()
            raise HTTPException(exc.status_code, str(exc)) from exc
        except ClientDisconnect as exc:
            session.abort()
            raise HTTPException(400, "上传中断，临时盘已清理") from exc
        except Exception as exc:  # 写盘失败、启用失败等
            session.abort()
            raise HTTPException(500, f"恢复失败，临时盘已清理: {exc!r}") from exc
        except BaseException:
            # 任务被取消等：也要清掉临时盘，再让异常继续传播
            session.abort()
            raise

        st = os.stat(final_path)
        return {
            "ok": True,
            "disk": name,
            "logical_size": st.st_size,
            "allocated_bytes": st.st_blocks * 512,
            "nonzero_blocks": session.nonzero_blocks,
            "sha256": session.hasher.hexdigest(),
        }


def _iter_file(f, chunk_size: int = IO_CHUNK):
    try:
        while True:
            data = f.read(chunk_size)
            if not data:
                break
            yield data
    finally:
        f.close()


@app.get("/disks/{name}/download")
def download_disk(name: str):
    """下载现行盘。请求开始时打开文件：之后即使盘被替换，本次下载仍读完旧盘。"""
    path = disk_path(name)
    try:
        f = open(path, "rb")
    except FileNotFoundError:
        raise HTTPException(404, "盘不存在") from None
    size = os.fstat(f.fileno()).st_size
    return StreamingResponse(
        _iter_file(f),
        media_type="application/octet-stream",
        headers={
            "Content-Length": str(size),
            "Content-Disposition": f'attachment; filename="{name}.raw"',
        },
    )


@app.get("/disks/{name}")
def disk_info(name: str):
    """盘信息：logical_size 是盘长，allocated_bytes 是实际占用（稀疏空洞不占）。"""
    path = disk_path(name)
    try:
        st = path.stat()
    except FileNotFoundError:
        raise HTTPException(404, "盘不存在") from None
    allocated = st.st_blocks * 512
    return {
        "name": name,
        "logical_size": st.st_size,
        "allocated_bytes": allocated,
        "saved_bytes": st.st_size - allocated,
    }


@app.get("/disks")
def list_disks():
    disks = []
    for p in sorted(DISK_DIR.glob("*.raw")):
        st = p.stat()
        disks.append(
            {
                "name": p.stem,
                "logical_size": st.st_size,
                "allocated_bytes": st.st_blocks * 512,
            }
        )
    return {"disks": disks, "quota_bytes": QUOTA_BYTES, "block_size": BLOCK_SIZE}


@app.get("/healthz")
def healthz():
    return {"ok": True}
