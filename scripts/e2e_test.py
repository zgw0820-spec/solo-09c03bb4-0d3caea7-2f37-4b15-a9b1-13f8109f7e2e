#!/usr/bin/env python3
"""端到端测试：对运行中的服务验证恢复 API 的关键行为。

用法: python3 scripts/e2e_test.py [base_url]
前置: 服务已启动（本地 uvicorn 或 docker compose up）。
      测试会读取 GET /disks 返回的额度配置并据此构造超额用例，
      建议用较小额度启动服务，例如 RESTORE_QUOTA_BYTES=2097152。
"""
import concurrent.futures
import gzip
import hashlib
import os
import sys
import tempfile
import time

import httpx

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from make_sample import BLOCK, build_sample  # noqa: E402

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
failures = []


def check(name, cond, detail=""):
    print(f"[{PASS if cond else FAIL}] {name}" + (f"  -> {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def restore(client, name, gz_bytes, size, sha, **kwargs):
    return client.post(
        f"/disks/{name}/restore",
        params={"size": size, "sha256": sha},
        content=gz_bytes,
        headers={"Content-Type": "application/gzip"},
        **kwargs,
    )


def main():
    base = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
    work = tempfile.mkdtemp(prefix="restore-e2e-")
    info = build_sample(work)
    with open(info["gz_path"], "rb") as f:
        gz_bytes = f.read()
    size, raw_sha = info["size"], info["sha256"]

    with httpx.Client(base_url=base, timeout=120) as client:
        quota = client.get("/disks").json()["quota_bytes"]
        print(f"server: {base}  quota_bytes={quota}  workdir={work}")
        print(f"sample: size={size} nonzero_blocks={info['nonzero_blocks']} gz={len(gz_bytes)}")

        # T1 正常恢复：盘长正确、实际占用远小于盘长（稀疏生效）
        r = restore(client, "demo", gz_bytes, size, raw_sha)
        check("T1 恢复成功", r.status_code == 200, r.text)
        if r.status_code == 200:
            body = r.json()
            check("T1 盘长正确", body["logical_size"] == size, str(body))
            check(
                "T1 实际占用远小于盘长",
                body["allocated_bytes"] < size // 8,
                f"allocated={body['allocated_bytes']} logical={body['logical_size']}",
            )
            check(
                "T1 非零块计数正确",
                body["nonzero_blocks"] == info["nonzero_blocks"],
                str(body["nonzero_blocks"]),
            )
            d = client.get("/disks/demo").json()
            check("T1 info 接口一致", d["logical_size"] == size and d["allocated_bytes"] < size // 8, str(d))

        # T2 下载内容与原盘一致
        r = client.get("/disks/demo/download")
        check("T2 下载 200", r.status_code == 200)
        check("T2 下载摘要一致", sha256_bytes(r.content) == raw_sha)
        check("T2 下载长度一致", len(r.content) == size)

        # T3 盘长非 4KiB 倍数 -> 400
        r = restore(client, "bad", gz_bytes, size - 1, raw_sha)
        check("T3 非 4KiB 倍数被拒", r.status_code == 400, r.text)

        # T4 摘要错误 -> 400，旧盘仍可下载且内容不变
        r = restore(client, "demo", gz_bytes, size, "0" * 64)
        check("T4 摘要错误被拒", r.status_code == 400, r.text)
        r = client.get("/disks/demo/download")
        check("T4 旧盘仍可读且未变", r.status_code == 200 and sha256_bytes(r.content) == raw_sha)

        # T5 压缩流问题 -> 400，旧盘不变
        r = restore(client, "demo", gz_bytes[: len(gz_bytes) // 2], size, raw_sha)
        check("T5a 截断 gzip 被拒", r.status_code == 400, r.text)
        r = restore(client, "demo", gz_bytes + b"JUNK", size, raw_sha)
        check("T5b 尾部垃圾被拒", r.status_code == 400, r.text)
        r = restore(client, "demo", gz_bytes, size + BLOCK, raw_sha)
        check("T5c 长度不符被拒", r.status_code == 400, r.text)
        r = client.get("/disks/demo/download")
        check("T5 失败后旧盘未变", sha256_bytes(r.content) == raw_sha)

        # T6 非零块超额 -> 413，新盘不启用
        dense = b"\xaa" * ((quota // BLOCK + 1) * BLOCK)
        dense_gz = gzip.compress(dense, mtime=0)
        r = restore(client, "dense", dense_gz, len(dense), sha256_bytes(dense))
        check("T6 超额被拒(413)", r.status_code == 413, f"status={r.status_code} {r.text}")
        r = client.get("/disks/dense")
        check("T6 超额盘未启用", r.status_code == 404, f"status={r.status_code}")

        # T7 并发恢复 -> 一个 200，一个 409
        def slow_upload(name):
            def gen():
                for i in range(0, len(gz_bytes), 65536):
                    yield gz_bytes[i : i + 65536]
                    time.sleep(0.03)

            return client.post(
                f"/disks/{name}/restore",
                params={"size": size, "sha256": raw_sha},
                content=gen(),
                headers={"Content-Type": "application/gzip"},
            )

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            f1 = pool.submit(slow_upload, "race1")
            time.sleep(0.2)  # 确保 f1 先拿到锁
            f2 = pool.submit(slow_upload, "race2")
            codes = sorted([f1.result().status_code, f2.result().status_code])
        check("T7 一次只恢复一盘(200+409)", codes == [200, 409], str(codes))

        # T8 下载进行中换盘：旧下载读完旧盘，新下载读新盘
        info_b = build_sample(
            work,
            name="variant-b",
            size=32 * 1024 * 1024,
            offsets=[0, 4 * 1024 * 1024, 16 * 1024 * 1024, 32 * 1024 * 1024 - BLOCK],
            seed="variant-b",
        )
        with open(info_b["gz_path"], "rb") as f:
            gz_b = f.read()
        r = restore(client, "swap", gz_bytes, size, raw_sha)
        assert r.status_code == 200, r.text
        with client.stream("GET", "/disks/swap/download") as s:
            it = s.iter_bytes()
            first = next(it)  # 先读一段，保证下载已开始
            r2 = restore(client, "swap", gz_b, info_b["size"], info_b["sha256"])
            check("T8 下载中可恢复新盘", r2.status_code == 200, r2.text)
            rest = b"".join(it)
        check("T8 旧下载读完旧盘", sha256_bytes(first + rest) == raw_sha)
        r = client.get("/disks/swap/download")
        check("T8 新下载读新盘", sha256_bytes(r.content) == info_b["sha256"])

    print()
    if failures:
        print(f"失败 {len(failures)} 项: {failures}")
        sys.exit(1)
    print("全部通过")


if __name__ == "__main__":
    main()
