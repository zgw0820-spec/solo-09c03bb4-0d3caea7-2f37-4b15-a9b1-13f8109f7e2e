#!/usr/bin/env python3
"""生成样例镜像：64 MiB 的 RAW 盘，绝大部分是零，只散布少量非零 4 KiB 块。

用法: python3 scripts/make_sample.py [输出目录]
生成: <输出目录>/demo.raw     稀疏样例盘（盘长 64 MiB，实际占用约 1 MiB）
      <输出目录>/demo.raw.gz  对应的 gzip 压缩包
并打印恢复接口所需的 size / sha256 和 curl 命令。
"""
import gzip
import hashlib
import os
import sys

BLOCK = 4096
SIZE = 64 * 1024 * 1024
# 默认非零块位置：开头 1 块、8 MiB 处连续 256 块（1 MiB）、40 MiB 处 1 块、末尾 1 块
DEFAULT_OFFSETS = (
    [0]
    + [8 * 1024 * 1024 + i * BLOCK for i in range(256)]
    + [40 * 1024 * 1024, SIZE - BLOCK]
)


def block_data(seed: str, index: int) -> bytes:
    """确定性的非零块内容（伪随机，便于复现）。"""
    digest = hashlib.sha256(f"{seed}-{index}".encode()).digest()
    return (digest * (BLOCK // len(digest) + 1))[:BLOCK]


def build_sample(out_dir, name="demo", size=SIZE, offsets=None, seed="sample-block"):
    """构造稀疏样例盘并压缩，返回恢复所需的各项信息。"""
    if offsets is None:
        offsets = DEFAULT_OFFSETS
    os.makedirs(out_dir, exist_ok=True)
    raw_path = os.path.join(out_dir, f"{name}.raw")
    gz_path = raw_path + ".gz"

    with open(raw_path, "wb") as f:
        f.truncate(size)  # 全零稀疏盘
        for i, off in enumerate(offsets):
            f.seek(off)
            f.write(block_data(seed, i))

    with open(raw_path, "rb") as src, gzip.GzipFile(gz_path, "wb", mtime=0) as dst:
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            dst.write(chunk)

    sha = hashlib.sha256()
    with open(raw_path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha.update(chunk)

    st = os.stat(raw_path)
    return {
        "raw_path": raw_path,
        "gz_path": gz_path,
        "size": size,
        "sha256": sha.hexdigest(),
        "allocated": st.st_blocks * 512,
        "nonzero_blocks": len(offsets),
        "gz_size": os.path.getsize(gz_path),
    }


def main():
    out_dir = sys.argv[1] if len(sys.argv) > 1 else "sample-data"
    info = build_sample(out_dir)
    print(f"样例盘:   {info['raw_path']}")
    print(f"  盘长:         {info['size']:>12} 字节 (64 MiB)")
    print(f"  实际占用:     {info['allocated']:>12} 字节 (稀疏，只有 {info['nonzero_blocks']} 个非零块)")
    print(f"压缩包:   {info['gz_path']}  ({info['gz_size']} 字节)")
    print(f"sha256:   {info['sha256']}")
    print()
    print("恢复调用:")
    print(
        f"  curl -X POST 'http://localhost:8000/disks/demo/restore"
        f"?size={info['size']}&sha256={info['sha256']}' \\"
    )
    print(f"       --data-binary @{info['gz_path']} -H 'Content-Type: application/gzip'")


if __name__ == "__main__":
    main()
