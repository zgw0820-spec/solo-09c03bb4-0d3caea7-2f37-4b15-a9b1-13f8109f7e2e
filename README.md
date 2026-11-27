# RAW 镜像恢复 API

虚拟机盘往往是「逻辑很大、实际很空」——解压后比恢复卷还大，但盘里大半是零。
本服务用 FastAPI 提供 RAW 镜像恢复接口：上传 gzip 压缩的镜像，**边解压边稀疏写入**
（全零 4 KiB 块留成空洞），校验通过后才启用新盘。

## 设计要点（对应需求）

| 需求 | 实现 |
| --- | --- |
| 上传 gzip 镜像，附原盘长度和 SHA-256 | `POST /disks/{name}/restore?size=<字节>&sha256=<hex>`，请求体即 gzip 流 |
| 盘长须为 4 KiB 整数倍 | 否则 400 |
| 一次恢复一盘 | 全局恢复锁，冲突返回 409 |
| 边解压边写，全零块留空洞 | 流式解压，按 4 KiB 块处理；全零块 `seek` 跳过，文件末尾用 `truncate` 补齐盘长 |
| 按非零块计空间额度，上限可配 | 环境变量 `RESTORE_QUOTA_BYTES`（默认 1 GiB），只计非零块，超额 413 |
| 不另存压缩包/密实副本 | 压缩包不落盘；磁盘上只有稀疏临时盘，成功才改名 |
| 内存不随盘长增长 | 分块流式处理；单次解压输出限长 8 MiB，防止高压缩比撑爆内存 |
| 三项校验通过才启用新盘 | gzip 流完整（含 CRC）+ 逻辑长度吻合 + SHA-256 吻合，然后 `os.replace` 原子替换 |
| 失败清临时盘，旧盘可读 | 任何失败删除 `.tmp` 临时盘；现行盘只在成功时被原子替换 |
| 下载语义 | 下载在请求开始时打开文件：已开始的下载读完旧盘，新下载读现行盘 |

## 启动（Docker Compose）

```bash
docker compose up --build -d
```

配置项（`docker-compose.yml` 的 `environment`）：

- `DISK_DIR`：盘存放目录（容器内，默认 `/data/disks`，挂载在命名卷上）
- `RESTORE_QUOTA_BYTES`：空间额度，按新盘**非零块**计，默认 `1073741824`（1 GiB），按需调整

本地开发也可以直接跑：

```bash
pip install -r app/requirements.txt
DISK_DIR=/data/disks RESTORE_QUOTA_BYTES=1073741824 uvicorn app.main:app --port 8000
```

## 调用方式

### 1. 生成样例（能看出盘长与实际占用差异）

```bash
python3 scripts/make_sample.py sample-data
```

生成 64 MiB 的样例盘 `sample-data/demo.raw`：只有 259 个非零 4 KiB 块（约 1 MiB），
其余全是零。脚本会打印 `size` / `sha256` 和完整的 curl 命令。

```text
样例盘:   sample-data/demo.raw
  盘长:           67108864 字节 (64 MiB)
  实际占用:        1060864 字节 (稀疏，只有 259 个非零块)
压缩包:   sample-data/demo.raw.gz  (76646 字节)
```

### 2. 恢复

```bash
curl -X POST 'http://localhost:8000/disks/demo/restore?size=67108864&sha256=<sha256>' \
     --data-binary @sample-data/demo.raw.gz -H 'Content-Type: application/gzip'
```

成功响应（注意 `logical_size` 与 `allocated_bytes` 的差异）：

```json
{"ok": true, "disk": "demo", "logical_size": 67108864,
 "allocated_bytes": 1093632, "nonzero_blocks": 259, "sha256": "..."}
```

### 3. 查看盘长 vs 实际占用

```bash
curl http://localhost:8000/disks/demo
# {"name":"demo","logical_size":67108864,"allocated_bytes":1093632,"saved_bytes":66015232}

# 或者在容器里直接看：
docker compose exec restore-api sh -c 'ls -l /data/disks/demo.raw && du -h /data/disks/demo.raw'
# ls 显示 64M（盘长），du 显示约 1.1M（实际占用）
```

### 4. 下载

```bash
curl -OJ http://localhost:8000/disks/demo/download
sha256sum demo.raw   # 应与恢复时的 sha256 一致
```

### 5. 列表与健康检查

```bash
curl http://localhost:8000/disks     # 列出所有盘及当前额度配置
curl http://localhost:8000/healthz
```

## 错误语义

| 状态码 | 含义 |
| --- | --- |
| 400 | 盘长非 4 KiB 倍数、sha256 格式错、gzip 截断/损坏/尾部垃圾、长度或摘要不符、上传中断 |
| 404 | 盘不存在 |
| 409 | 已有恢复任务在进行（一次只恢复一盘） |
| 413 | 新盘非零块超出空间额度 |
| 500 | 写盘/启用失败等服务端错误 |

所有失败都会清掉临时盘，旧盘保持可读、内容不变。

## 验证

端到端测试（覆盖恢复、稀疏、摘要/长度/压缩流校验、超额、并发、下载中换盘语义）：

```bash
# 另开一个终端启动服务（建议用小额度方便测超额）
DISK_DIR=/tmp/disks RESTORE_QUOTA_BYTES=2097152 uvicorn app.main:app --port 8000
# 跑测试
pip install httpx
python3 scripts/e2e_test.py http://127.0.0.1:8000
```

## 说明与限制

- 恢复锁是进程内的：单实例部署有效；多副本部署需各自独立或改用外部锁。
- 稀疏空洞依赖文件系统支持（ext4/xfs/btrfs/tmpfs 均可）；下载传输的是完整盘长字节流。
- 上传不限制总时长/总流量，生产环境可在反向代理层加限制。
