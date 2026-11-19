# ChunkFence

**用临时合成数据检查当前 Dask、Xarray 与 Zarr 组合的几个已知写入边界。**

ChunkFence 是一个本地冒烟检查命令。它会生成很小的已知数组，在系统临时目录运行几种 chunk、shard 和 append 写入，再直接从 Zarr 读回并逐项比较。输出包含组件版本、场景结果和适合 CI 判断的退出码。

> ChunkFence 只检查列出的合成场景。通过不代表你的数据、代码、存储后端或整个生产流程都已验证。

[English README](README.en.md) · [范围与限制](PROJECT_SPEC.md) · [架构说明](ARCHITECTURE.md) · [来源与相邻测试](docs/REFERENCES.md) · [变更记录](CHANGELOG.md)

## 适用情况

- 在升级 Dask、Xarray 或 Zarr 前检查当前环境的已知写入边界。
- 在科学数据项目的 CI 中运行一个快速本地 stack smoke check。
- 捕获带包版本的 JSON 输出，便于比较依赖升级前后行为。

## 安装

需要 Python 3.11 或更新版本。ChunkFence 尚未发布到 PyPI；从项目源码目录安装：

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[check]"
```

如果 PowerShell 不允许激活虚拟环境，不需要更改系统执行策略，可直接调用：

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[check]"
```

若要检查**现有环境中已经安装的精确依赖组合**，可在该环境中只安装 ChunkFence 本身，不让 pip 自动升级/替换检查对象：

```powershell
python -m pip install --no-deps -e .
```

该环境仍需自行提供 NumPy、Dask Array、Xarray 和 Zarr。

## 运行

```powershell
chunkfence run
chunkfence run --format json
```

也可以通过 Python 模块运行：

```powershell
python -m chunkfence run --format json
```

JSON 输出到标准输出。需要保留报告时，可用 shell 重定向保存；程序本身目前没有报告文件参数。

命令只创建小型合成数组和临时 Zarr store。它不会读取或改写当前目录中的数据，也不会连接网络或远程存储。每个场景默认重复三次，使用两个 Dask 线程，并将 Zarr 异步并发与内部线程池各限制为两个。每个场景在独立子进程中运行，worker 执行时限为 15 秒；超时或输出超限时，父进程最多进行两次、每次等待 0.5 秒的终止尝试，并最多等待 1 秒读取完 stdout。若仍无法确认 worker 已停止，场景会失败，并报告临时目录清理可能不完整。worker stdout 最多保留 64 KiB，stderr 直接丢弃。超时、输出超限、任意层级的重复 JSON 键、`NaN`/`Infinity` 非标准常量，或 worker 输出缺失、格式错误、重复、乱序、多余，及 PASS 元数据与场景已知答案不符都会标为 `FAIL`。报告会记录调度参数。异常报告省略第三方异常原文，只保留异常类型和安全摘要，以免本机路径出现在 CI 日志中。

## 如何读结果

- `PASS` 只表示写操作完成，读回的 shape、dtype 和每个值都与已知答案完全一致。
- `FAIL` 表示读回值不同、任意异常使写入结果无法验证、场景超时、工作进程异常退出、输出超限或结果协议无效。即使异常看似来自上游的安全拒绝，本版也不会将异常判为通过。
- 退出码 `0` 表示所有场景均通过；`1` 表示至少有一个风险或无法验证的场景（包括场景内异常、超时或工作进程失败）；`2` 表示命令级错误，例如参数解析、依赖加载失败，或无法归入单个场景的未处理错误。普通场景错误会记为 `FAIL` 并返回 `1`。

ChunkFence 不会尝试自动修复发现的问题。根据具体场景检查依赖版本，并查看对应上游项目的修复状态。

## 最新本地验证

2026-11-20 在 Windows、CPython 3.12.13、NumPy 2.5.5、Dask 2026.8.0、Xarray 2026.9.0 和 Zarr 3.4.2 上，27/27 个 unittest 通过；Ruff 0.17.5 lint/格式、`compileall`、离线 wheel/sdist 构建、精确分发清单校验、安装后 wheel 测试与 `uv pip check` 全部通过。一次默认三次的安装后 CLI 运行中，三个风险场景各 3/3 为 `FAIL`，Dask 对齐控制 3/3 精确匹配；命令返回 `1`，符合已观察到的风险结果。该报告是单台 Windows 环境的一次快照，依赖版本和调度会影响结果。GitHub Actions 已配置但尚无托管运行结果。受限沙箱可能阻止 Python asyncio 所需的本机 socketpair，因此需在允许本机进程通信的环境中运行。你可以按上面的命令在自己的环境复核。

## 首版场景

| 场景 | 检查内容 |
|---|---|
| Xarray rectilinear append | 追加后原有值与新值都必须精确读回；任何异常都表示本次写入结果无法验证。 |
| Xarray `shards="auto"` | 自动分片路径必须成功写入并精确读回；任何异常都失败。 |
| Dask 错位 chunks | 错位写入必须成功写入并精确读回；任何异常都失败。 |
| Dask 对齐控制 | 必须成功写入且所有值精确读回；异常或跳过均失败。 |

这些场景的参数布局根据公开报告复现：[Xarray #11674](https://github.com/pydata/xarray/issues/11674)、[Dask #12583](https://github.com/dask/dask/issues/12583)。ChunkFence 重新编写测试代码，自行生成小型输入数据与 known-answer 断言；没有复制上游实现、测试代码或 issue 附件。

## 开发与测试

```powershell
python -m pip install -e ".[dev,check]"
python -m unittest discover -s tests -v
```

贡献前请阅读 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 范围限制

目前只验证列出的本地临时存储路径，不验证 Zarr v2、S3/GCS/HTTP、NFS、多进程或任意 pipeline。这个检查器不能替代应用级的输入/输出对照、备份、恢复演练、上游测试或人工科学审查。

## 许可证

本项目按 MIT License 发布，全文见 [LICENSE](LICENSE)。
