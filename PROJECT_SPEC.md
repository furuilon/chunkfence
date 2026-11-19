# ChunkFence：项目范围

## 用途

ChunkFence 是一个本地命令行 smoke check。它用小型、确定性的合成数组，检查调用者当前 Python 环境中的 Dask、Xarray 和 Zarr 组合，在有限的 chunk、shard 与 append 路径中能否把已知值完整写出并读回。

## 用户流程

用户在目标环境安装项目并运行 `chunkfence run`。命令报告 Python 发行包版本、每个场景的状态、读回差异或异常类型，以及可选 JSON 结果。返回码用于 CI：所有场景均精确读回时返回 0；发现数据风险或无法验证的场景时返回 1（包括场景内异常、超时或工作进程失败）；命令级错误返回 2，例如参数无效、依赖加载失败，或无法归入单个场景的未处理错误。普通场景错误会记为 `FAIL` 并返回 1。

## 检查范围

首版固定覆盖：

1. Xarray 打开具有 rectilinear chunks 的 Zarr v3 store 后追加数据。
2. Xarray 使用 `shards="auto"` 写入 Zarr v3。
3. Dask source blocks 与输出 Zarr chunks 错位的写入。
4. Dask 对齐写入正向控制。

风险场景重复运行以增加发现并发问题的机会；并发 scheduler 显式设为 `threads`。所有数组值和预期答案由测试程序生成。

## 数据与副作用

- 每次运行只使用固定大小的内存数组与新建的系统临时目录。
- 每个 Zarr store 在场景结束后删除；命令不接收用户数据路径，不扫描当前仓库。
- 每个场景及其重复项在独立子进程内运行，单场景限制 15 秒；超时后父进程终止子进程并清理临时根目录，报告该场景 `FAIL`。
- Dask 使用两个 `threads` worker；Zarr 的异步并发和内部线程池各限制为两个，并写入 JSON 环境摘要。
- 不访问网络、云凭据、远程对象存储、服务或账户。
- JSON 报告写到标准输出；首版不提供文件输出参数。异常原文不写入报告，以免第三方依赖消息泄露本机临时路径；报告仅记录异常类型和安全摘要。

## 结果规则

- **PASS：** 写操作成功且原生 Zarr 读回与独立 known-answer 数组的形状、dtype 和每个值全部一致。
- **FAIL：** 任何场景出现异常（即使 store 未变化，也无法确认该场景写入正确）；超过 15 秒；工作进程提前退出或返回无效结果；正向控制未能成功写入并读回；风险场景静默读回不同值；或异常前已修改 store。首版不把异常消息作为安全拒绝的通过依据。
- 缺少依赖、环境/运行异常或无法判断的情况不得伪装为 PASS。

## 明确不做

首版不做通用 Zarr 格式校验、Zarr v2 完整性判定、任意数据集比较、用户生产工作流验证、远端存储测试、性能基准、写入保护 wrapper、自动修复、上游库替代、数据备份或正确性担保。

## 依赖与平台

首版采用 Python 3.11 及更新版本，依赖 NumPy、Dask Array、Xarray 和 Zarr-Python。项目在 Windows、Linux、macOS 的普通临时本地文件系统上运行；只有实测并纳入 CI 的组合才可标为已验证。对 NFS、对象存储、并行文件系统和其他 Zarr store 的兼容性不在当前声明范围。

## 问题来源

- Xarray [#11674](https://github.com/pydata/xarray/issues/11674)：rectilinear append 与 `shards="auto"` 的静默读回损坏报告。
- Dask [#12583](https://github.com/dask/dask/issues/12583)：chunk/shard 与分布式输入块错位时读回损坏报告。

上述问题报告是测试场景来源，不是由 ChunkFence 维护或修复；候选上游补丁与修复发布状态应在每次发布前复核。
