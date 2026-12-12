# AT-030 · 隔离混合负载和耐久证据

探针使用真实 FoundationDB 单进程、签名 AWS SDK 和目录模拟介质。各并行通道执行 PUT、HEAD、短 Range、GET、归档、冷态拒读与召回。归档阶段用可控屏障重叠两个申请，核对第二个申请被拒、权威提交事件只有一条、介质上只有一对对象和清单。归档后移除本轮热副本，再通过召回读取原始内容。测试数据由种子确定，大小轮转为 4 KiB、64 KiB 和 1 MiB。定期复用失败同步、损坏清单、损坏数据的隔离故障探针。

## 短跑与续跑

需要 Linux `/proc`、Python 3.11、[S3 探针依赖](../poc_s3/requirements.txt)与 [FDB 7.4.8](https://github.com/apple/foundationdb/releases/tag/7.4.8) 的 `fdbserver.x86_64`、`fdbcli.x86_64` 和 `libfdb_c.so`。在仓库根目录运行。

```sh
work=$(mktemp -d)
export LD_LIBRARY_PATH=/path/to/fdb
python3.11 -u -m tests.poc_endurance.runner /path/to/fdb "$work/report" --workers 3 --cycles 2
python3.11 -u -m tests.poc_endurance.runner /path/to/fdb "$work/report" --resume --workers 3 --cycles 4
```

`campaign.json` 固定种子、并发度、对象谱、包版本和程序/二进制摘要。每轮完整校验后原子写入 `cycles/NNNNNNNN.json`，保存请求耗时、前后和过程峰值 RSS、文件描述符、线程数、未完成通道数、故障信号、介质/召回相对路径、长度和 SHA-256。每轮退出前核对探针 Python 线程归零。原生 FDB 线程和句柄作为观测值逐轮记录。会话状态、源提交和失败位置见 `sessions/`。

`--resume` 复核全部成功轮保留的模拟介质、清单、召回字节、并发通道、请求及应有的故障记录，从下一轮继续。针对每通道独立重建种子数据校验值，且同一轮的证据须来自同一个尝试目录。完整性校验失败时，在启动 FDB 和创建新会话前拒绝续跑。旧版活动目录保留用于审计，新版格式从新活动开始。每次调用使用新建的隔离 FDB，续跑证明的是证据边界和历史样本完整性。中断或失败轮记录在 `attempts/`，重新执行另建目录。并发写同一报告根会被拒绝。默认保留上限 256 MiB，`--max-bytes` 可调整模拟数据预算；达到上限前安全停下，并以退出码 2 表示本次目标未完成。该预算计算保留的模拟数据和清单字节，日志、文件系统额外开销和 FDB 进程自身资源另行观察。

`--run-seconds` 按 FDB 就绪后的时间限制本次运行，在完整轮次之间停止；可与 `--cycles` 合用，先达到的条件结束运行。`--pause` 控制轮次间隔。正式 168 小时验收须另具备真实多节点与介质、约定负载与容量增长、物理故障注入、冻结的性能阈值和资源趋势审查。本探针只提供隔离软件证据。
