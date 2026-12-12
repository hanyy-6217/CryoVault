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

node94 的 900 秒隔离试验使用以下参数。为每次运行单独创建报告根，并给保留数据、文件系统开销和隔离 FDB 预留空间。

```sh
python3.11 -u -m tests.poc_endurance.runner /path/to/fdb "$work/report" \
  --workers 4 --fault-every 2 --run-seconds 900 --max-bytes 1000000000
python3.11 -m tests.poc_endurance.summarize "$work/report" > "$work/summary.json"
```


## 进程异常退出与检查点续跑

```sh
python3.11 -u -m tests.poc_endurance.crash_probe /path/to/fdb
```

故障探针在独立进程组启动测试 FDB 和驱动进程，分别在第二轮检查点落盘前后只向驱动进程发送 SIGKILL。探针使用 Linux pidfd 确认从属 FDB 进程退出，进程组仅用于清理失败用例。启动器会在执行测试二进制前设置父进程退出信号，并在设置前后检查测试进程的所有者。仍持有独占锁的会话无法被接管。[Linux 父进程退出信号](https://man7.org/linux/man-pages/man2/PR_SET_PDEATHSIG.2const.html)续跑先校验已落盘的轮次和全部历史会话范围，再将遗留会话记录为 `owner_lost`。其结束时间表示下次成功获取锁的观测时点。续跑保留全部尝试的文件和容量计量，从下一未完成轮开始。落盘前中断的尝试保留证据，重新执行另建目录；落盘后终止时复用已校验的轮次。两个场景均重新汇总字节和事件计数。可维护的续跑边界依赖测试文件、检查点及私有锁的持久性。

## node94 三分钟混合负载延迟观测

隔离单 FDB 和目录模拟介质，四通道、60 轮，各操作 240 个成功样本。以下按 nearest-rank 统计，单位为毫秒。样本混合 4 KiB、64 KiB 和 1 MiB。归档计时包含故意重叠的重复申请及模拟同步，Restore 请求计时覆盖请求获确认，完整召回另有读回和校验。正式负载由 G6 独立验收。

| 操作 | P50 | P95 | P99 | 最大 |
| --- | ---: | ---: | ---: | ---: |
| PUT | 1088.853 | 1199.310 | 1265.790 | 1308.403 |
| HEAD | 14.606 | 31.075 | 120.975 | 151.637 |
| GET | 16.550 | 38.045 | 134.339 | 143.324 |
| RANGE | 12.061 | 22.793 | 30.429 | 35.309 |
| ARCHIVE | 118.364 | 244.422 | 343.183 | 345.289 |
| RESTORE 请求 | 18.904 | 104.344 | 198.166 | 293.538 |
| GET 召回数据 | 10.478 | 22.616 | 33.642 | 45.305 |

## 结束后复验报告与计算指标

```sh
python3.11 -m tests.poc_endurance.summarize "$work/report" > "$work/summary.json"
```

汇总工具使用共享锁，活动运行写入时拒绝生成摘要。它重新校验每个被确认周期的语料、介质和召回字节、清单、对象与故障记录，同时核对会话范围、保留文件数量和大小。会话未完成、周期重叠或缺失、已确认的内容损坏时退出非零，未通过的读回不产生统计。每次会话独立输出最近秩延迟、收尾与峰值资源及样本数。资源峰值是采样观测；各周期耗时之和仅包含周期工作，不含启动和间隔。保留 `artifact_cap`、`interrupted` 和 `failed` 等结束原因，供验收时核对实际结束条件。
