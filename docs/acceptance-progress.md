# CryoVault v6.2.1 开发验收记录

本轮已完成 CV-003 的只读设备发现切片、node94 的部分介质验收、CV-007 Manifest 候选、本地 Staging 和 CR4-001 部分事务验证。整体产品验收与三个 P0 门禁仍待完成。

## CV-003 · LTO-9 真机盘点

| 验收项 | 结果 |
| --- | --- |
| Linux 驱动和机械手路径枚举 | 通过。已在 node94 运行 `cryovaultctl inventory`，按 WWID 发现三组驱动器和两组机械手。 |
| LTO-9 多路径归并 | 通过只读盘点。两条 LTO-9 路径 `st2/st3` 报告相同驱动器 WWID，两条对应机械手路径 `sg6/sg10` 报告相同机械手 WWID。测试另覆盖缺失 WWID 和冲突属性。 |
| 槽位状态 | 机械手只读状态显示 LTO-9 驱动为空。槽内见 LTO-9 介质，但没有专用测试卷授权记录。 |
| 物理占用 | 本机未见目标设备上的打开句柄或 LTFS 挂载。PR IN 显示驱动器有 Exclusive Access 保留，持有方 FC WWPN 与 node94 本地发起端不同。机械手未报告保留。 |
| POC-1/2 | 仅验证了 PR 能力和持有状态查询。保留归属和安全释放尚待核实；接管、安全写入、LTFS 掉电恢复与读回未执行。 |

开发验证只读取 sysfs、机械手状态和 PR IN。未更改 PR，未加载、写入或格式化介质。实际进程占用和持久保留须分别查证。只读归并结果用于盘点，驱动与机械手稳定映射和接管仍须 HAL 真机验收。[Linux SCSI Tape Driver](https://docs.kernel.org/scsi/st.html) · [sg_persist](https://github.com/hreinecke/sg3_utils/blob/master/doc/sg_persist.8)

接手新环境时，先执行 [只读预检脚本](../tests/hardware/lto-preflight.sh)列出磁带、机械手与本机 FC 发起端。按各节点实际映射传入驱动与机械手的 `/dev/sgN`，查询 PR 状态及槽位；脚本不变更保留或介质。每个节点单独核对设备身份，设备编号不能跨节点复用。

## node94 · 带库交接后的实测

- 三节点地址用于核对原交接背景，当前硬件开发与操作在 node94。复测时 LTO-9 原有异地主机的 PR 已释放。驱动和机械手分别完成单发起端 REGISTER、Exclusive Access RESERVE、RELEASE 和取消注册，均在新查询中确认无保留。多发起端抢占及故障注入未执行。[PR 生命周期探针](../tests/hardware/pr-lifecycle.py)
- 仅测试已授权的 `RC0018L9`。驱动报告 5% RH 和 Drive humidity TapeAlert，操作者授权本次单卷例外。库挂载使用独立 LTFS 工作目录；已有 LTFS 的测试卷追加一个 32 MiB 专用文件，完成显式 `leadm tape sync`，未覆盖已有文件或格式化介质。
- LTFS 卸载后，机械臂将测试卷退回原槽；以新工作目录、只读方式重新挂库。回读 SHA-256 为 `a9f1b6a910af5fa81e6ae2ff51f6dc24433fba21c1788a9a6afadf69072e48c6`，与写入样本一致；最终已退出 LTFS，驱动空载，测试卷返回 7 号槽，机械手和驱动均未保留 PR。告警例外仅覆盖该次指定写入。[LTFS 同步文档](https://www.ibm.com/docs/en/storage-archive-le/2.4.6?topic=tips-sync-operation) · [IBM TapeAlert 标志](https://www.ibm.com/docs/en/ts4300-tape-library?topic=flags-tapealert-supported-by-drive) · [LTFS 验证脚本](../tests/hardware/ltfs-smoke.sh)
- 平滑卸载、实际退带和重挂回读是本轮持久化证据。掉电、脏卷恢复、异常同步和真实故障隔离仍待 POC-1/2。第二盒 LTO-9 未进入写入测试，也未执行 POC-5 的单驱动双带复制。

## 本地基础开发

[CV-007 Manifest 候选](../format/manifest/README.md)有独立生成的黄金样本和拒绝截断、溢出及未知格式的测试，介质格式仍待 ADR-005 冻结。CV-008 本地 Staging 覆盖文件同步后以内容摘要发布、并发重试、损坏文件拒绝和输入中断。共享存储上的耐久性、FDB 命名空间接入及回收契约仍须专项验证。

- [CV-004 C++ Worker](../worker/README.md)的 CMake 构建、进程隔离和 Go 到 C++ 的 Unix socket 测试通过。Tape Worker 停止后 Changer Worker 继续可查询。用 Rocky Linux 9 构建的独立 Worker 已在 node94 真机经 Go CLI 读出 LTO-9 两条路径及机械手两条路径，测试后进程和 socket 均已释放。两者当前只导出盘点和健康接口。
- node94 的 `NTPSynchronized` 为 `no`，测得其墙钟比开发执行机约慢 40 秒。单主机试验以单调时钟为准，多节点验收前须核验时钟同步，避免混用两台机器的日志时间。

## POC-4 · 本地 FoundationDB 事务

[探针](../tests/poc4/fdb_probe.py)启动独立的单节点内存 FDB，仅绑定回环地址，使用临时目录，退出时回收自身进程。运行环境为 FoundationDB 7.4.8 服务端、客户端原生库及同版 Python 绑定，API 740。验证版本只用于本轮试验。

| 场景 | 已观测 |
| --- | --- |
| P4-01/09 代表性子集 | 验证 1、1,000、10,000、50,000 成员，分别在 1、2、16 卷配置下采样。最终发布事务近似大小分别为 1,083、1,343、4,983 字节，同卷数下四种成员数一致。12 次实测发布约 2.4–17.5 ms。抽样位置在同读点发布前不可见、发布后可解析，17 卷在探针入口拒绝。 |
| P4-03/04/06/07 代表性子集 | 每种顺序 20 次。模拟已提交后响应丢失，经同一归档操作返回原赢家；真实 FDB 冲突阻止失效 Attempt 发布或覆盖已提交赢家。关闭准入先通过则发布失败；发布先通过时卷引用保留。额外 20 次 GC 换主测试保留获胜位置。 |
| P4-11 代表性子集 | 真实 FDB 冲突验证 HELD 转 RUNNING 与关闭准入的两种顺序，各 20 次。迁移解除原卷引用后，读占用仍单独保留，设备命令通过模拟状态表示。 |
| P4-13/14 代表性子集 | 实验验证 Versionstamp 的提交顺序与检查点读版本边界。 |

未覆盖完整 P4-01～P4-14，尤其是全量成员核验、真实提交结果未知注入、挂载后读命令排空、HAL 实际封存凭据、异地缺页和裁剪演练。该试验不关闭 CR4-001 或 POC-3；其余 P0 仍以 [研发计划](development-plan-v6.2.1.md) 的验收门禁为准。

### 复现

从 [FoundationDB 7.4.8 发布页](https://github.com/apple/foundationdb/releases/tag/7.4.8)取得 Linux amd64 的 `fdbserver.x86_64`、`fdbcli.x86_64` 和客户端共享库，按发布校验值核对。安装同版 Python 绑定，确保运行时可以加载 `libfdb_c.so`。将可执行文件置于同一个本地目录后运行：

```sh
python3 -u tests/poc4/fdb_probe.py /path/to/fdb-release
```

加 `--races-only` 可仅运行竞态及版本边界试验。完整运行输出按测试环境保留，仓库正文只存放摘要。

## POC-3 · 单机多进程预验证

[FDB 进程故障探针](../tests/poc3/fdb_ha_probe.py)使用与 POC-4 相同版本的依赖，在回环地址上启动临时 Coordinator 和数据库进程。各进程用不同的逻辑 zone。试验只杀停本次创建的本地进程，退出时清理其余试验进程。

| 配置及故障 | 结果 |
| --- | --- |
| 3 进程、3 Coordinator、triple memory；分别杀停任一进程 | 健康基线报告可用性容忍 0 zone。三组试验都在 20 秒内未恢复读写，重启后 16 条故障前记录均在。未达到 5 秒目标。 |
| 5 进程、3 Coordinator、triple memory；分别杀停三个 Coordinator 所在进程 | 健康基线报告可用性容忍 1 zone。首次确认读写分别为 5.374、4.526、4.673 秒，故障前 16 条记录均在。一组超过 5 秒目标。 |

这是单机进程故障采样，不能证明物理节点、网络分区、角色布置、副本重建或生产 RTO。三节点部署是否可用仍须在计划中的真实拓扑逐角色验证。

## 删除与灾备的辅助验证

- [版本引用探针](../tests/poc_versions/fdb_reference_probe.py)在真实单节点 FDB 分别使用 Staging 和 Tape 两个数据源的模型，验证覆盖与 Delete Marker 保留历史、共享引用阻止回收、legal hold 拒绝永久淘汰，以及 pin/GC 两种提交顺序各 20 次。实际 S3 协议与物理回收尚未执行。
- [恢复探针](../tests/poc_recovery/replay_probe.py)的 5 个模型用例通过，覆盖缺页、断链、未证实后缀隔离和归档事件不创建逻辑版本。[异地确认探针](../tests/poc_recovery/fdb_watermark_probe.py)在同机两个隔离 FDB 实例上独立验证前序缺失、缺页与损坏页阻止确认、重复确认冲突以及已淘汰版本不复活。异地部署、恢复故障注入和真实介质对账仍待验收。

## S3 上传到召回 · 单对象联调

[运行与协议范围](s3-lld-upload-recall.md) 已入库。开发机和 node94 分别使用隔离的 FoundationDB 7.4.8 与目录模拟介质，通过 AWS SDK 签名 PUT、HEAD、热读取、归档后冷态拒读、异步 RestoreObject 和召回后 SHA-256 回读。node94 样本为 8 MiB，召回摘要为 `a1ef26b0d7f4514b36387252fcde4e1aa109c43afeb3204a065648b12b4bfc52`。node94 同时通过错误签名、错误摘要、索引同步失败保留 Staging，以及清单或介质数据损坏时维持冷态等验证。归档后只移除了本轮测试对象的 Staging 文件。[S3 联调 CI](https://github.com/hanyy-6217/CryoVault/actions/runs/48958556368)

首轮真带装载后触发 Drive temperature TapeAlert，试验在写入对象和清单前中止。`RC0018L9` 经正常 LTFS 卸载后返回 7 号槽，驱动空载，驱动和机械手均无 PR。空载复检时 TapeAlert Response 仍返回 `24h=1`，驱动环境日志 `0x10` 参数测得 87°C。默认预检在装带前直接读取 TapeAlert Response 并拒绝该告警。[IBM LTO SCSI 环境阈值与保护行为](https://www.ibm.com/support/pages/system/files/inline-files/%5BAPPROVED%5D%20LTO%20SCSI%20Reference%20GA32-0928-07%20%28EXTERNAL%29.pdf#page=103)

2026-12-12 在 node94 完成 `RC0018L9` 真带单对象联调。操作者授权的温度告警例外仅用于本次试验，通过临时探针应用。AWS SDK 签名上传 8 MiB，写入对象和清单，LTFS 明确报告同步成功，随后以 FDB 事务发布归档。确认冷态 GET 拒读后移除本轮 Staging 文件，退出写挂载，把卷退回 7 号槽，再用独立工作目录以只读方式重挂。新网关实例收到 `RestoreObject` 后从真带读回对象，随后 `GetObject` 返回 8,388,608 字节，与上传样本逐字节一致，SHA-256 为 `ac38058b30a63ad4f2ea11c33c29b6d39336c67cb9a602165bd5b8be8957884b`。

召回验证完成后，LTFS 正常卸载，`RC0018L9` 回到 7 号槽，驱动空载，驱动和机械手均无 PR。`RC0017L9` 保持在原进出槽。温度告警例外仅适用于此次验收。本次结果覆盖单对象真实介质数据路径，生产网关、HA 和 P0 关闭仍以相应研发门禁为准。
