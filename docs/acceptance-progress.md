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

## v1.1 核心引擎 · 基础实现复验

2026-12-12 按 [v1.1 实施台账](v1.1-implementation-tracker.md) 验证以下范围。

| 任务 | 证据 | 仍待验证 |
| --- | --- | --- |
| CV-004 本地操作日志 | node94 复跑 20 轮。先耐久记录意图，再识别相同 ID 和指纹，重开后终态缺失仍返回 UNKNOWN。并发重放只有一次新意图，旧终态不会被覆盖。 | C++ Worker、命令队列、多节点及设备对账接入。[复现](../internal/operation/README.md) |
| CV-006 配置发布 | 开发机的隔离 PostgreSQL 17.12、FDB 7.4.8、etcd 3.6.17。真实约束冲突使期望代次、配置及 Outbox 原子回滚。FDB 重试复用稳定发布凭证，旧版本不能回退生效策略。etcd 以 ModRevision CAS 拒绝旧 owner。 | Patroni 严格同步、三物理节点、真实隔离和生产容量。[复现](../tests/poc_control/README.md) |
| CV-007 双语言 Manifest | Go 和 C++ 共用候选页黄金样本。C++ 在 Rocky 9、ASan/UBSan 和 node94 验证正常解析、截断、长度溢出、版本及编码异常拒绝。 | 正式容器格式、跨页根与离线救援，待 ADR-005 联审。[复现](../format/manifest/README.md) |
| CV-008 Staging 预约 | node94 复跑 20 轮。进程内预约覆盖类别和租户额度、恢复预留、高低水位、并发与校验写。 | 持久账本、重启对账、共享后端与实际删除。 |
| CV-011 可重复故障 | node94 复现真实本地 Staging 持久化前后中断，同内容重试只留下一个字节一致的内容文件。 | FDB/GC 与实际 Worker 级故障接入。[复现](../internal/faulttest/README.md) |
| CV-012 库存对账 | 用 node94 的只读 WWID 和机械手状态核对，`RC0018L9` 匹配验收池与 7 号槽；`RC0017L9` 报告为未绑定。单测覆盖跨库漂移和冲突快照。 | 池配置持久化、实际库间迁移及权限。 |
| CV-013 调度分配 | node94 双驱动、四卷模型复跑 20 轮。验收资源原子认领、等待提升、驻留限制、反序资源申请和库存变动。 | 实际多驱动吞吐与公平性、持久化队列。[复现](../internal/scheduler/README.md) |
| CV-014 Range 与到期 | node94 以真实 FDB 和模拟介质验证 8 MiB 对象的闭区间、后缀和单端字节请求，响应为 `206` 且内容一致。越界 Range 拒绝，冷态及召回到期后仍拒读。 | 生产协议、共享缓存及实际介质下的到期和 Range 复验。 |
| CV-014 LIST 与 Multipart | node94 以真实 FDB 和 SDK 签名验证前缀、分页、错误 ETag、乱序、过小的非末段和逻辑超限。完成前中断保持不可见；完成应答丢失后重试取得原 ETag；并发取消在先时完成事务发生冲突，完成在先时保留对象。 | 生产级分段容量回收和恢复对账。临时分段与未发布候选文件随探针目录回收。 |
| CV-019 传输断点 | node94 在本地套接字中注入半帧断线，以 SQLite spool 的耐久检查点续传，检查错误 epoch/摘要、有限窗口背压及取消。 | 双主机、mTLS、FDB 与磁带确认、实际双驱动死锁验收。[复现](../tests/poc_dataplane/README.md) |
| CV-020 安全准入 | node94 复跑 20 轮。覆盖权威存储或镜像失联、旧 epoch、读取镜像时发生停止、重复 roster、旧 Worker session 和延迟确认。确认必须绑定节点、Worker、会话及 Stop Epoch。 | 接入真实持久停止事务和命令队列，验证授权、物理隔离和受控恢复。 |

## POC-4 · node94 FoundationDB 事务与故障注入

2026-12-12 在 node94 执行 P4-01～P4-14 的 PoC 场景。三组探针使用独立键域、FoundationDB 7.4.8 服务端及客户端、API 740、Python 3.11.13。单进程内存集群仅绑定回环地址，异地确认模型使用第二个独立本机 FDB 实例。测试读事务与写事务分离，硬件凭据和读队列证明由夹具提供。

| 用例 | node94 验收证据 |
| --- | --- |
| P4-01/09 规模与预算 | 1、1,000、10,000、50,000 个成员分别在 1、2、16 卷配置下全部核对。旧 read version 在提交后仍不可见，新读点解析全部成员。三个卷数组的最终事务近似大小分别为 1,083、1,343 和 4,983 字节。同卷数下四个规模读数一致。小规模样本分别比对发布前后键集合，变化仅为 Attempt 状态、归档结果和一个提交事件。17 卷拒绝。9 KiB 键和 90,000 字节值的超预算批次返回原生 `2101`，未留下部分写入，拆成三批后写入仍处于候选状态。 |
| P4-01/09 多 Chunk 与大键值 | node94 固定每组 10,000 个对象，比较 1、2、16 卷的单 Chunk、混合 Chunk、混合 Chunk 加大键值。九组核对 629,928 个预写键。拆分 15 个超限候选，最大已提交预写为 237,276 字节。该组权威键编码下，最终事务在 1、2、16 卷分别为 993、1,229、4,533 字节。各卷数内三种配置相同，全部最终提交只变更三个权威键。[逐组证据](development/evidence/node94-p4-chunk-budget-20261213.jsonl) |
| P4-02/04/12 批次、重试与凭据 | 缺批、错批、重复回执、迟到写入、缺卷、六类清单字段变化和八类模拟凭据字段变化均有断言。封存后再变更设备 epoch，旧发布事务发生冲突。B 在相同模拟物理坐标下保持独立索引并成为唯一赢家。 |
| P4-02/12 预写与封存结果未知 | node94 分别采样 160 次。实际 `1021` 中，预写 26 次已提交、7 次首读未提交，封存 20 次已提交、6 次首读未提交。按同一 Attempt 复核并收敛。另通过 20 轮封存前设备 epoch 竞争与不完整索引拒绝测试。[证据](development/evidence/node94-p4-seal-recovery-20261213.json) |
| P4-03 提交结果未知 | 暂停本轮独立 FDB 进程，提交和权威核对均返回原生 `1031`。恢复后按稳定指纹查询，并在仍待定时以同 Attempt 重试。另用 FDB 客户端原生故障开关运行 160 个独立意图，最终故障复跑中观察到 `1021` 对应实际已提交 24 次、仍待定 5 次。所有命中的故障意图恢复后各保留一个获胜 Attempt 和一个事件，指纹变化拒绝复用。 |
| P4-05/06 覆盖、GC 及接管 | 旧、新版本的两种发布顺序各 20 次，当前版本保持为新版本，两个版本的位置均可单独查询，竞争槽位认领只通过一个。GC 提交前中断并换主执行 20 次，旧主写入冲突，进度与删除同事务提交，外来目录项进入隔离，获胜位置保留。 |
| P4-06 十六卷发布与撤销竞争 | node94 每种顺序 20 轮。发布先赢时回收零删除，撤销先赢时旧发布冲突。获胜引用缺失、回收换主和单卷未决占用均阻断旧事务。跨卷外来目录只触发隔离标记。[逐轮证据](development/evidence/node94-p4-multivolume-gc-20261213.jsonl) |
| P4-05 / AT-031 签名三版覆盖 | node94 使用真实 FDB 和 AWS SDK，顺序、反序发布各 20 轮。在途 HEAD/GET 固定于 V2，新请求读取 V3，历史版本内容仍可读取。120 次发布各修改三个权威键。[版本与提交记录](development/evidence/node94-p4-signed-overwrite-20261213.jsonl) |
| P4-07/11 排空与读占用 | 两种提交顺序各 20 次，并另用 10 个种子安排发布、Attempt 接管和关闭准入并发。旧槽切换、错误卷身份及过期 Worker 阻止开启读取。模拟租约失效保留读占用，队列隔离证明和引用检查都通过后才允许记录格式化意图。 |
| P4-07 十六卷发布与排空 | node94 完成两种提交顺序各 20 轮，UUID、代次及设备 epoch 变更各类均覆盖。发布先到时有效引用阻止意图；排空先到时旧发布原生冲突。单卷读占用或未决 I/O 使模拟意图事务冲突，证据齐备后仅锁定所选卷。[逐轮证据](development/evidence/node94-p4-multivolume-guard-20261213.jsonl) |
| P4-08/13 事件与派生状态 | 在同一 FDB 提交版本内验证两个事件的顺序。注入乱序、重复、缺页、页面损坏、提交前中断及消费进度写冲突。权威副本位置切换使在途旧事务返回原生 `1020`；重放原子记录旧事件失效和消费游标，无旧位置任务，新事件只生成一条当前复制任务。 |
| P4-10 响应过期及位置退役 | 独立清除响应缓存，验证截止前重建同一结果、截止后拒绝重开。依次核对有效槽、在途读、卷占用和恢复依赖四项阻断，清除最后一项后才允许退役并保留墓碑。 |
| P4-14 确认、重放与裁剪 | 核对快照的 FDB 读版本边界。后到前序、缺失或损坏页阻止确认，补齐后回放保持已淘汰版本不可见。用独立事务验证源端裁剪受确认水位和检查点约束，落后游标要求重新初始化。 |

| 卷数 | 最终事务近似字节 | 1 个成员 | 1,000 个成员 | 10,000 个成员 | 50,000 个成员 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,083 | 3.5 ms | 3.8 ms | 3.8 ms | 3.8 ms |
| 2 | 1,343 | 4.5 ms | 4.1 ms | 4.1 ms | 4.0 ms |
| 16 | 4,983 | 82.1 ms | 9.6 ms | 9.7 ms | 10.2 ms |

每格记录一次最终事务从构建到取得提交回执的墙钟耗时。以上为节点样本，不作为生产延迟分位数。

### 复现与证据边界

从 [FoundationDB 7.4.8 发布页](https://github.com/apple/foundationdb/releases/tag/7.4.8)取得 Linux amd64 的 `fdbserver.x86_64`、`fdbcli.x86_64` 和客户端库，核对发布校验值。安装同版本 Python 绑定，使运行时可以加载 `libfdb_c.so`。从仓库根目录运行。

```sh
export LD_LIBRARY_PATH=/path/to/fdb
python3.11 -u -m tests.poc4.fdb_probe /path/to/fdb
python3.11 -u -m tests.poc4.fault_probe /path/to/fdb
python3.11 -u -m tests.poc4.lifecycle_probe /path/to/fdb
```

`fdb_probe` 的 `--races-only` 可跳过规模采样。node94 运行输出保留在开发执行机的测试记录中。FDB 客户端故障开关仅在测试子进程中启用。[FoundationDB 7.4.8 客户端故障注入实现](https://github.com/apple/foundationdb/blob/7.4.8/fdbclient/NativeAPI.actor.cpp)

本轮结果覆盖真实 FDB 与测试夹具。实际 HAL 凭据、设备命令排空、多节点异地灾备、生产编码预算和各条注入的集成复验仍待联审与 QA-PLAN。现有真带 S3 验收提供同步与回读证据。CR4-001 门禁待联合评审结论。

## POC-3 · 单机多进程预验证

[FDB 进程故障探针](../tests/poc3/fdb_ha_probe.py)使用与 POC-4 相同版本的依赖，在回环地址上启动临时 Coordinator 和数据库进程。各进程用不同的逻辑 zone。试验只杀停本次创建的本地进程，退出时清理其余试验进程。

| 配置及故障 | 结果 |
| --- | --- |
| 3 进程、3 Coordinator、triple memory；分别杀停任一进程 | 健康基线报告可用性容忍 0 zone。三组试验都在 20 秒内未恢复读写，重启后 16 条故障前记录均在。未达到 5 秒目标。 |
| 5 进程、3 Coordinator、triple memory；分别杀停三个 Coordinator 所在进程 | 健康基线报告可用性容忍 1 zone。首次确认读写分别为 5.374、4.526、4.673 秒，故障前 16 条记录均在。一组超过 5 秒目标。 |

这是单机进程故障采样，不能证明物理节点、网络分区、角色布置、副本重建或生产 RTO。三节点部署是否可用仍须在计划中的真实拓扑逐角色验证。

## 删除与灾备的辅助验证

P4‑14 重连复测覆盖目标进程暂停、已确认清单页缺失和跨边界重发。node94 的隔离 FDB 在补页前保持源确认和裁剪水位，修复后只裁剪符合门槛的前段。[结构化证据](development/evidence/node94-p4-dr-reconnect-20261213.json)

P4‑14 将原生 `1021` 注入拆为目标确认与源收讫两处。node94 每处采样 120 次，目标确认有 17 次首读已提交、4 次未提交；源收讫有 16 次已提交、4 次未提交。所有样本按原范围对账，未提前裁剪。[实测证据](development/evidence/node94-p4-dr-target-unknown-20261213.json)

- **CR4-002。** node94 使用真实 FDB 和 AWS SDK SigV4，验证覆盖、Delete Marker、历史版本 GET/HEAD、移除标记后恢复 head、保留期与 legal hold。旧 head 永久删除与同名覆盖竞争时，过时删除事务发生 FDB 冲突。模拟 Staging GC 和 Reclaim 共用版本引用、读占用、恢复依赖的检查。取消领取后仍可重试，领取成功后相同操作只返回原结果。既有引用探针以两个数据源各重复验证两种占用次序 20 次。[签名 S3 探针](../tests/poc_versions/s3_version_probe.py) · [引用探针](../tests/poc_versions/fdb_reference_probe.py)
- **CR4-003。** node94 上两个独立的 FDB 实例验证源端检查点和事件事务，注入缺失前序、缺失格式化结果页、事件摘要损坏、重放提交前中断和重复重放。缺页时逻辑水位停在 15，补齐后到 18。被淘汰版本保持不可见，存续版本的目标位置与源状态一致，卷代次只在确认结果后从 1 变为 2。仅在主站 Staging 的字节、错误介质代次及撤销的审批均阻止解禁。五个纯模型场景与独立 FDB 异地确认探针复验通过。[灾备探针](../tests/poc_recovery/disaster_probe.py) · [异地确认探针](../tests/poc_recovery/fdb_watermark_probe.py)

以上为隔离环境证据。格式化和物理回收使用模型；生产共享 Staging、真实设备排空、真实异地字节恢复和 RPO 仍按 [QA-PLAN](qa-plan-v6.2.1.md) 验收。CR4-002 与 CR4-003 待联合评审。

## CR4-005 · node94 容量预采样

[容量探针](../tests/poc3/capacity_probe.py)分别启动独立单节点 FDB SSD 引擎，写入 10,000 个对象的确定性样本 KV，包含版本、Chunk、`bnd_obj`、队列、幂等及事件。记录每次采样的数据目录分配字节增量，观测包括日志及引擎开销。

| 每对象版本数 × 每版本 Chunk 数 | 写入 KV 总数 | 编码字节/对象 | 最后一次分配字节增量 |
| --- | ---: | ---: | ---: |
| 1 × 1 | 110,000 | 1,249.7 | 25,272,320 |
| 3 × 4 | 490,000 | 5,446.7 | 71,389,184 |

生产容量矩阵须代入真实版本与 Chunk 分布、各键空间保留期、实际可用 NVMe、目标引擎、生产复制开销、节点故障和扩容余量。终审中的 330 TB 分摊到 60～64 节点，相当于每节点约 5.16～5.50 TB 数据空间，额外运营与故障余量另算。短时单节点样本供校准方法使用，正式容量门禁仍待生产级实测。

## POC-5 · 单驱动分段复制模拟

[分段探针](../tests/poc5/replica_probe.py)使用目录模拟两盒卷与互斥驱动。五个 128 KiB 段逐个预约 Staging、源读、换卷和目标持久化。注入目标持久化后未提交、提交后未清理和目标数据损坏，复跑以稳定段 ID 续传，最终逐段与整对象 SHA-256 均一致。正式验收需要两盒获授权的测试卷，以及已批准的跨节点环境。

## S3 上传到召回 · 单对象联调

[运行与协议范围](s3-lld-upload-recall.md) 已入库。开发机和 node94 分别使用隔离的 FoundationDB 7.4.8 与目录模拟介质，通过 AWS SDK 签名 PUT、HEAD、热读取、归档后冷态拒读、异步 RestoreObject 和召回后 SHA-256 回读。node94 样本为 8 MiB，召回摘要为 `a1ef26b0d7f4514b36387252fcde4e1aa109c43afeb3204a065648b12b4bfc52`。node94 同时通过错误签名、错误摘要、索引同步失败保留 Staging，以及清单或介质数据损坏时维持冷态等验证。归档后只移除了本轮测试对象的 Staging 文件。[S3 联调 CI](https://github.com/hanyy-6217/CryoVault/actions/runs/48958556368)

首轮真带装载后触发 Drive temperature TapeAlert，试验在写入对象和清单前中止。`RC0018L9` 经正常 LTFS 卸载后返回 7 号槽，驱动空载，驱动和机械手均无 PR。空载复检时 TapeAlert Response 仍返回 `24h=1`，驱动环境日志 `0x10` 参数测得 87°C。默认预检在装带前直接读取 TapeAlert Response 并拒绝该告警。[IBM LTO SCSI 环境阈值与保护行为](https://www.ibm.com/support/pages/system/files/inline-files/%5BAPPROVED%5D%20LTO%20SCSI%20Reference%20GA32-0928-07%20%28EXTERNAL%29.pdf#page=103)

2026-12-12 在 node94 完成 `RC0018L9` 真带单对象联调。操作者授权的温度告警例外仅用于本次试验，通过临时探针应用。AWS SDK 签名上传 8 MiB，写入对象和清单，LTFS 明确报告同步成功，随后以 FDB 事务发布归档。确认冷态 GET 拒读后移除本轮 Staging 文件，退出写挂载，把卷退回 7 号槽，再用独立工作目录以只读方式重挂。新网关实例收到 `RestoreObject` 后从真带读回对象，随后 `GetObject` 返回 8,388,608 字节，与上传样本逐字节一致，SHA-256 为 `ac38058b30a63ad4f2ea11c33c29b6d39336c67cb9a602165bd5b8be8957884b`。

召回验证完成后，LTFS 正常卸载，`RC0018L9` 回到 7 号槽，驱动空载，驱动和机械手均无 PR。`RC0017L9` 保持在原进出槽。温度告警例外仅适用于此次验收。本次结果覆盖单对象真实介质数据路径，生产网关、HA 和 P0 关闭仍以相应研发门禁为准。
