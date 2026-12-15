# POC-3 · FoundationDB 角色进程故障

针对 CV-006、CR4-004 和 AT-052，`fdb_role_probe` 在单主机回环地址启动 19 个独立 FDB 7.4.8 进程，配置 3 个 Coordinator、独立进程代号及逻辑 zone、`triple ssd`。通过 FDB 状态确认角色和数据健康后，依次停止仅承担 Storage、TLog、Commit Proxy、GRV Proxy 的进程。Storage 专项选择报告持有数据字节的进程。每次注入后先观察旧进程缺席时的活动角色，再用原数据目录恢复失败进程并确认健康基线。

两个持续客户端以稳定操作 ID 写入并在独立事务中读回。分别记录故障后新建请求的首次读写确认、距故障前最后确认的间隔以及新角色地址出现且活动角色数量恢复的时间。角色观察上限 35 秒。测试结束后按原始操作 ID 独立核对全部已确认记录。已在途请求本身的晚应答不计为故障后新请求的首次成功。

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_role_probe /path/to/fdb
```

使用 `--role storage`、`--role log`、`--role commit_proxy` 或 `--role grv_proxy` 可重复指定角色测试。准备 FDB 7.4.8 AMD64 服务端、CLI、原生库与对应 Python 绑定，核对原始发布校验值。 [FoundationDB 7.4.8](https://github.com/apple/foundationdb/releases/tag/7.4.8) · [FDB 进程角色与 class](https://apple.github.io/foundationdb/configuration.html#guidelines-for-setting-process-class)

## 单机采样

| 被终止角色 | 故障后新请求首次确认 | 确认间隔 | 角色替补 | 旧进程在原目录重新加入后恢复基线 |
| --- | ---: | ---: | ---: | ---: |
| Storage | 0.012 s | 0.047 s | 35 s 内未观察到第四个角色，存活三个，数据状态健康 | 2.575 s |
| TLog | 4.604 s | 4.634 s | 5.135 s | 8.005 s |
| Commit Proxy | 0.021 s | 0.046 s | 6.500 s | 8.935 s |
| GRV Proxy | 4.405 s | 4.432 s | 5.155 s | 8.038 s |

该轮逐一复核了 2,861 条已确认记录。19 个逻辑请求经过客户端透明重试，最多尝试 4 次，终态失败为零。三个非 Storage 的原进程重新加入后保留为备用。读写确认时间与角色补足时间分别记录。

另一次 Storage 专项在角色状态报告目标持有 30,250 字节后终止该进程。故障后新请求首次确认用时 0.037 秒，确认间隔 0.048 秒。35 秒观察内活跃角色保持 3 个、数据状态健康且最小存活副本数为 3。原进程在原数据目录重新加入并恢复 Storage 角色用时 2.608 秒。1,732 条已确认记录全部核对一致。

结果来自单台主机上的逻辑 zone 与 SSD 引擎小数据量场景。集群角色和卷都可共用相同物理设备及 OS。既有 POC-3 三进程及五进程拓扑的超时观测仍适用原记录。AT-052 的 5 秒目标需在正式拓扑中复验并另行记录副本重建、数据重平衡及任一物理节点失效。

## CR4-005 元数据采样

容量探针在隔离的单节点 FDB SSD 引擎上分别装载一版一 Chunk、三版四 Chunk 的确定性样本。每版本计入 `q_arc`、`q_rep`、位置槽、`bnd_obj`、幂等、事件及 Chunk 键。输出逐键空间记录数和编码字节数，并在 8 秒内四次采集已分配磁盘字节增量。每个写事务最多 40 个对象；另核验 200 次 `ns_cur` 点查与最多 100 条的范围读取并记录 P95/P99。批写提交计时只包含 FDB 提交，读取计时包含 FoundationDB 客户端请求与取值。

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.capacity_probe /path/to/fdb --objects 20000
```

| node94 每组对象数 | 版本 × Chunk | KV 数 | 编码字节/对象 | 末次实际分配字节增量 | 批写提交 P95/P99 | 点查 P95/P99 | 百条范围 P95/P99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | 1 × 1 | 260,000 | 1,406.8 | 45,072,384 | 37.257 / 46.780 ms | 0.654 / 0.763 ms | 1.213 / 1.301 ms |
| 20,000 | 3 × 4 | 1,100,000 | 5,922.3 | 261,742,592 | 69.611 / 128.333 ms | 0.766 / 1.416 ms | 1.264 / 1.734 ms |
| 100,000 | 1 × 1 | 1,300,000 | 1,411.4 | 286,416,896 | 45.509 / 60.530 ms | 0.666 / 0.757 ms | 1.225 / 1.741 ms |
| 100,000 | 3 × 4 | 5,500,000 | 5,941.8 | 985,939,968 | 77.923 / 116.017 ms | 0.623 / 0.766 ms | 1.212 / 1.447 ms |

本轮 100,000 对象的两档装载分别用时 71.35 和 247.56 秒，四次间隔采样在各自短窗口内一致。[node94 原始输出](../../docs/development/evidence/node94-fdb-capacity-100000-20261212.txt)

此前旧键布局的 100,000 对象为 1,100,000 KV，末次分配增量 266,690,560 字节。新布局的 50,000 对象为 650,000 KV，末次增量 96,002,048 字节。两次历史三版四 Chunk 样本受 180 秒和 240 秒的测试期限限制。测试进程在共享宿主上运行。分配增量受日志和后台引擎工作影响，短时比值不能用作稳定存储放大。上述操作是编码样本的原生 FDB 读写。真实 PUT、HEAD、LIST、PUBLISH 的系统级延迟、生产 NVMe 及复制、故障预留、扩容重平衡和各容量分档仍待各自实测。

## 单 Coordinator 进程故障

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_role_probe /path/to/fdb --role coordinator
```

独立试验在原 19 个数据角色进程前增加三个 `test` 类 Coordinator，注入前从集群及客户端状态核对健康、进程角色和三成员可达。仅停止没有并发数据库角色的 Coordinator。目标仍停止时，验证同一组三成员有两成员可达并保持仲裁。重新启动原进程后观测三成员重新可达，再逐一读取已确认记录。

node94 本轮新请求首次读写确认用时 0.022 秒，距故障前最后一次确认的间隔 0.038 秒。客户端在 3.645 秒观测到两成员维持仲裁，重启原进程后 2.159 秒观测到三成员均可达。295 条确认记录逐一复核，终态失败为零。初次使用三台 stateless 进程兼任 Coordinator 的试跑因全部承担其他角色而拒绝注入。上述结果来自单物理主机，数据角色与整机失效的结论继续使用对应证据。 [FoundationDB 客户端状态字段](https://apple.github.io/foundationdb/mr-status.html#machine-readable-status)

## Resolver 进程故障

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_role_probe /path/to/fdb --role resolver
```

探针在原 19 进程的隔离 SSD 拓扑中识别 `resolution` 类、仅任 Resolver 角色的进程。node94 的故障后新请求首次确认用时 4.545 秒，前后确认间隔 4.547 秒，另一个 Resolver 替补用时 4.591 秒。数据状态保持健康。原进程以原目录重入后约 10.507 秒恢复到基线，作为备用。473 条已确认记录逐一核对，两条透明重试，最多四次尝试，无终态失败。物理节点故障与生产负载仍按 AT‑052 验收。

## 故障域整组中断

探针将每组八个 FDB 进程绑定到同一个逻辑机器及逻辑区，三组 Coordinator 位于不同的逻辑区。组内进程全部收到终止信号后再统一等待退出。新请求须在全组已停止后发起，RTO 与缺席空档从注入开始计量。TCP 端口可达、FDB 客户端仲裁状态、真实读写确认和数据核对分别记录。试验结束用原目录重启整组，回读全部已确认记录。关闭测试进程后读取故障窗口内的原生恢复事件，按同机墙钟关联到注入时刻；时钟偏移超过 50 ms 时标记诊断不可用。通过判据使用单调时钟与真实读写。早期表中数据沿用对应试验的旧计时起点。另计整个缺席期内确认的故障后请求数及最大确认空档，包括注入后第一条确认之前和停止采样前的空档。空档超过 5 秒、无新确认或客户端终态失败时退出非零。

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_zone_probe /path/to/fdb --zones 3
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_zone_probe /path/to/fdb --zones 4
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_zone_probe /path/to/fdb --zones 4 --target 3
```

`--target` 从 0 起计。四区配置的第 3 区无 Coordinator，用以覆盖仅数据和事务角色所在区的整组中断。

| 环境与拓扑 | 整组缺席期间 | 原目录重入后 |
| --- | --- | --- |
| node94 单物理主机，三逻辑区、24 进程、`triple ssd` | 基线可用性容忍 0 区。两 Coordination TCP 端口可达，未取得 FDB 仲裁状态；25.622 秒缺席窗内无新请求确认，两条请求重试超时。未达到 5 秒。 | 重入后 39.894 秒重新取得健康基线及新请求确认，42 条既有记录全数一致。 |
| 开发机单物理主机，四逻辑区、32 进程、`triple ssd` | 基线可用性容忍 1 区。停止整组后，新请求 2.502 秒确认，确认间隔 2.768 秒，未出现终态失败。 | 重入后 25.048 秒通过健康与读写检查，584 条确认记录全数一致，其中两条经透明重试。 |

根据 7.4.8 的单数据中心副本要求，`triple` 运行需要三个可用机器，须至少四个物理故障域才能在整机失效后继续处理事务。四逻辑区结果供拓扑评审使用，实际设备、网络和数据重平衡仍须实测。[FoundationDB 7.4.8 配置说明](https://github.com/apple/foundationdb/blob/7.4.8/documentation/sphinx/source/configuration.rst#L326-L363)

### node94 四逻辑区逐区复验

每轮新建单主机四区、32 进程的 SSD 集群。各区失效均观测到恢复后的新写读确认及零终态失败。5 秒判据按每区分别计，不能以平均值代替。所有确认记录均在重入后复核。

| 停止逻辑区 | 首次新读写确认 / 最大确认空档 | 确认前后间隔 | 原目录重入恢复基线 | 完整复核记录 | 判据 |
| ---: | ---: | ---: | ---: | ---: | --- |
| 0 | 4.530 s | 4.721 s | 25.822 s | 453 | 通过该子场景 |
| 1 | 9.355 s | 9.575 s | 31.254 s | 298 | 超过 5 s |
| 2 | 5.050 s | 5.119 s | 3.270 s | 499 | 超过 5 s |
| 3 | 5.256 s | 5.456 s | 34.364 s | 377 | 超过 5 s |

第 3 区不承载 Coordinator，缺席窗内采样仍见三个 Coordinator 和仲裁。其余三轮采样有两个 Coordinator 和仲裁。开发机两次对第 3 区分别测得 5.553 和 5.498 秒首次确认。第二轮在注入前观察到目标区承担 Data Distributor、TLog、Ratekeeper、Resolver 和两个 Storage，重入后 404 条已确认记录一致。四逻辑区证据未达到任一故障域均在 5 秒内确认的门槛，生产候选拓扑须继续调校并做物理故障域复验。[node94 原始输出](../../docs/development/evidence/node94-fdb-four-zone-20261212.txt)

### 事务系统恢复分段诊断

在同一四逻辑区改变期望活动 TLog 数，源数据副本模式保留 `triple`。先核对实际活动 TLog 数与放置区，然后逐区停止进程，记录首个恢复状态、可接收提交、恢复重试及客户端首次确认。TLog 目标数是原生 `configure logs` 配置，试验针对独立回环数据库。[FDB 7.4.8 角色配置](https://github.com/apple/foundationdb/blob/7.4.8/documentation/sphinx/source/configuration.rst#L698-L711) · [FDB 恢复阶段](https://github.com/apple/foundationdb/blob/7.4.8/design/recovery-internals.md)

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_zone_probe /path/to/fdb --zones 4 --target 1 --logs 3
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_zone_probe /path/to/fdb --zones 4 --target 1 --logs 4
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_zone_probe /path/to/fdb --zones 4 --target 3 --failure-detection-seconds 2
```

FDB 7.4.8 的传输层在连接持续失败超过 `FAILURE_DETECTION_DELAY` 后标记公用端点不可用。默认值为 4 秒。本实验只在一次性回环集群将该值调为 2 秒。探针检查进程标准错误；启动参数告警视为试验无效。试跑中的小数参数被 FDB 拒绝，对应结果未纳入比较。[传输层失败检测](https://github.com/apple/foundationdb/blob/7.4.8/fdbrpc/FlowTransport.actor.cpp#L892-L902) · [7.4.8 默认值](https://github.com/apple/foundationdb/blob/7.4.8/flow/Knobs.cpp#L288-L292)

| 位置 | 逻辑区 | 活动 TLog 目标 / 检测秒数 | 首个新请求确认 | 最大确认空档 |
| --- | ---: | --- | ---: | ---: |
| node94 | 1 | 3 / 4 s | 5.444 s | 5.444 s |
| node94 | 3 | 3 / 4 s | 5.540 s | 5.540 s |
| 开发机 | 3 | 3 / 4 s | 10.849 s | 10.849 s |
| 开发机 | 1 | 3 / 4 s | 5.546 s | 5.546 s |
| 开发机 | 1 | 4 / 4 s | 4.705 s | 4.705 s |
| node94 | 3 | 4 / 4 s | 5.569 s | 5.569 s |
| 开发机 | 3 | 3 / 2 s | 0.041 s | 1.990 s |
| 开发机 | 3 | 4 / 2 s | 6.063 s | 6.063 s |
| node94 | 1 | 3 / 2 s | 3.588 s | 3.588 s |
| node94 | 3 | 3 / 2 s | 3.561 s | 3.561 s |
| node94 | 0 | 3 / 2 s | 3.176 s | 3.176 s |
| node94 | 2 | 3 / 2 s | 3.587 s | 3.587 s |

4 秒默认检测的 node94 四 TLog 样本在 4.466 秒记录 `tlog_failed`，5.551 秒开始接收提交。2 秒样本中，node94 第 1 区在 2.356 秒记录代理失效后，3.504 秒开始接收提交。开发机四 TLog 样本在 2.393 秒记录 `tlog_failed`，协调状态锁定阶段随后耗时约 3.52 秒。另一个默认三 TLog 样本的恢复事务阶段耗时约 6.30 秒。缩短检测能影响故障发现时间，恢复阶段仍可推高尾延迟。node94 三 TLog、2 秒候选逐区各一轮均低于 5 秒，合计回读 2,144 条确认记录一致。该配置尚需物理故障域及短暂网络故障复验。[原生阶段及确认数据](../../docs/development/evidence/fdb-four-zone-recovery-stages-20261212.jsonl)

开发机按相同的三 TLog、2 秒配置逐区复验，首个新请求确认分别为 2.757、2.612、2.759、6.046 秒。第 3 区失效前承载 Master 和活动 TLog，故障后在 2.380 秒记录 `commit_proxy_failed`，从进入恢复事务到写协调状态间隔 3.495 秒。四轮逐条回读 2,107 条已确认写入，业务终态失败为零。第 0 区从重启到完成健康检查与确认记录复核用了 25.543 秒，另行记录。三 TLog 候选仍出现 5 秒超标，生产拓扑和参数继续等待物理故障域复验。[逐区复验证据](../../docs/development/evidence/fdb-four-zone-three-tlog-repeat-6bf99b0-20261213.json)

## CR4-005 · SSD 分配与静置校准

`capacity_calibration` 在每个「版本 × 每版 Chunk」组合上启动独立的单进程 FDB，使用 7.4.8 将 `ssd` 解析为 `ssd-2` 的开发布局。先测空库，再逐级增加对象，最终等长重写幂等、事件及 `q_arc` / `q_rep` 的值。写入阶段核对实际 FDB 提交版本及各键族的编码字节，逐阶段点查三个对象的全部样本键。重写后应保持同一逻辑键数和字节数。该重写仅用于观察引擎的额外分配及保留页，生产日志裁剪和回收须另行验证。

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.capacity_calibration /path/to/fdb \
  --objects 512 2048 --profile 1x1 --profile 1x4 --profile 3x4 \
  --sample-seconds 1.5 --settle-seconds 25 --report /path/to/new/calibration.jsonl
```

JSON Lines 分别记录 Storage 的 SQLite 与 WAL、TLog SQLite 与 WAL、TLog 队列文件及其他入口的文件系统分配，使用 `st_blocks × 512`。记录写入过程和静置期间的观测峰值、末次分配、同引擎空库差值，以及 FDB 原生 `stored_bytes`、`kvstore_used_bytes`、Storage `durable_version` 和活动 TLog 队列字节。组件独立峰值可能出现在不同采样点，总峰值以同一采样点汇总。

Storage 与 TLog 各自需要连续三个样本的相关计数落在容差内。Storage 还须证明持久版本已达到本阶段最后一次提交。TLog 观察窗口允许有保留队列，报告其中的活动字节。达到静置上限时保留全部原始样本；存在未达观察窗的阶段则退出码 2。观察窗仅说明采样期间的分配变化受限。短时窗口、后台日志保留、引擎预分配与内部页重用均会影响观测，生产稳定放大需按目标引擎及运行条件另行测量。

对较大样本可启用 `--full-readback`。重写后静止测试写入，按有序分页复核整个测试子空间的键和值，核对条数、编码字节数及按长度前缀封装的 SHA‑256。任何缺失、额外记录或内容变化均使试验失败。每页独立使用短读事务，完整读回还受 `--verify-seconds` 约束。

`--retention-cycle` 在隔离样本中删除前一半对象的 `q_arc`、`q_rep`、幂等和事件键，随后按原键和长度补写不同内容。两个阶段均全量核对键值和摘要，并按 Storage 持久版本及 TLog 观察窗口记录分配和采样峰值。其余键保持原值，可用来比较逻辑减少与实际磁盘空间变化。裁剪范围由夹具固定，生产裁剪仍须通过各消费者、异地确认及检查点门禁。

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.capacity_calibration /path/to/fdb \
  --objects 10000 40000 100000 --profile 3x4 --sample-seconds 2 --settle-seconds 120 \
  --write-seconds 540 --full-readback --verify-seconds 360 --report /path/to/new/calibration.jsonl
```

开发机以 512 和 2,048 对象分两次装载，三组空库首次静置窗口均分配 209,920,000 字节，其中 Storage 和 TLog 的 SQLite 主文件各 104,857,600 字节。2,048 对象的结果如下。三组等长重写前后的逻辑键数及编码字节保持一致；Storage 主文件和 WAL 无增量，前两组的总分配增加均来自 TLog 队列。

| 版本 × Chunk | KV 数 | 编码字节 | 装载后分配 | 等长重写后分配 | 重写的 TLog 队列分配增量 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 × 1 | 26,624 | 2,878,195 | 215,842,816 | 220,319,744 | 4,476,928 |
| 1 × 4 | 38,912 | 4,105,453 | 216,629,248 | 221,913,088 | 5,283,840 |
| 3 × 4 | 112,640 | 12,116,169 | 231,145,472 | 231,145,472 | 0 |

该校准为容量矩阵提供按版本与 Chunk 拆分的编码项、基础分配、瞬时空间和保留开销的测量方法。生产矩阵必须代入真实 KV 分布与留存、目标存储引擎、实际 NVMe、复制与故障余量、恢复及扩容行为，并按 AT-048 核对各档正式容量。隔离采样不作为档位通过证据。

10 万对象校准的逻辑样本为 550 万条 KV、594,181,385 编码字节。两端重写后的全量摘要一致。node94 的 Storage 主文件为 734,003,200 字节，TLog 主文件为 104,857,600 字节，TLog 队列为 323,842,048 字节。开发机重写后的总分配为 1,406,562,304 字节，node94 为 1,165,381,632 字节。在相同逻辑语料下仍需按运行环境解释分配结果，容量矩阵继续采用目标硬件和拓扑实测。[分阶段结构化证据](../../docs/development/evidence/node94-capacity-full-readback-62c51b9-20261213.json)

[FoundationDB 7.4.8 状态说明](https://github.com/apple/foundationdb/blob/7.4.8/documentation/sphinx/source/mr-status.rst)

## 存储进程替换与副本重建

探针在单宿主的四逻辑区启动隔离 FDB 7.4.8，前三个区各有一个存储进程。写入 3,072 条确定性 8 KiB 记录后，核对三个存储角色的放置状态及三副本健康状态。停止一个存储进程后在第四区启动新存储。仅对本次已停止的测试进程执行保留安全检查的原生排除。容量采样暂不可用时等待刷新，继续核验新进程承载数据，而且三副本状态恢复健康。每角色字节数是 FDB 的估算观测，完整样本逐键逐字节回读。 收敛要求连续三次采样均满足数据库可用、三副本健康、活动存储地址符合预期，以及搬迁排队和在途字节均为零。全部种子键还须在重建前后用 FDB locality API 分别核对三个存储地址，重建后的地址须包括新进程并排除旧进程。源数据和已确认业务写入继续逐键读回。可用性用从故障注入到完成放置验证的最大新请求确认空档判定，包含首个确认前和最后确认后的区间。副本重建与放置验证耗时分别报告。

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_rebuild_probe /path/to/fdb
```

开发机样本写入 25,165,824 字节。故障后新请求首次确认用时 0.035 秒，排除获受理用时 36.263 秒，三副本健康且新存储持有样本的首次观测为 78.566 秒。回读 3,072 条种子记录和 3,262 条独立客户端确认记录全部匹配。真实 NVMe 与四物理故障域的放置、重建和读写目标待 AT‑048/052 验收。

## 短时网络丢包验证

在具备 `unshare --net` 和网络命名空间内 `nftables` 权限的 Linux 开发机上执行。探针自动建立独立网络命名空间，启动前要求其中只有环回接口，并拒绝在调用者的命名空间中运行。它创建四逻辑区、32 个临时 FDB 7.4.8 进程，启用三 TLog。测试选择含活动 TLog 且不含 Cluster Controller 的区，对该区测试进程的本地 TCP 源端口和目的端口施加约 1 秒的全丢包，随后撤销规则。原生规则计数须确认实际丢包，客户端须继续提交，全部已确认记录须逐键验证，观测结束后的事务系统代次须与试验前相同。

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_transient_probe /path/to/fdb \
  --failure-detection-seconds 2
```

将探测时限改为 `4` 可复跑默认配置。增加 `--partition-seconds 3` 可观察接近两个配置检测窗口的暂态故障。这个模式记录是否切换代次，并要求故障解除后继续确认新业务、逐条核对全部确认记录且零终态失败。最长确认空档以前一条实际确认作起点，首个新请求确认根据注入后的请求开始时间筛选。各轮按实时角色选择目标区，需结合放置差异解读测量值。物理网络分区、长时故障和真实 HA 门禁仍按 AT‑052 另行覆盖。

### v1.1 百万对象基线

在有独立空间的文件系统创建新的临时目录，将 `TMPDIR` 指向该目录。每种
版本和 Chunk 分布分别启动一个隔离的原生 SSD 实例，先装载 10 万对象，再
增量写至 100 万。该命令将每批对象数固定在 200，以便重复比较。

```sh
export TMPDIR=/path/to/isolated/scratch
export LD_LIBRARY_PATH=/path/to/fdb
python3.11 -u -m tests.poc3.capacity_calibration /path/to/fdb \
  --objects 100000 1000000 --profile 1x1 --profile 3x4 --batch-objects 200 \
  --sample-seconds 2 --settle-seconds 120 --write-seconds 2400 --verify-seconds 2400 \
  --min-free-gib 20 --full-readback --report /path/to/new-million-report.jsonl
```

报告按阶段列出批提交、命名空间点查和范围读取的 P95/P99、落盘观测与各键
族编码字节。最终逐键比较预期样本并计算内容摘要。写入阶段以实际 FDB 数据
目录为准，在低于配置的文件系统空闲保留量时终止。延迟来自隔离探针直接访问
FDB，容量、业务吞吐、复制放大和故障恢复仍按实际部署档位验收。

### v1.1 千万对象基线

使用独立磁盘空间、隔离测试 FDB 及前述环境设置运行。以下单版单 Chunk
样本从 100 万增量至 1000 万，重写辅助记录后进行全量读回。运行过程定期
向标准错误报告已经提交的对象数和读取校验到的行数；终态以 JSON Lines
报告的全部阶段和进程退出结果为准。

```sh
python3.11 -u -m tests.poc3.capacity_calibration /path/to/fdb \
  --objects 1000000 10000000 --profile 1x1 --batch-objects 200 \
  --sample-seconds 2 --settle-seconds 120 --write-seconds 14400 --verify-seconds 14400 \
  --min-free-gib 80 --full-readback --report /path/to/new-ten-million-report.jsonl
```

对照报告分别保留 Storage 主文件和 WAL、TLog 数据及队列、无负载时的基础
分配、各阶段采样峰值和完整读回。后续档位使用目标拓扑与硬件，期间继续记录
容量余量、恢复与扩容行为。

### 容量批次的提交结果未知

同批数据和带原生 FDB Versionstamp 的进度回执在一个事务提交。回执键独立于
被测 KV 键域，每个阶段使用一个键。出现冲突、提交结果未知或事务超时时，
在原阶段期限内有界重试，先从新事务核对回执。匹配的已提交回执提供真实提交
版本；迟到的原请求与重试靠同一回执键冲突。若无法证明结果，停止该阶段。

每批只计一次逻辑键数和编码字节。报告的普通提交延迟取实际收到成功响应的
样本，按回执确认的次数和仅出现于重试的错误码另记。旧报告没有此探针内部
回执；精确物理分配对比时标明报告版本。回执支持当前隔离进程中的结果
对账，隔离数据目录仍遵循测试夹具的清理生命周期。

```sh
python3.11 -u -m tests.poc3.capacity_commit_probe /path/to/fdb
```

全量读回发生短时读取超时、读版本过旧或请求了未来版本时，从当前游标发起新页事务，并在原试验期限内有界重试。只有收到的完整页才进入内容校验与摘要，最后还要验证空尾页。报告包含读回重试的错误码与次数。进程终止后的数据保留仍取决于隔离 FDB 的生命周期。
