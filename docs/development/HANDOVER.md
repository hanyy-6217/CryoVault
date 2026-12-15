# 中断恢复与工程交接

1. 首先读取 [PROGRESS](PROGRESS.md)、[TASKS](TASKS.md)、[BLOCKERS](BLOCKERS.md) 与 [ACCEPTANCE](ACCEPTANCE.md)。对照 `git status --short --branch`、`git log -8 --oneline` 和远端提交。已有本地更改单独保留。
2. 读取工作区的 AGENTS.MD 或 AGENTS.md 和 [贡献规则](../../CONTRIBUTING.md)。开始正式生产实现前复核 [v1.1 §13.1](../../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-51) 的对应准入。每条开发线用独立分支/工作树，交付时关联代码、节点或 CI 证据。
3. 安装、运行与重启权限限于授权研发环境。node94 上先核对主机身份和独占条件。需操作磁带时再次核对设备、槽、条码和授权范围；如上次命令结果未知，按原操作身份查证。
4. 关联每轮具体的进程、SSH/CI 运行句柄。恢复后先核对这次运行是否仍在进行，以及 FDB、卷、挂载、进程的权威结果。环境临时目录和运行日志仅作为观测，仓库记录安全摘要与复现方法。
5. 恢复试验按原 Stop ID 和 recovery ID 查询权威凭证，再对照 FDB 镜像与冻结 roster。命令结果未知时保留当前 epoch 与原会话证据。
6. 每个检查点更新开发记录并保存代码。门禁已具备证据但未联审时保留原状态。总体 Goal 仅在项目级 audit 完成后关闭。

代码和验收记录在已授权的远端仓库同步。未纳入仓库的凭据及真实媒体数据由环境单独管理。

## 核对停止凭证

在已授权的回环测试或已配置的 HTTPS etcd 网关上，使用已知集群 ID 和原停止 ID 查询权威状态。不带停止 ID 时输出已登记的会话。带 ID 时，输出停止事务冻结的会话和原子读取的逐会话回执。用 `sessions_source` 区分当前登记名册、尚未初始化名册及已冻结停止名册。没有回执的条目需要继续对账。物理设备状态另用 HAL 的独立证据核对。

```sh
cryovaultctl safety status --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" --stop-id "$stop_id"
```


HTTPS 网关使用私有 CA 时传入 `--ca`，要求客户端认证时成对传入 `--cert` 和 `--key`。CLI 仍校验服务端身份，TLS 参数只接受 HTTPS。凭据由授权运维方管理。若 etcd 内置网关也需向同一服务出示客户端凭据，使用经批准的独立客户端证书配置该连接，node94 试验以 etcd 3.6.17 的 `--client-cert-file` 和 `--client-key-file` 验证。网关配置及访问角色按对应部署策略验收。[etcd 传输安全](https://etcd.io/docs/v3.6/op-guide/security/)

```sh
cryovaultctl safety status --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" --stop-id "$stop_id" \
  --ca "$etcd_ca" --cert "$operator_cert" --key "$operator_key"
```

## 核对开发安装选择

结果未知时，先用 `worker-dist.py status` 核对选中包及其摘要，再核对运行进程。并发变更后的切换和回滚须指定已复核的 `--expect-current`。命令和硬件兼容范围见 [只读 Worker 运维手册](worker-operations.md)。

## 已完成的 900 秒 AT‑030 隔离试验

node94 的运行根为 `/var/tmp/cv-endurance-900.9HcAIpIu`。驱动按 `duration_complete` 退出，`report/sessions` 和 `summary.json` 已核对。独立复验读回 298 轮并生成相同汇总。试验时用源码归档部署，没有仓库元数据。结果文件记录了原始活动清单及与 `011d26f` 核对一致的源码摘要。历史试验保留在原目录，正式 168 小时验收另用验收环境启动新活动。[证据](evidence/node94-endurance-900s-20261213.json)

## 当前签名链路与安装包检查点

`7afd6e6` 的 S3 回归使用 node94 的 `/var/tmp/cv-s3-current.Fo8RhSxN`，隔离目录保存验收及六对象读回日志。开发包在 `/var/tmp/cv-release-7afd6e6.5uiWFyR8` 验证，测试使用独立临时安装根。[S3 证据](evidence/node94-s3-current-regression-20261213.json) · [开发包证据](evidence/node94-worker-release-7afd6e6-20261213.json)

## AT‑007 全尺寸复验

开发机的首次成功报告为 `/var/tmp/cv-at007-local.C0LmJzOA/full.log`。node94 首轮在 `/var/tmp/cv-at007-multipart.d5oJw3Od` 完成 1 GiB 对象归档并接收全部 2 GiB 对象分段，随后因根卷剩余约 2.8 GB 终止本次探针，已转到独立测试目录 `/home/.cv-at007-multipart.EhOJMsBs`，源码为 `efc17c6`。旧目录 `/home/.cv-at007-multipart.5SUDLu4U` 的模拟取消因 HTTP 路径延迟返回 `1031`，新版探针直接在 FDB 层触发并核对 `1020`。完整语料、协议和原生故障各自记录状态，分别查看 `full.status`、`multipart.status` 和 `native.status` 与对应日志。恢复会话时先检查该目录的进程与结果再决定是否需要复跑。[开发机证据](evidence/development-at007-full-mixed-20261213.json)

`/home/.cv-at007-multipart.EhOJMsBs` 已结束，三份状态文件均为 0。完整读回摘要与开发机一致，原生结果未知回归比对了已提交与未提交两种结果。保留该目录用于复核日志和源码摘要。[node94 结果](evidence/node94-at007-full-mixed-efc17c6-20261213.json)

召回结果未知改动后的复验使用 `1992e15`，运行根为 `/home/.cv-at007-recall-regression.jdrG8hit`。五档全部读回，进程退出 0。原始结果在 `full-mixed.log`，仓库保存源码、日志和有序内容摘要。相同分片重传的注入复验另在 `/var/tmp/cv-multipart-replay-retry.1cIPqA3F` 完成。[五档复验](evidence/node94-at007-recall-regression-1992e15-20261213.json) · [分片复验](evidence/node94-multipart-identical-retry-06a3fa0-20261213.json)

## AT‑030 八通道隔离活动

node94 活动使用 `f715b4b`，运行目录为 `/home/.cv-at030-8lane.DsnKcWds`。八通道运行满 1,200 秒，`runner.exit` 与 `summary.exit` 均为 0。增强汇总位于 `/home/.cv-endurance-bindings.HnlQMTQo/eight-lane-summary.json`，与原报告的既有统计字段一致。保留原始活动目录供复查。[运行证据](evidence/node94-at030-eight-lane-1200s-20261213.json)

## 隔离网关召回进程接续

node94 的 `/var/tmp/cv-restore-process-recovery.i5PRQdo3` 保存进程退出与预算压力两份日志。验证时保持同一 FDB 测试集群和本地工作根。意图仍为 RUNNING 时，签名重试在本地取得原任务文件锁，再核对来源和 FDB 意图。旧记录缺少来源或恢复时长时继续保留待对账。试验期间保留 `restore-dispatch` 的锁文件路径，避免不同进程锁定不同 inode。[运行证据](evidence/node94-restore-process-recovery-1e582cf-20261213.json)

使用真实本地预算账本时，接续前以召回任务 ID、预期大小和 SHA‑256 校验该预约的持久收据。未写入的有效预约可读取原归档源；结果未知或收据校验失败则保留计费和证据。node94 的 `/var/tmp/cv-recall-ledger-recovery.jEKkhfJ3` 保留六轮日志和签名压力复验。[账本重启证据](evidence/node94-recall-ledger-recovery-f73f611-20261213.json)

隔离网关用 `gateway(..., recover_pending=True)` 启用周期性恢复。夹具绑定本地卷后，以 `flow.restore_gate.set()` 表示读取路径就绪，再按逻辑对象、归档 Attempt 和原预约复核后派工。node94 的 `/var/tmp/cv-restore-background.BBn1Te5Z` 保留五轮结果、签名压力、原生提交未知和三对象归档及读回日志。[后台接续证据](evidence/node94-restore-background-b0193c6-20261213.json)

针对早期未写入队列的记录，隔离网关提供 `flow.migrate_legacy_restore_page(after)`。从空游标开始，直到返回空游标。未确认的事务可重跑当前页，已经入队的记录保持原值。报告出现忙碌或发生竞争的任务时，待原工作结束后再复核。缺少原始来源、恢复时长或有效卷引用的记录维持待对账。node94 的 `/var/tmp/cv-restore-legacy-migration.m7Sdi6he` 保留五轮迁移和后台接续日志。[迁移证据](evidence/node94-legacy-restore-migration-bd82aed-20261213.json)


## 裁剪后恢复替代目标

node94 的 `/var/tmp/cv-post-trim-rebuild.loiClbCy` 保存 `checkpoint-rebuild.log` 和 `watermark.log`。原生备份的临时目录随探针退出清理。支撑当前证据的事件流从耐久下界 18 恢复，新代次确认后推进至 25。复跑须在新的隔离集群使用相同 FDB 7.4.8 服务端和客户端工具，原生快照版本是运行值，核对键域摘要及裁剪断言。[源提交和日志摘要](evidence/node94-dr-rebuild-after-trim-2b1578d-20261213.json)

## 版本列表及权限复验

node94 的 `/var/tmp/cv-tenant-versions.NlJl9FHw` 保存 `tenant.log` 和 `versions.log`。在新的隔离 FDB 复跑 `tests.poc_s3.tenant_probe` 与 `tests.poc_versions.s3_version_probe`，先核对两个同名对象的桶隔离、版本枚举权限及审计，再核对 1,044 条记录的两页边界。回环用时作为选定语料的对照观测。[运行证据](evidence/node94-tenant-version-list-b0417a8-20261213.json)

当前五档实尺寸链路在 `/home/.cv-at007-current.PRrXaxL6` 结束，隔离集群与临时介质数据随运行清理，完整回读日志保留为 `full.log`。[运行证据](evidence/node94-at007-current-477fcdc-20261213.json)

## 发起调度排空

先用 `cryovaultctl safety status` 核对已授权目标的集群标识和当前 fence。以下命令使用分配给本集群的写权限凭据，操作说明填写工单或维护原因。

```sh
cryovaultctl safety drain --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" \
  --id "$stop_id" --actor "$operator" --reason "$reason" \
  --incarnation "$incarnation" --epoch "$stop_epoch" \
  --ca "$etcd_ca" --token-file "$etcd_operator_token_file"
```

保留命令 ID、原因和预期 fence 供重试使用。响应未知时，重发原命令以核对回执，再用 `safety status` 查询当前状态。跟踪镜像和 Worker 证据以确认执行面是否收敛。node94 复验的日志为 `cli.log`、`rbac.log` 和 `s3.log`。[运行证据](evidence/node94-c07-drain-cli-35761b1-20261213.json)

## 请求紧急停止

先核对授权集群、当前 fence 和登记会话。使用能读取本集群登记名册、能为指定命令写入状态及冻结名册的运维凭据。

```sh
cryovaultctl safety halt --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" \
  --id "$stop_id" --actor "$operator" --reason "$reason" \
  --incarnation "$incarnation" --epoch "$stop_epoch" \
  --ca "$etcd_ca" --token-file "$etcd_halt_token_file"
```

命令回执确认权威状态已进入 HALT_IMMEDIATE。跟踪协调器、FDB 镜像和逐会话 ACK，使用 `safety status --stop-id "$stop_id"` 查看同一停止的可观测状态。提交结果未知时沿用原 ID、原因和 fence 核对回执。最终 HALTED 仍由协调器依据 Worker 排空或已验证的隔离证据确认。[node94 联调](evidence/node94-c07-scoped-halt-202231e-20261213.json)

## 核对双签恢复回执

```sh
cryovaultctl safety status --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" \
  --recovery-id "$recovery_id" --ca "$etcd_ca" --token-file "$etcd_observer_token_file"
```

此查询在一个 etcd 读事务中返回权威状态、恢复请求、签署人指纹和许可修订。状态 `pending` 表示许可尚未提交，`expired` 表示许可已过期，`superseded` 表示登记修订或权威状态已替换该许可或回执，`committed` 表示回执仍匹配当前权威状态。返回历史回执供审计。FDB 镜像状态和 Worker 派工资格需另行核对。[node94 运行证据](evidence/node94-c07-recovery-status-a6f65d6-20261213.json)

## 提交经两人签署的恢复请求

恢复写命令需要 FDB 7.4.8 原生客户端及 `foundationdb` 构建标签。使用经部署核准的 FDB 集群文件和此操作授权的 etcd 凭据。标准开发包仍提供只读恢复状态查询。

```sh
CGO_CFLAGS="-I$fdb_sdk/usr/include" CGO_LDFLAGS="-L$fdb_client_lib" \
  go build -tags foundationdb -o "$operator_ctl" ./cmd/cryovaultctl
```

将原 `RecoveryRequest` 和两份独立签名放入含 `Request` 与 `Votes` 的单一 JSON 对象。每个 `Votes` 元素包含 `Principal` 和 Base64 编码的 `Signature`。签署人可用标准或 FDB 版 CLI 生成同一份待签字节。签名应用直接读取载荷文件，保管自己的私钥。输入须使用有效 UTF‑8，每层对象的同一字段只可出现一次，包括不同大小写的同名字段。

```sh
cryovaultctl safety recovery-vote-payload --principal "$reviewer" < "$request_json" > "$vote_payload"
```

```sh
"$operator_ctl" safety authorize-recovery --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" \
  --fdb-cluster-file "$fdb_cluster_file" --ca "$etcd_ca" --token-file "$etcd_permit_issuer_token_file" < "$signed_request"
"$operator_ctl" safety apply-recovery --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" \
  --fdb-cluster-file "$fdb_cluster_file" --ca "$etcd_ca" --token-file "$etcd_recovery_applier_token_file" < "$signed_request"
"$operator_ctl" safety reconcile-recovery --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" \
  --fdb-cluster-file "$fdb_cluster_file" --recovery-id "$recovery_id" --ca "$etcd_ca" \
  --token-file "$etcd_observer_token_file"
```

签核及申请提交都核对已停止的镜像和权限修订。若提交应答未知，查询原恢复 ID，或以同一签名文档重试。镜像对账读取当前权威回执，其 FDB 客户端须具备镜像提交权限。派工还需核对当前权威状态和 Worker 登记。[node94 联调证据](evidence/node94-c07-recovery-cli-d3086a6-20261213.json)

## 核对 PostgreSQL 备份恢复副本

采集并核验备份清单后，从独立副本启动恢复。检查服务已经处于 recovery 且 WAL 回放为 paused，再以专用审计身份核对期望配置和 Outbox，保留原备份与当前生效 FDB 策略作为独立证据。重启后重新核对暂停状态和快照。生产恢复与写入放行按对应审批流程执行。[复现与权限](../../tests/poc_control/README.md#at-029-postgresql-物理备份和还原)

配置登记在 `SyncRep` 等待期间被取消或断线时，保留原操作 ID、代次、请求摘要和操作者。主库回执可能已可见，同步确认仍需核对。使用相同请求重查，并确认同步备库已应用对应记录。配置是否生效通过独立的 FDB 发布凭证查询。[严格同步复现](../../tests/poc_control/README.md#postgresql-17-原生同步复制)

## node94 百万对象 FDB 校准

2026‑12‑15 以 `fb15b03` 启动隔离 FDB 7.4.8 双分布运行，远端目录为 `/home/cryovault-million.yI4WHrEN`。通过 SSH 核对进程 `2860811` 的完整命令和 `million.jsonl` 的阶段结果。每种分布应具备空库、10 万追加、100 万追加、100 万等长重写及全量读回五条记录。收尾时核对退出结果、Storage/TLog 观察窗、读取条数及摘要，再导入证据。短档通过记录在同目录的 `smoke.jsonl`。

## AT‑007 读回复验中断恢复

每次验收使用独立运行 ID 和私有检查点文件。用同一命令恢复独立读回复验前，核对介质、归档批次、端点和冷态召回记录。恢复前若需移动工作目录，保留检查点数据库和 SQLite 日志。归档最终 JSON 及数据库的同时保留真实写入、同步、退带重挂和清缓存证据。[命令与回归](../../tests/poc_s3/README-at007.md#大容量召回复验的中断续跑)

## AT‑030 node99 长时隔离负载

2026‑12‑15 02:10 UTC 在 node99 启动 `cryovault-at030-168h.service`，运行目录
`/home/cryovault-at030-168h.6dwmXH6L`，源码 `42bdf19`。四条并行通道，每轮间隔
30 秒，每两轮注入三类模拟介质故障。计划窗口 604,800 秒，模拟保留数据上限
70 GiB，文件系统余量 24 GiB，服务内存上限 6 GiB。首轮四对象和三类故障
均已持久化。该运行在独立回环 FDB 与目录模拟介质上执行。

用 `systemctl show cryovault-at030-168h -p MainPID -p ActiveState -p SubState -p Result -p ExecMainStatus`
核对进程，用同一服务的日志与 `report/cycles` 核对进度。进程退出后用同目录
的 `repo` 与 `fdb/python:deps` 依赖执行
`python3.11 -m tests.poc_endurance.summarize report`，核对是否为 `duration_complete`、
实测单调时钟、所有对象摘要以及故障和资源趋势。提前停机或重启形成独立会话。
正式 AT‑030 仍要求真实多节点、介质、生产负载与物理故障环境。

## node99 FDB 千万对象基线

2026‑12‑15 02:25 UTC 使用源码 `6bd9bde` 启动 `cryovault-fdb-ten-million.service`，
运行目录为 `/home/cryovault-fdb-ten-million.VcTITWCy`。单 FDB 7.4.8 SSD 进程，
单版单 Chunk，由 100 万追加至 1000 万，重写后预计逐键核对 1.3 亿条记录。
报告及 FDB 临时文件位于同一隔离目录，写入低于 80 GiB 文件系统余量时退出。
服务时间上限 12 小时、内存上限 8 GiB。

先从 `systemctl show cryovault-fdb-ten-million -p MainPID -p ActiveState -p SubState -p Result -p ExecMainStatus`
获取当前进程和状态，再从单元日志及 `ten-million.jsonl` 检查阶段。核对退出状态、
全量行数与摘要以及 Storage/TLog 观察窗后再归档。node94 的百万多版样本使用下节重试单元，原报告保留。

## node94 百万多版本容量重试

初次执行的单版本读回已结束。三版本四 Chunk 样本记录了 10 万对象落盘，
向 100 万追加时因 FDB 1031 终止，未取得该阶段或多版全量读回结果。
2026‑12‑15 02:32:41 UTC 以 `6bd9bde` 在 node94 启动
`cryovault-fdb-million-multi.service`，路径 `/home/cryovault-million-multi-retry.JklC8jjE`。
仍使用相同数据分布、10 万和 100 万目标，批大小从 200 改为 80，
保留 20 GiB 文件系统余量。核对单元、`million-multi.jsonl` 和退出结果；
两次试验的批提交延迟须按各自批大小解释。

### node94 多版本回执版

原 `cryovault-fdb-million-multi.service` 已失败，10:41:26 CST 记录 FDB 1031。
在同一环境的离线救援输出结束后，以 `bde7176` 启动
`cryovault-fdb-million-multi-receipts.service`，路径
`/home/cryovault-million-multi-receipts.XCMNRcGr`，02:43:08 UTC 启动。
仍按 80 对象一批，隔离 SSD、三版四 Chunk，十万后增量至百万并全量读回。
从服务状态和 `million-multi.jsonl` 核对进度、回执次数与终态，前两次失败日志
保留，批次回执来自本次独立 FDB，未复用旧进程数据。

## CR4‑001 联审及真实 HAL 准备

主送审索引为 [POC4-REVIEW](POC4-REVIEW.md)。全套 node99 日志记录源提交和每项哈希，P4‑10 的新扩展在两机用 `tests.poc4.lifecycle_probe` 验证。该入口自带调用原生读准入探针所需的参数；直接以无参数启动其内部客户端会退出。实机介质、设备拥有权和实际命令取证按索引的运行条件恢复。

node99 千万样本追加阶段的前三条原始记录已归档，重写和全量读回须继续在原服务内核对。node94 只读发现的 PR 和湿度证据已记录到 [BLOCKERS](BLOCKERS.md)，重新装带前按原操作查证。

## CR4‑002 共用恢复依赖及进阶容量

`eed79ab` 引入的跨位置依赖在统一领取事务读取。复验运行
`python3.11 -u -m tests.poc_versions.lifecycle_retry_probe "$release"` 和
`python3.11 -u -m tests.poc_versions.s3_version_probe "$release"`。两机输出与联验边界见
[CR4-002 验收记录](ACCEPTANCE.md)。实际共享 Staging 和磁带扫描在相应联审后联验。

node94 回执版的报告已归档至百万追加阶段。此前第二次失败发生于 `capacity_calibration.py`
的批提交等待，FDB 返回 `1031`，systemd 记录退出码 1。该错误表明事务超时，主机或存储层根因
尚无证据。回执版使用新隔离实例和原批次边界查证，在本轮追加记录 `1031` 及 `1020` 各一次；
后续从原服务取等长重写、读取条数、全量摘要与终态。

## CR4‑003 跨主机耐久包与写许可

node99 的原生备份目录位于 `/var/tmp/cryovault-durable-dr.sMRM66sS/package`，node94
的副本位于 `/var/tmp/cv-durable-dr.NqjNP0Pd/package`。目标以独立固定的摘要先执行
`backup_transfer_probe receive`，再从新进程执行 `restore`。保留包和相邻的
`.received` 文件；收讫绑定目标主机、路径和摘要，若调换路径用新的私有传输目录重新取证。
源进程切断与目标计时分别从各自单调时钟取值。生产异地演练及审批由
[DR-LLD](../cr4-003-recovery-lld.md#生产异地恢复联验准备)管理。

## 带库 CLI 首轮交付

从 [带库 CLI 复现文档](tape-cli.md) 恢复。已验证同一构建在 node99 与 node94 的合成夹具上完成搬运、断点对账、池登记和出库。原始日志见 [验收台账](ACCEPTANCE.md)。实际指令须由独立 HAL 入口承接，按旧操作状态、排他证据、现有设备和介质许可核验。格式化当前只有只读模拟验收和详设。

两个容量服务原运行已成功退出，终态与完整阶段样本见 [AT‑048 记录](ACCEPTANCE.md)。当前无需重复启动。开启亿级实验前先确认独立磁盘可用空间、实际存储拓扑和资源授权。

AT‑048 下一档使用 [容量规划](AT048-CAPACITY.md) 中的只读空间预检。隔离 1 亿样本需要同 profile 已完成的千万档报告与独立临时挂载。现有 /home 实测不足，等获得可用专盘后先重跑预检。生产多域容量和 RTO 单独核对。

原 AT‑030 服务运行期间用模块 `tests.poc_endurance.summarize` 和 `--live-prefix` 核对发布前缀，无需停止或重启。正常退出后用 `--require-duration 604800` 读取完整终态。活动摘要的已验证周期保留量不包含未确认尝试。两类输出见 [AT‑030 取证说明](../../tests/poc_endurance/README.md#活动前缀和连续时长核验)。

Go 模拟命令在创建新日志前按 C++ 门控核对时长和操作 ID。已存在的有效或遗留意图仍按原记录查证；合法派发遇应答丢失仍保留 UNKNOWN。两台测试机的队列使用实际 C++ 进程和隔离数据库，所有设备命令均为模拟。[验收记录](ACCEPTANCE.md)

AT‑007 硬件夹具的新预检在默认 2 GiB 最大对象时为 10 GiB 本地余量。隔离 FDB 与 LTFS 的实际写入、回执和清理保持原操作关联。若结果不明，先保留媒体和源文件，按本次归档回执与实际设备状态核对。原 FDB 丢失时不能仅凭回执恢复权威位置。五档目录介质证据和真带命令在 [验收台账](ACCEPTANCE.md) 与 [使用说明](../../tests/poc_s3/README-at007.md)。

CV‑019 跨机双向 TLS 复现及进程边界见 [数据面说明](../../tests/poc_dataplane/README.md#两主机双向-tls-续传)。隔离运行在 node94 的临时目录，接收端私钥已清理，仅保留公开证书及测试 spool。继续联合验证时仍需实际时间同步、生产身份、权威 FDB 检查点及真带。
