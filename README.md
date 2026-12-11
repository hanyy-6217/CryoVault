# CryoVault

[一期设计与验收 v5.0](CryoVault-DevSpec-v5.0.html)

[开发规范与并行联调](CONTRIBUTING.md)

下文记录当前原型的运行和验证方式。按修订后的 v5.0，在线发布以 PostgreSQL 同步确认为准，独立归档 WAL 用于 PITR。

## Phase 1 单文件验证

`cryophase1` 是一期验证命令。它验证双副本单文件写入、带内目录、同步数据库提交、同步发布，以及从任一已验证卷按 SHA-256 召回。第 171 问的离线救援包暂挂起。

归档与召回流程位于 `internal/archive`。调用方传入当前可写 PostgreSQL 的连接、介质和已知长度及校验值的源流。CLI 只负责解析参数、打开文件和挂载卷、调用服务。核心入口依次为 `ArchiveCopy`、`PersistCatalog`、`Protect`、`Status` 和 `Recall`。`Status` 分别报告首份同步确认、保护达标和同步发布（`sync_published`）。

### 运行

需要 Go 1.24、Podman、Python 3，以及可获得的 PostgreSQL 17 容器镜像。脚本只在回环地址暴露临时数据库，结束后停止并移除测试容器。测试文件和校验结果保留在打印出的临时目录中。

```bash
go build -o /tmp/cryophase1 ./cmd/cryophase1
scripts/phase1-smoke.sh /tmp/cryophase1
```

默认用两个文件目录模拟介质，显式开启 `-directory-test`。测试真实 LTFS 时，在能访问两个专用测试卷的 Linux initiator 上运行。装带、格式化、挂载须事先由操作者完成。脚本只在挂载卷中创建新的测试文件和恢复目录记录。

```bash
CRYO_TEST_MOUNTS=/mnt/cryo-test-a:/mnt/cryo-test-b \
CRYO_TAPE_ONE=TESTA1 CRYO_TAPE_TWO=TESTB1 \
scripts/phase1-smoke.sh /tmp/cryophase1
```

LTFS 模式核对卷 UUID 和 MAM 条码，并使用 LTFS 扩展属性 `ltfs.sync` 刷新索引。条码须替换为实际指定的两个不同测试介质。禁止把共享使用中的卷当作专用测试卷。格式化和装卸带不由此命令执行。

### 归档任务与异步复制

`media` 登记工作进程可使用的介质及其可分配容量。容量输入应从介质当前快照扣除已有占用，并保留维护余量。重复登记不会重置账本。用 `enqueue` 绑定两盘不同介质、源文件 SHA-256 和每份预算，预算包含数据及索引、目录、收尾开销。

```bash
cryophase1 media -mount /mnt/cryo-test-a -tape TESTA1 -capacity 67108864 -maintenance 4194304
cryophase1 media -mount /mnt/cryo-test-b -tape TESTB1 -capacity 67108864 -maintenance 4194304
cryophase1 enqueue -id "$job_id" -source "$source" -sha256 "$sha" -budget 20971520 \
  -mount /mnt/cryo-test-a -tape TESTA1 -second-mount /mnt/cryo-test-b -second-tape TESTB1
cryophase1 worker \
  -mount /mnt/cryo-test-a -tape TESTA1 -second-mount /mnt/cryo-test-b -second-tape TESTB1
cryophase1 job -id "$job_id"
```

受理与写入解耦，策略要求的介质预算在同一事务预留。工作进程先完成首份数据和带内目录，双副本策略随后从相同源引用重新读取、校验并写第二份。各份从预留、写入、提交到目录持久化分别记录，保护和发布仍使用三个独立边界。结果未知时先核对原路径和尝试 ID，无法证明已提交时保留容量并阻塞该份，待介质核查。当前运行路径为**单工作节点和已挂载介质**，支持稳定本地来源及按版本固定的只读 NFS 来源。账本使用手工输入的保守预算。硬件归属、设备报告容量对账、替代媒体与在线对象策略迁移未接入本路径。原 `copy/catalog/protect` 命令用于隔离环境的底层回归，勿与任务工作进程混用。

### 存储池和策略版本

```bash
cryophase1 pool-create -id reports -media-type ltfs -max-copy-bytes 67108864
cryophase1 pool-update -id reports -maintenance 4194304
cryophase1 media -pool reports -media-type ltfs -mount /mnt/cryo-test-a -tape TESTA1 -capacity 67108864
cryophase1 media -pool reports -media-type ltfs -mount /mnt/cryo-test-b -tape TESTB1 -capacity 67108864
cryophase1 policy-create -id reports-v1 -first-pool reports -second-pool reports
cryophase1 policy-create -id reports-v2 -first-pool reports
cryophase1 policy-show -id reports-v2
```

池的介质类型和单卷预算上限在创建后固定。单卷预算包含数据及写入开销。池级维护余量与单带余量取较大值；余量及是否接收新策略可调整。介质登记需要已挂载、身份核验通过的带，已有介质的池归属不能通过重新登记改变。管理员按已验证的介质类型登记，物理兼容矩阵和移池工作流仍在后续阶段。

策略版本固定副本数和每个副本编号的目标池。省略第二池须由管理员显式创建单副本策略；双副本要求两盘不同磁带。当前支持 `ASYNC`，创建 `SYNC_DUAL` 会失败。直通归档和目录批次用 `-policy` 指定版本。省略时使用既有的 `phase1-dual-v1` 双副本默认策略，旧任务和旧卷在升级时沿用默认策略和池。S3 网关在本阶段继续使用默认双副本策略。

`policy-retire` 停止新绑定，已绑定批次和任务可继续使用对应版本。`pool-update -accept-new-policies=false` 停止新策略引用该池，已有策略保留。`policy-delete` 仅删除已停用且无引用的版本，`pool-delete` 需要无介质或策略引用。删除的 ID 不可重用。

### 归档成功回执

受信任的上游接入用同一个操作 UUID 提交。以下标志补充现有 `enqueue` 的源文件、校验值、容量预算及双卷参数：

```text
-receipt-principal upstream-lab -source-instance loongstore-lab
-source-key docs/report.csv -source-version snapshot:42
-archive-bucket archive -archive-key docs/report.csv
```

通过 SigV4 签名的 `GET /archive?cryo-receipt=<操作 UUID>` 查询。网关核对桶和绑定的调用方，拒绝越权访问。原型的调用方身份取 `CRYO_S3_PRINCIPAL`，未配置时取当前访问密钥 ID。首份确认和等待发布返回 HTTP 202 及进度；同步发布后返回 HTTP 200 及固定回执，包含源实例、键、版本、归档桶、键和版本、长度、SHA-256、保护状态及副本份数。同一操作重试必须使用相同绑定。绑定的归档键与 S3 上传共用同步发布顺序。

上游保存回执、核对待处理的源版本，并自行管理清理。CryoVault 只访问源数据的读取路径。

### DXN NFS 上游

操作员在受理和工作节点的同一绝对路径挂载只读 NFS 导出。受信任的接入方提供源实例、逻辑键、源版本、完整 SHA-256 和单独的不可变版本路径。版本路径以导出根目录为基准，可由上游快照或不可变文件代次提供。任务只读取绑定的版本路径，每次写副本都核对完整长度和 SHA-256。

```bash
cryophase1 enqueue-nfs -id "$job_id" -sha256 "$sha" -budget 20971520 \
  -nfs-root /mnt/dxn-hyy_data1 -nfs-export 10.128.136.211:/hyy_data1 \
  -source-instance dxn-hyy-data1 -source-key live/report.dat \
  -source-version v1 -nfs-version-path versions/v1/report.dat \
  -receipt-principal upstream-lab -archive-bucket archive -archive-key docs/report.dat \
  -mount /mnt/cryo-test-a -tape TESTA1 -second-mount /mnt/cryo-test-b -second-tape TESTB1
```

可选的真实 NFS 回归在 `CRYO_S3_SMOKE=1` 下设置 `CRYO_NFS_TEST_ROOT`、`CRYO_NFS_TEST_EXPORT`、`CRYO_NFS_TEST_PREFIX` 和 `CRYO_NFS_REPLACE_HOOK`。要求专用测试目录中有内容一致的 `versions/v1` 和 `live/report.dat`，首份确认后由上游脚本把后者原子替换为 v2。回归检查第二份副本和召回仍使用 v1，且旧回执与同路径的 v2 不匹配。

### DXN 原生快照和目录批次

上游为专用目录创建 TFS 快照，提供源实例、原目录的相对路径、快照名称及 DXN 返回的 inode 和快照 ID。上游为每次快照使用唯一名称，并保留快照直到相关批次释放引用。CryoVault 校验只读父导出和 DXN 快照子挂载，仅沿快照路径生成清单、计算长度和 SHA-256、写入副本。任一条目无法枚举或校验时，冻结失败。

```bash
cryophase1 batch-create -id "$batch_id" -receipt-principal upstream-lab \
  -source-instance dxn-hyy-data1 -nfs-root /mnt/dxn-hyy_data1 \
  -nfs-export 10.128.136.211:/hyy_data1 -source-dir "$source_dir" \
  -snapshot-name "$snap_name" -snapshot-inode "$snap_inode" -snapshot-id "$snap_id" \
  -archive-bucket archive -archive-prefix reports/ -idempotency-key "$request_key"
cryophase1 batch-resume -id "$batch_id" -receipt-principal upstream-lab \
  -mount /mnt/cryo-test-a -tape TESTA1 -second-mount /mnt/cryo-test-b -second-tape TESTB1
cryophase1 batch-status -id "$batch_id" -receipt-principal upstream-lab
```

批次绑定受理时指定的不可变策略版本。冻结记录包含源版本、目标映射、大小和校验值。跨批次复用只在同一接入方提供相同幂等键，且冻结内容完全一致时生效。续跑接收符合原策略的已挂载介质，逐对象原子预留，只尝试仍未受理的条目。暂缺介质或快照不可读取会逐项显示原因。已受理项提供原操作 ID，归档成功仍由对应的签名回执查询确认。同步提交结果未知时，用原批次 ID 查询或续跑。

```bash
cryophase1 batch-transfer -id "$batch_id" -new-id "$next_batch_id" \
  -receipt-principal upstream-lab -policy reports-v2
```

转交和受理通过原批次加锁串行判定。转交只复制未受理的冻结条目，保留源快照、目标键和校验值，并为新批次分配归档操作 ID。旧批次中的这些条目显示 `TRANSFERRED`，原批次随即关闭续跑。已受理条目的操作 ID、放置和策略版本保持原样。重试转交时沿用原批次 ID、新批次 ID 和目标策略版本。

`batch-close` 关闭后续受理，已受理归档继续。`batch-release` 在不存在未关闭的待受理条目、且所有已受理任务均已发布时，同步提交该批次的引用释放。转交为新批次建立独立快照引用。上游负责核对同一快照的所有引用和实际清理。

真实 DXN 回归在 `CRYO_S3_SMOKE=1` 下设置 `CRYO_DXN_BATCH_ROOT`、`CRYO_DXN_BATCH_EXPORT`、`CRYO_DXN_BATCH_DIR`、`CRYO_DXN_BATCH_NAME`、`CRYO_DXN_BATCH_INODE`、`CRYO_DXN_BATCH_SNAP_ID` 及 `CRYO_DXN_BATCH_MUTATE_HOOK`。专用目录的快照包含 `a.txt` 和 `b.txt`，测试钩子由上游操作员执行，替换活动目录的 `b.txt` 并新增 `c.txt`。容量不足和同步提交中断在临时测试数据库中注入。

跨策略回归同样使用包含这两个文件的专用快照，以 `CRYO_DXN_TRANSFER_ROOT`、`CRYO_DXN_TRANSFER_EXPORT`、`CRYO_DXN_TRANSFER_DIR`、`CRYO_DXN_TRANSFER_NAME`、`CRYO_DXN_TRANSFER_INODE`、`CRYO_DXN_TRANSFER_SNAP_ID` 及 `CRYO_DXN_TRANSFER_HOOK` 接入。测试中旧策略为双副本，新策略为显式单副本，并在转交事务等待同步确认时注入故障。

### 排队召回

```bash
cryophase1 recall-enqueue -id "$recall_id" -object "$job_id" -out /var/tmp/restored.bin
cryophase1 recall-job -id "$recall_id"
```

同一工作进程优先处理已挂载介质上的召回，再安排写入。请求须已达到同步发布边界，入队时绑定对象 UUID。同一请求 ID 可重复提交。调度按等待顺序选择可读副本，读取期间占用当前介质；数据校验失败时在原任务下换到另一盘，从头读取。确认长度和 SHA-256 后，以不覆盖已有文件的方式发布本地输出。工作进程重启时可核对已经生成的输出并补记完成。如果只想处理一盘已挂载的介质，可使用 `recall-work -mount ... -tape ...` 执行一次调度。

本阶段使用单工作节点、已挂载的介质和受控本地输出目录。机械臂选带、LBA 优化、共享暂存容量及 S3 下载期限留在后续接入。

### S3 网关与共享暂存

`s3` 提供路径式 `PutObject`、`RestoreObject`、`HeadObject`、`GetObject` 和 Range 下载。当前实例绑定一组 SigV4 凭据和一个桶。上传需提供实际长度及完整正文 SHA-256。可选的 `X-Cryo-Idempotency-Key` 须参与签名，同键且内容与已支持元数据一致时复用原任务。上传仅在双副本保护和发布事务同步确认后返回成功。召回按对象版本绑定，完成记录同步确认后开放下载。普通请求解析当前已发布版本，也可用 `versionId` 下载对应召回版本。

```bash
cryophase1 s3 -listen 127.0.0.1:9000 -lab-http -bucket archive -stage /shared/cryovault \
  -first-volume "$first_volume" -first-tape "$first_barcode" \
  -second-volume "$second_volume" -second-tape "$second_barcode" \
  -upload-quota 1073741824 -recall-quota 1073741824
```

用 `CRYO_S3_ACCESS_KEY` 和 `CRYO_S3_SECRET_KEY` 提供开发凭据。非实验模式必须配置 `-tls-cert` 和 `-tls-key`。网关和工作进程需要同一个绝对共享挂载路径。介质用 `media` 登记，另起已有的 `worker` 处理归档和召回。上传与召回各有事务配额，释放前须确认删除。暂存后端的单节点容错由实际共享存储提供，双网关联测使用同一主机的目录。

`CRYO_S3_SMOKE=1 scripts/phase1-smoke.sh /tmp/cryophase1` 额外启动两个网关进程，验证签名、幂等重试、共享暂存、查询、归档中断时的同步发布及召回，以及全量和 Range 下载。召回下载期从确认初始完成记录时起算，待核实的续期前仍可使用上一已确认期限。多桶凭据管理、读取租约续期、长期未完成上传对账及幂等记录到期仍待接入。

### S3 Multipart 上传

使用 `CreateMultipartUpload` 创建会话，按 `UploadPart` 返回的 ETag 提交有序分片清单。每次写分片都以独立文件持久化，且在同步提交后才确认。相同分片号只以最新成功提交的版本为准。完成请求冻结具体分片版本，工作进程顺序读取，不创建合并后的暂存文件。相同 `UploadId` 及清单可跨网关重试，清单变化返回冲突。归档发布前保留分片，最终成功以保护和同步发布为准。

尚未入队的会话支持 `AbortMultipartUpload`，空闲回收窗口通过 `-multipart-idle` 设置（默认 24 小时）。同一会话的修改在当前实现中串行化，竞争时可收到可重试错误。初版暂未提供 `ListParts` 和完成记录过期。

`CRYO_S3_SMOKE=1` 还验证分片替换、清单冻结、完成请求超时后在另一网关重试、只生成一条归档任务以及召回内容一致性。

### 验证结果怎么读

| 检查点 | 首份确认 | PROTECTED | 同步发布 |
|---|---|---|---|
| 首份数据、卷索引及同步事务完成 | 是 | 否 | 否 |
| 两份数据和带内目录均持久化，发布尚未确认 | 是 | 是 | 否 |
| 发布事务已获同步确认，不论独立归档是否滞后 | 是 | 是 | 是 |

应用只需 `CRYO_PRIMARY_DSN`。写事务使用 `synchronous_commit=on`，部署时由 Patroni 严格同步模式维持主库和一个同步备库。遇到取消同步等待、断线或超时，重试以相同操作标识读取原记录，并以该主库上当前同步备库的 WAL flush 位置核实；未能核实时保留上一确认版本及新版本暂存。已确认的记录可以缓存确认凭据，缓存丢失时重新核实。独立的基础备份、归档 WAL 连续性和实际全损 RPO 用 PITR 演练验证。

脚本暂停独立归档时验证在线上传、Multipart、召回和下载；停止同步备库接收并取消正在等待同步的提交时，验证旧版本仍可下载、新版本未发布、暂存未清理，恢复后复用原发布记录。另用归档回放实例验证 PITR。容器内的测试同步备库不替代 Patroni 故障切换验收。

### 本轮验证环境

除目录模拟外，使用 LTFS 2.4.9.1 的 file backend 搭建了两盘本地虚拟卷，覆盖 LTFS 挂载、索引刷新和带内目录写入。此环境用于验证单文件流水线，不作为 v5.0 的 LTFS 2.5.1、HOLO iSCSI、机械臂或 PR 验收。针对 HOLO 复跑，需先在隔离的 initiator 上由操作者准备两盘专用、已格式化并挂载的测试卷。
