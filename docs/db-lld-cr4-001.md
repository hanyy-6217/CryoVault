# DB-LLD 草案 · CR4-001 Bundle 原子发布与物理索引隔离

适用基线为 CryoVault v6.2.1。本稿供数据库、归档、S3、调度、Reclaim 和 DR 联审。验证入口见 [POC-4 方案](poc-4-validation-plan.md)。门禁仍待关闭。[CR4-001 终审条件](architecture-review-v6.2.1.md#cr4-001)

## 1. 权威状态与读取边界

- **逻辑对象版本。** `ns_cur`、`ns_ver` 和不可变对象版本记录由对象版本事务维护。S3 已受理、可从 Staging 读取的版本在归档前仍可读。归档意图绑定不可变的版本 ID、输入摘要与目标副本槽，归档预写和发布均不修改 `ns_cur`、`ns_ver`。同名覆盖只由命名空间事务决定先后。历史版本仍按其版本 ID 读取，删除和保护策略归 CR4-002。
- **磁带副本。** 每个候选位置归属于一个 Attempt。一次 FDB 读事务解析对象版本、目标副本槽、具体 Attempt 和物理索引。仅在该 Attempt 的 Bundle 记录为 `COMMITTED`、且稳定幂等记录指向同一 Attempt 时，候选位置才进入可读集合。仍有完整旧副本或允许回读的 Staging 时按读取契约使用该来源。已发布位置缺失或身份矛盾视为一致性故障并隔离，保留故障证据。
- **派生字段。** `storage_tier`、汇总保护状态、列表展示和逐对象复制任务可按提交事件异步更新。消费以版本 ID、归档操作 ID 和所选 Attempt 为条件，支持重放，禁止旧事件覆盖新结果。需要允许清理 Staging 或发送上游保护回执时，读取权威版本引用和所需副本的提交证据。异步字段不承担该授权。
- **原子性的观察点。** 以同一个 FDB read version 观察，Bundle 的成员物理记录同批变为可用。跨多个事务的列表或扫描按各自读点观察。缓存可加速定位，提交、回收和格式化授权以 FDB 为准。

本稿对接已经合法受理并拥有不可变来源的逻辑版本。若另有入口要求“写到磁带才首次生成逻辑版本”，该入口的命名空间与失败语义须由 S3/归档联审补齐。

## 2. 身份、所有权与键域

下列键为逻辑元组。生产编码、保留周期和大小上限由本稿与 PoC 复核后冻结。

| 记录 | 内容及约束 |
| --- | --- |
| `archive(archive_id)` | 请求指纹、任务 ID、当前 Attempt、所有权 epoch、`PENDING / COMMITTED / CANCELLED`。提交后保留获胜 Attempt、Bundle、摘要和结果。每次业务操作使用稳定的 `archive_id`。重复 ID 携带不同指纹时返回冲突。 |
| `bnd(bundle_id, attempt_id)` | `PREPARING / SEALED / COMMITTED / ABANDONED / REAPING / REAPED`。包含任务和 epoch、封存计划摘要、批次进度、卷身份清单。Attempt 永不重用。 |
| `rep(bundle_id, attempt_id, version_id, copy_slot)`，`chk(bundle_id, attempt_id, version_id, copy_slot, chunk_no)` | 存放副本和 Chunk 物理位置。记录固定包含来源版本与归属。不同 Attempt 的索引没有重叠键。 |
| `t_idx(barcode, generation, lba, offset, bundle_id, attempt_id, version_id, copy_slot, chunk_no)` | 保持卷内物理顺序。与对应 Chunk 和清理目录同批入库。即使失败重试复用坐标，Attempt 后缀也隔离索引。 |
| `slot(version_id, copy_slot)`，`bnd_obj(version_id, copy_slot, bundle_id, attempt_id)` | `slot` 以事务比较认领稳定初始归档意图，阻止不同归档操作竞争同一版本同一槽。`bnd_obj` 是按版本查询的候选入口，选择 `slot` 所指意图的获胜 Attempt。重试沿用意图和槽，以新 Attempt 写候选。已提交槽的位置切换由 Reclaim 专门事务执行。 |
| `vol_ref(barcode, generation, bundle_id, attempt_id)` | 在该卷发生外部写入前登记。准备期间视为在途占用，提交后持续阻止格式化，直至按权威生命周期释放。 |
| `attempt_gc(bundle_id, attempt_id, item_no)` | GC 目录，精确记录归该 Attempt 所有的 `t_idx`、`bnd_obj` 等外部键。目录项与数据同事务写入。共享键 `slot`、逻辑目录和对象主记录不在删除列表中。 |
| `archive_event(事件顺序, archive_id)` | 随发布写入一条 Bundle 级提交事件，带获胜 Attempt、封存摘要和定位成员清单的引用。成员清单按页预写并封存，按 DR/复制消费与恢复保留要求保存。 |

同一意图更换 Attempt 时，在事务中抢占所有权 epoch 并更新 `archive`，原 Attempt 进入 `ABANDONED`。已提交意图不可换 Attempt。 如需让新意图认领已取消意图的未提交槽，在独立事务读取原意图的取消证明、槽归属和原 Attempt 状态后，以比较更新转移槽。陈旧意图无法重新认领。新的 Worker 获得写入权前还须经过调度与 HAL 的设备 fencing。FDB 的 epoch 使旧 Worker 无法继续修改元数据。

## 3. 事务与故障处理

| 阶段 | 权威读取及前置条件 | 写入及结果 |
| --- | --- | --- |
| 建立意图和卷预留 | 新事务读取已有 `archive`，核对指纹；逐卷读取 `vol_guard`，匹配条码、UUID 和代次且为 `ACTIVE`。 | 建立意图和 Attempt。每个目标卷在写带前登记 `vol_ref`。未取得预留或设备写入权时不下发写带。 |
| 分批预写 | 每批用会产生冲突的读校验 `archive` 的当前 Attempt/epoch、`bnd=PREPARING` 和所用卷仍可写。核对逻辑版本与计划记录，创建或确认同意图的 `slot` 认领。 | 由 HAL 在 FDB 事务外完成写入、校验及 LTFS 索引同步。元数据按固定批次 ID、序号和清单摘要提交。同事务写物理索引、反向索引、GC 目录和批次完成进度。重放同一批次须匹配原内容。 |
| 封存 | 核对不可变计划、所有批次及其摘要、卷身份与校验凭据。每一批必须覆盖计划中唯一且连续的序号；批次追加及进度更新同事务。 | 封存事务将末尾进度、条数和累计摘要与计划核对后置为 `SEALED`。缺批、重叠或摘要不符不能封存。批次校验分段进行；封存阶段读固定大小的进度和计划摘要，后续预写会因读过 `bnd` 而冲突或被拒绝。 |
| 最终发布 | 常规事务读 `archive`、`bnd`，以及预定清单中每个卷的 `vol_guard` 和 `vol_ref`。匹配请求、当前 Attempt、epoch、封存摘要、预留和卷身份，且所有 Guard 均为 `ACTIVE`。 | **同一个 FDB 事务只写三条记录**：`bnd=COMMITTED`、`archive=COMMITTED` 含获胜结果、一条 `archive_event`。事务不扫描成员，也不写单个对象、索引、`storage_tier` 或逐对象队列。 |
| 派生消费 | 由提交事件定位封存清单，按页核验版本、获胜 Attempt 与槽。 | 按可重放的逐项标识派生层级展示和复制任务。每个消费进度只在相应写入成功后推进。 |

**大小边界。** 最终事务随目标卷数变化，在固定卷数下与对象、Chunk 和批次数无关。草案用 **16 个卷身份**作为单次发布的 PoC 上限；卷集合在计划封存前确定，超限拒绝该次发布。跨更多卷的大对象和多 Bundle Replica 如何保持完整可用、如何限制活跃引用，留给 DB/SCHED 联审与 CR4-006。不得将只完成一部分的副本计入保护状态。PoC 的建议预算见验证方案，生产上限待评审。

**提交结果未知。** 事务外的写带、回执和 GC 不随 FDB 自动重试重复执行。遇到 `commit_unknown_result`、客户端超时或断连，新读事务核对稳定 `archive_id`、请求指纹和获胜 Bundle。只有匹配的 `archive=COMMITTED` 与 `bnd=COMMITTED` 才返回原成功结果，含获胜 Attempt。读到 `PENDING` 时，在状态可用且拥有当前所有权时，用同一 Attempt、同一三键事务补提交；需要更换 Attempt 时，先执行有冲突保护的所有权切换。结果仍不可观测时维持待定并保留来源及占用。单次读到未提交不能授权清理；发布与撤销都必须竞争相同的权威键。提交标记和成功结果保留至业务约定的重试与恢复期限，过期请求禁止重新使用旧操作 ID。

**Volume Guard。** 发布事务对 Guard 使用有冲突保护的读。`ACTIVE → DRAINING` 写同一个 Guard。若发布先提交，排空后必能看到仍有效的 `vol_ref`，卷不得锁定格式化；若关闭准入先提交，正在发布的事务冲突或校验失败，重新分配时走新 Attempt。排空须覆盖在途 Worker、旧所有权和卷预留。格式化检查以卷代次下的剩余占用为准，结合物理索引及提交状态对账。关闭准入且固定排空代次后可分页验证引用为零，最后在事务内复核 Guard、排空身份与证据。关闭准入期间禁止新增或重新激活对该代次的引用。证据缺失、卷身份未知或引用不一致时阻止格式化。

以上冲突与重试用法依据 FoundationDB 的事务指南与已知限制。实际客户端和集群版本须在 PoC 记录中固定。[FoundationDB Developer Guide](https://apple.github.io/foundationdb/developer-guide.html) · [FoundationDB Known Limitations](https://apple.github.io/foundationdb/known-limitations.html)

## 4. GC 的状态机与清除权限

1. **发现。** 超时只触发调查。清理前确认原 Worker 已退出或被可靠隔离、任务已撤销或 epoch 已切换。验证过程中的读失败、结果未知或卷身份未知延后处理。
2. **撤销与抢占。** 调度事务以非快照读校验任务归属、`archive`、`bnd` 和初始归属 epoch。撤销当前未提交 Attempt 时变更 `archive` 的当前 Attempt/epoch 或取消意图，并将原 Bundle 标为 `ABANDONED`。若已提交或是获胜 Attempt，撤销失败。清理事务只允许已撤销的 Bundle 转入 `REAPING`，并登记 GC owner 与独立 GC epoch。接管清理时增加 GC epoch。
3. **分批清除。** 每一批在同一事务内读取 `archive`、`bnd`、当前 GC owner/epoch 和目录项。核对内容、键中的 Attempt 归属及提交状态后，仅删除本 Attempt 的精确键，并与清理进度同事务提交。键已缺失可幂等推进；记录存在但归属不符时停止并隔离。写入者已被元数据 epoch 和设备 fencing 阻断，清理目录分页遍历期间无新成员。禁止按 `bundle_id`、卷号、对象 ID 或 LBA 单独清除。
4. **完成。** 经分批核销和剩余目录校验后置 `REAPED`，保留阻止陈旧 Worker 或迟到重试的墓碑。只在确认活动 Worker、未决提交与有效引用均已解除后释放失败 Attempt 的卷占用；缺失权威记录时保守保留。GC 只清理失败 Attempt 的元数据，不删除带上数据、共享 Staging 或已提交的历史版本。真实介质回收由 Reclaim、有效引用和 Volume Guard 门禁控制。

## 5. 联审事项

- S3 和归档确认版本受理与 Staging 回读边界，CR4-002 补齐永久淘汰后物理轨迹与副本槽保留、清退规则。
- SCHED 和 DR 确认 Bundle 级提交事件如何驱动复制和异地重放，审核清单保留与消费水位。若保留参考稿的逐对象事务内入队语义，须在发布事务维持有界的前提下给出等价交付契约。
- HAL 和 Reclaim 确认卷 UUID、代次、fencing、排空证据以及格式化结果未知后的三条分支。PoC 的模拟格式化结果不作为真机接管证据。
- DB 确认卷数上限、批次编码预算、幂等与墓碑保留期，以及跨更多卷的 Replica 模型。完成 POC-4 并评审对应证据后方可关闭本门禁。
