# CV-001 · 基线优先级与冲突裁决台账

核对基线为 `9d5c6aacb5e51935ab70f54986a0ad3186f74ab5`。v1.1 修订说明引用的 DB-LLD / POC-4 提交为 `66f8e32d6d7336ff3ddc5e0802a33a3484ec7afa`，两者均可在仓库历史查证。v6.2.1 HLD 的正式口径见[终审结论](architecture-review-v6.2.1.md#1-终审结论)。仓库中的 v6.2 HTML 是上版参考，附有[原 CR2 逐项回复](../CryoVault-DevSpec-v6.2.html#:~:text=11.%20%E9%99%84%E5%BD%95%EF%BC%9ACryoVault%20v6.1%20Round%202%20%E8%AF%84%E5%AE%A1%E6%84%8F%E8%A7%81)。CR5 编号及承接关系取自 [v1.1 §15.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-59)。

## 适用顺序

1. v6.2.1 终审决定架构方向和 CR4 关闭条件；生产能力须遵守终审及[正式编码入口](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-51)。
2. v1.1 按其[修订规则](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-1)继承未替换要求。实施细节按明确的安全契约、权威矩阵和验收判据执行，候选图例、配置和伪代码只在注明的范围使用。发现冲突时，以该台账关联的已生效裁决或适用门禁决定能否推进。
3. C01～C08 将实施条款拆成可评审契约。LLD、PoC 和联调提供设计及运行证据；联合评审、批准的 ADR 和真实环境验收分别负责关闭门禁。单项证据的实际环境和执行状态见[验收台账](development/ACCEPTANCE.md)。

## 冲突与适用口径

| 主题 | 现有裁决与暂行边界 | 尚待裁决或验证 |
| --- | --- | --- |
| **目录分片** · [v6.2 §3.2](../CryoVault-DevSpec-v6.2.html#:~:text=3.2%20%E5%BD%93%E5%89%8D%E7%89%88%E6%9C%AC%E4%B8%8E%E5%8E%86%E5%8F%B2%E7%89%88%E6%9C%AC%E7%9B%AE%E5%BD%95%E5%88%86%E7%A6%BB) · [v1.1 §3.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-9) · [§4.4](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-16) · [C01](contracts/C01-namespace-visibility.md) | 上版采用 `CRC32(bucket) % 16`、逆时间戳历史索引并描述桶级双写迁移。该哈希以桶为单位，单一桶的键仍落在同一分片。v1.1 概念键采用 Bucket + 有序 Key / 版本；`ns_cur` 仅由 Namespace 更新。 | DB-LLD / POC-3 给出热点、分页、版本顺序与迁移代价证据，再裁决生产分片、编码及兼容。保持 §4.4 的权威约束，PoC 键布局只用于隔离试验。 |
| **对象受理、Bundle 发布与失败清理** · [v6.2 §3.1](../CryoVault-DevSpec-v6.2.html#:~:text=3.1%20%E7%8B%AC%E7%AB%8B%20Bundle%20%E7%8A%B6%E6%80%81%E8%AE%B0%E5%BD%95%E4%B8%8E%20O%281%29%20%E5%8E%9F%E5%AD%90%E5%8F%91%E5%B8%83) · [v1.1 §7.2.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-28) · [CR4‑001](architecture-review-v6.2.1.md#cr4-001) · [C03](contracts/C03-bundle-atomic-publish.md) | 上版分批预写包含 `ns_cur`，并以 Bundle 标记和超时前缀清理为主。采用逻辑受理与物理发布分离、Attempt 隔离、双 `COMMITTED` 对账及带归属的精确 GC。三条权威发布记录是 DB-LLD 候选实现。 | DB-LLD / POC-4 联审，真实 HAL 封存凭据、Volume Guard 排空、未知事务及 GC 集成复验。16 卷是 PoC 候选上限，超限 Replica 完整性及 `q_arc` / `q_rep` 保序、幂等和补偿按 [v1.1 §15.3](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#remaining-design-decisions) 联审。 |
| **版本删除与回收** · [v6.2 §5.2](../CryoVault-DevSpec-v6.2.html#:~:text=5.2%20S3%20%E5%90%8C%E6%AD%A5%E5%93%8D%E5%BA%94%E4%B8%8E%E4%B8%8A%E6%B8%B8%E5%88%A0%E9%99%A4%E5%9B%9E%E6%89%A7%E7%9A%84%E4%B8%A5%E6%A0%BC%E5%88%86%E7%A6%BB) · [v1.1 §4.5](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-17) · [v1.1 §11.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-39) · [CR4‑002](architecture-review-v6.2.1.md#cr4-002) · [C02](contracts/C02-staging-durability.md) | 普通删除产生标记；覆盖保留有效历史。永久淘汰与正常缓存迁出使用各自许可，均核对权威引用、在途占用及恢复依赖。S3 受理、首份落带和上游可删源的完整保护各自确认。 | S3 / DB / Reclaim 联审统一引用判定，按真实共享 Staging 和媒体回收验证。v6.2 省空间示例不能用来解除有效引用。 |
| **正式介质与救援格式** · [v6.2 §2.1](../CryoVault-DevSpec-v6.2.html#:~:text=2.1%20%E5%9F%BA%E4%BA%8E%E5%AE%8C%E6%95%B4%20KV%20Subspace%20%E7%9A%84%E5%AE%B9%E9%87%8F%E8%AE%A1%E7%AE%97%E5%85%AC%E5%BC%8F) · [§4](../CryoVault-DevSpec-v6.2.html#:~:text=4.%20%E6%B5%81%E5%BC%8F%E5%BD%92%E6%A1%A3%E7%AE%A1%E9%81%93%E3%80%81%E7%AB%AF%E5%88%B0%E7%AB%AF%E6%A0%A1%E9%AA%8C%E4%B8%8E%E5%BC%82%E5%B8%B8%E6%81%A2%E5%A4%8D%E5%8D%8F%E8%AE%AE) · [v1.1 §6.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-22) · [C03](contracts/C03-bundle-atomic-publish.md) · [C08](contracts/C08-disaster-reconciliation.md) | 上版 TAR Chunk 与定位字段供参考；v1.1 Header / Data Records / Trailer 和现有双语言 Manifest 页均为候选。带内清单能证明介质候选和完整性。 | ADR-005 冻结容器、跨页根、字节序、版本兼容、黄金样本及独立救援。ADR-006 单独冻结 LTFS 封存与回读证据。 |
| **跨节点复制路径** · [v6.2 §5.1](../CryoVault-DevSpec-v6.2.html#:~:text=5.1%20%E4%B8%89%E7%A7%8D%E5%A4%9A%E5%89%AF%E6%9C%AC%E5%A4%8D%E5%88%B6%E6%89%A7%E8%A1%8C%E8%B7%AF%E5%BE%84) · [v1.1 §9.4](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-35) · [C06](contracts/C06-cross-node-streaming.md) | 上版写有跨节点内存直传；v1.1 默认采用持久 Staging 作为当前保守实施口径。直传按同一完整性、资源预留和分层确认规则受控启用。 | ADR-011、POC-5 和 §15.3 裁决默认数据路径、持久回退、双端故障、限流及续传，实测后冻结写入契约。 |
| **跨系统权威与严格同步** · [v6.2 §6.2](../CryoVault-DevSpec-v6.2.html#:~:text=6.2%20%E4%B8%89%E5%A4%A7%E6%9C%89%E7%8A%B6%E6%80%81%E7%BB%84%E4%BB%B6%20HA%20%E5%A5%91%E7%BA%A6%E4%B8%8E%20RPO%20%2F%20RTO%20%E8%BE%B9%E7%95%8C) · [v1.1 §3.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-9) · [§4.3](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-15) · [§4.4](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-16) | 终审冻结 PG 17 + Patroni 严格同步，覆盖上版 `synchronous_mode_strict: false` 示例。PG 保存期望配置与审计，FDB 使用已生效版本并持有对象权威记录，etcd 持有协调、所有权与停止事实。PG 与 FDB 通过发布和对账衔接。 | CV-006 / AT-004 / AT-043 核对精确版本、同步备库缺失与切换、防双主、配置发布中断及跨库隔离；投影无权回写对象事实。 |
| **FDB 容灾、容量与档位** · [v6.2 §2.1](../CryoVault-DevSpec-v6.2.html#:~:text=2.1%20%E5%9F%BA%E4%BA%8E%E5%AE%8C%E6%95%B4%20KV%20Subspace%20%E7%9A%84%E5%AE%B9%E9%87%8F%E8%AE%A1%E7%AE%97%E5%85%AC%E5%BC%8F) · [§6.2](../CryoVault-DevSpec-v6.2.html#:~:text=6.2%20%E4%B8%89%E5%A4%A7%E6%9C%89%E7%8A%B6%E6%80%81%E7%BB%84%E4%BB%B6%20HA%20%E5%A5%91%E7%BA%A6%E4%B8%8E%20RPO%20%2F%20RTO%20%E8%BE%B9%E7%95%8C) · [v1.1 §3.1.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-10) · [CR4‑004](architecture-review-v6.2.1.md#cr4-004) · [CR4‑005](architecture-review-v6.2.1.md#cr4-005) | POC-3 按终审三 Coordinator 验证前提，覆盖完整事务、Storage 与 TLog 角色。上版的两 Coordinator、225 TB / 45～48 节点、终审讨论的 330 TB / 60～64 节点及 v1.1 三级估算各有前提。 | 确认真实故障域、角色失效、重建、客户端成功间隔/请求中断与 ≤5 秒 RTO 验收口径。按真实 NVMe、KV、版本/Chunk 和故障余量冻结生产拓扑、容量及 ADR-008 档位。 |
| **PR、紧急停止与无 PR 设备** · [v6.2 §6.1](../CryoVault-DevSpec-v6.2.html#:~:text=6.1%20%E7%B2%BE%E7%A1%AE%20SCSI%2D3%20PR%20%E6%8E%92%E4%BB%96%E7%B1%BB%E5%9E%8B%E4%B8%8E%E9%9A%94%E7%A6%BB%E5%A5%91%E7%BA%A6) · [§6.3](../CryoVault-DevSpec-v6.2.html#:~:text=6.3%20%E5%85%A8%E5%B1%80%E7%B4%A7%E6%80%A5%E5%81%9C%E6%AD%A2%EF%BC%88Emergency%20Stop%EF%BC%89%E5%88%86%E7%BA%A7%E8%AF%AD%E4%B9%89) · [v1.1 §10.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-37) · [C05](contracts/C05-device-fencing.md) · [C07](contracts/C07-cluster-emergency-stop.md) | etcd 归属与 Stop Epoch 为逻辑事实。接管须证明旧路径已物理隔离；无 PR 设备采用静态绑定及受控人工移交。已登记停止和当前名册全部排空/隔离是两个事实，仅后者允许确认 `HALTED`。 | ADR-002 物理取证和 ADR-012 待真机分区、多发起端、不可中断命令及恢复审批证据；保留 LTFS 安全停止及 TapeAlert。 |
| **格式化与恢复后解禁** · [v6.2 §7.1](../CryoVault-DevSpec-v6.2.html#:~:text=7.1%20%E6%B6%88%E9%99%A4%E6%A0%BC%E5%BC%8F%E5%8C%96%E5%B9%B6%E5%8F%91%E7%AB%9E%E6%80%81%EF%BC%9AFDB%20%E6%9D%83%E5%A8%81%E4%BA%8B%E5%8A%A1%E5%B1%8F%E9%9A%9C) · [§8](../CryoVault-DevSpec-v6.2.html#:~:text=8.%20%E7%81%BE%E5%A4%87%E6%81%A2%E5%A4%8D%E5%8F%AA%E8%AF%BB%E9%9A%94%E7%A6%BB%E4%B8%8E%E7%89%A9%E7%90%86%E5%AA%92%E4%BD%93%E4%B8%80%E8%87%B4%E6%80%A7%E5%AF%B9%E8%B4%A6) · [v1.1 §11.2.1](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-41) · [§11.5](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-44) · [C04](contracts/C04-volume-guard.md) · [C08](contracts/C08-disaster-reconciliation.md) | 按 [CR4‑003](architecture-review-v6.2.1.md#cr4-003) 与 [CR4‑006](architecture-review-v6.2.1.md#cr4-006)，未知格式化按原操作与实物证据进入补提交、受控重试或隔离。卷身份一致后仍需检查点、事件链、介质与保护域对账，提交或删除未决时隔离。 | ADR-009 与 ADR-010 冻结物理代次标记、恢复点寿命、异地删除证明、逻辑/字节 RPO 和销毁水位；真实旧恢复路径及只读解除需联审后实测。 |

## ADR 状态核对

以下覆盖 [v1.1 §15.2 的 ADR-001～012](../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-60)，包括现有[决策记录](development/DECISIONS.md)索引范围之外的 010～012。

| ADR | 状态与现有依据 | 冻结或关闭仍需的证据 |
| --- | --- | --- |
| 001 | 已决定。PG 17 + FDB + etcd，PG 采用 Patroni 严格同步。 | 客户端精确版本、兼容升级、容量、HA 与严格同步的环境证据。 |
| 002 | 协调已决定，物理隔离待验证。etcd 协调路线。 | PR 类型、旧发起端隔离和无 PR 接管的真机验证。 |
| 003 | 待裁决。持久高可用共享 Staging 方向。 | 后端选型、文件/对象持久化、单故障容忍与配额。 |
| 004 | 待裁决。开发安装可在私有目录验证。 | systemd 或容器选择、硬件权限、生产部署及回滚。 |
| 005 | 待裁决。候选页可用于双语言只读验证。 | 正式格式、跨页、版本兼容和独立救援证据。 |
| 006 | 待裁决。LTFS 同步与重挂取得正常路径证据。 | 实际断电、脏卷、未知同步和读回等级。 |
| 007 | 待裁决。v1.1 规定 S3 验收矩阵。 | 正式兼容范围、最大对象、Restore 语义及共享容量映射。 |
| 008 | 待裁决。三级及千亿档用于工程验收规划。 | 正式 SLA、产能与性能分档的真实硬件证据。 |
| 009 | 待裁决。恢复须有连续事件和介质字节的独立证据。 | RPO/RTO、异地策略、检查点保留与销毁许可。 |
| 010 | 待裁决。格式化未知结果按证据分支。 | 物理代次标记、断电、标记丢失、补提交与隔离。 |
| 011 | 待裁决。持久路径为当前保守实施口径。 | spool 参数、流启用条件、双端资源和故障复验。 |
| 012 | 待裁决。etcd Stop Epoch、ACK 与物理隔离分层。 | 实际停止传播、控制面不可达、在途命令和授权恢复。 |

仓库现有文档与验收记录提供上述候选证据，冻结仍按对应批准记录和[真实环境验收](qa-plan-v6.2.1.md)执行。
