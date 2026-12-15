# QA-PLAN · CryoVault v6.2.1 研发门禁

本计划关联 [架构终审](architecture-review-v6.2.1.md)、[研发计划](development-plan-v6.2.1.md) 与 [实测记录](acceptance-progress.md)。证据以目标版本、拓扑、执行时间、样本、故障触发点和恢复结果为准。联合评审确认门禁关闭。

## P0 验收与复验矩阵

| 门禁 | 隔离 PoC 证据 | 正式集成准入与验收 |
| --- | --- | --- |
| CR4-001 | POC-4 执行 P4-01～P4-14，记录原生 FDB 未知提交、负责人换代、卷排空模型和回放。 | 故障注入到真实 HAL 队列的加载、读取、取消和切换阶段。核对 Worker/设备 epoch、卷 UUID/代次、写入回执和 LTFS 清单。每个注入证明读与格式化准入互斥，保留未决占用，提交只发布一次。 |
| CR4-002 | SigV4 版本访问与版本淘汰互斥，统一引用判断覆盖模拟 Staging 和磁带。 | 共用生产引用判定后，接入共享 Staging 和 Reclaim 扫描，分别验证版本永久删除与正常缓存迁出。核对共享引用、租户保留期和未知结果。物理删除只在获授权测试域执行，收集权威状态和实际副作用计数。 |
| CR4-003 | 独立测试 FDB 上演练检查点、缺失后缀、重复重放、迁移、格式化代次变化和只读解除条件。 | 实际异地持久化、主站全损、读回字节和故障域核验。按 ADR-009 冻结的逻辑与字节 RPO/RTO、权限审批和媒体对账验收，比较业务侧确认的删除与恢复结果。 |

## P0 送审入口

| 联审项 | 设计和可复现证据 | 门禁审阅要点 |
| --- | --- | --- |
| CR4-001 | [P4-01～P4-14 送审证据及真实 HAL 联验准备](development/POC4-REVIEW.md) · [DB-LLD](db-lld-cr4-001.md) · [POC‑4 关闭矩阵](poc-4-validation-plan.md#3-送审与关闭) · [分页回收原生异常探针](../tests/poc4/README-paged-gc.md) · [50,000 成员发布的并发读](../tests/poc4/README-concurrent-publication.md) · [派生任务与旧副本位置竞争](development/ACCEPTANCE.md#2026-12-12-增量证据) · [node94 原始输出](development/evidence/node94-poc4-regression-20261212.txt) | 逐项审查权威发布键、COMMITTED 判定、Attempt 隔离与记录归属。确认模型的排空及封存输入如何由 HAL 取证；为后续真实加载、取消、切换与错误卷用例确认环境。 |
| CR4-002 | [版本与回收 LLD](cr4-002-version-reclaim-lld.md) · [生命周期、共享引用与原生结果未知探针](../tests/poc_versions/README-lifecycle-retry.md) · [Staging 领取与后端中断](development/ACCEPTANCE.md) · [共享后端与真带联验准备](cr4-002-version-reclaim-lld.md#4-共享-staging-与真实-reclaim-联验准备) · [热缓存与永久回收共用恢复依赖](development/evidence/p0-cr4-002-staging-recovery-dependency-0cd489d-20261215.txt) · [后端受理、接管与恢复依赖](development/evidence/p0-cr4-002-staging-execution-49a2120-20261215.txt) | 核对普通删除、覆盖、当前过期、永久淘汰及缓存迁出各自的影响。确认生产共用引用接口和结果未知的后端处理。明确标记或逻辑淘汰之后何时允许实际删除。 |
| CR4-003 | [灾备 LLD](cr4-003-recovery-lld.md) · [连续重放与权威服务不可达探针](../tests/poc_recovery/README-native-replay.md) · [原生备份及后续重放](../tests/poc_recovery/README-backup-replay.md) · [目标确认与源端裁剪](poc-4-validation-plan.md#p4-14-异地确认与源端裁剪复验) · [生产异地联验准备](cr4-003-recovery-lld.md#生产异地恢复联验准备) · [按范围审批及两主机只读恢复](development/evidence/p0-cr4-003-write-scope-771f58e-20261215.txt) · [恢复状态与源端裁剪](development/evidence/p0-cr4-003-materialized-checkpoint-0f7e1ef-20261215.txt) | 核对业务和事件的事务边界、检查点及连续前缀、已确认删除的防复活、全局解除只读。以异地拓扑冻结 ADR‑009 和 RPO/RTO 测量口径，明确旧站点隔离与介质读回的验证范围。 |

当前门禁均等待联合评审。节点、实测次数、故障错误码及未覆盖项见 [验收台账](development/ACCEPTANCE.md)。评审记录需关联基线提交、适用检查及遗留项。实际介质和全损测试按批准的故障窗口执行。

以下为提交后补齐的关键证据。实际集成仍按上表的对应项验收。

| 联审项 | 可直接复核的代码与证据 | 现有证据的覆盖范围 |
| --- | --- | --- |
| CR4‑001 发布与清理 | [同一读点核对结果未知](development/evidence/node94-p4-publish-single-read-fe8b470-20261213.json) · [多 Chunk 事务预算](development/evidence/node94-p4-chunk-budget-20261213.jsonl) · [多卷分页回收](development/evidence/node94-p4-multivolume-gc-20261213.jsonl) · [多卷排空竞争](development/evidence/node94-p4-multivolume-guard-20261213.jsonl) | 原生 FDB 和模拟介质涵盖获胜提交、迟到原事务、旧 Attempt、卷占用及 GC。在真实 HAL 集成中复验设备 epoch、取消、队列排空和封存回执。 |
| CR4‑002 版本保护与缓存迁出 | [同名条件覆盖与原生冲突](development/evidence/node94-s3-conditional-version-9f5c572-20261213.json) · [LIVE 迁出的引用与保护条件](development/evidence/node94-live-staging-eviction-20261213.json) · [本地后端中断重启](development/evidence/node94-live-eviction-recovery-20261213.json) | 签名历史读取、共享引用、置换后查证和重启对账均在隔离模型复验。生产共享 Staging、物理回收和统一引用接口仍待集成。 |
| CR4‑003 事件、确认与恢复 | [原生重放结果未知](development/evidence/node94-native-replay-sampling-9812f13-20261213.json) · [目标代次更换后的重建](development/evidence/node94-p4-dr-target-rebuild-20261213.json) · [双侧确认与裁剪](development/evidence/node94-p4-dr-target-unknown-20261213.json) · [隔离恢复点测量](development/evidence/fdb-replay-rpo-node94-20261212.json) · [只读可见性的前缀回执和摘要](development/evidence/node94-recovery-prefix-evidence-d42e692-20261213.json) · [销毁许可的恢复证据修订号](development/evidence/node94-reclaim-evidence-revision-6b6cefc-20261213.json) | 已验证覆盖连续水位、缺失页、禁止已删除对象复活及落后目标的隔离重放。实际异地持久化、旧站点隔离、介质读回及 ADR‑009 生产 RPO/RTO 仍待验收。 |

## 资源与设备试验

| 试验 | 场景与判据 | 当前依赖 |
| --- | --- | --- |
| POC-1/2 | 分别隔离单发起端与当前发起端，记录 PR 切换、持有进程、设备命令及卷状态。正常停机与故障停机分别验证，未知状态按原操作记录对账。 | 多发起端批准环境及故障介质。node94 现有授权测试卷为 `RC0018L9`，温度例外仅适用于已记录的单次验收。 |
| POC-3 / CR4-004 | 在候选拓扑分别中断 Coordinator、Storage、TLog、事务角色和任一物理节点，持续发起幂等读写。记录最后成功与恢复后的第一次成功、请求失败、客户端重试、重建进度和校验差异。 | 独立获授权的实际节点与网络故障注入。评审分别确认业务请求中断和最长恢复间隔，随后冻结 5 秒验收口径。 |
| POC-3 / CR4-005 | 对真实 KV 记录按对象大小、Chunk、历史版本、队列、幂等及事件保留测量逻辑与物理占用。跑完高水位、节点损失和扩容预留后发布节点矩阵。[预算和实际验收入口](development/AT048-CAPACITY.md)。 | 目标存储引擎、负载分布、NVMe 可用规格、拓扑、保留期与故障容量预算。 |
| POC-5 | 单驱动以段为单位从源带读入、换带、向目标写入并复核。跨节点验证重传与断点续跑，分别核对分段和最终对象 SHA-256。 | 两盒已批准测试卷、可用节点及已评审的 Replica、共享 Staging 协议。 |

安全判据包括有效历史版本零意外不可读、未提交物理位置零泄漏、错误卷零数据命令、无未经证明的格式化和零已确认删除复活。任何失败阻断相应场景，保留原始日志、稳定操作 ID 和设备状态，再执行针对性复验。
