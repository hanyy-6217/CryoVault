# CryoVault 持续研发计划

规范以 [核心引擎 v1.1](../../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html) 和 [v6.2.1 架构终审](../architecture-review-v6.2.1.md) 为准。基线优先级、冲突与 ADR 状态见 [CV-001 裁决台账](../cv001-baseline-precedence.md)。基础实现、隔离 PoC 与设计评审可以并行。数据提交、永久淘汰、格式化、Reclaim、灾难恢复按 v1.1 §13.1 工作准入。所有里程碑依赖已通过的前置门禁。

| 里程碑 | 交付路径 | 退出证据 |
| --- | --- | --- |
| M0 / G0 | CV-001～008、CV-011；ADR 和契约拆分，设备 WWID/元素身份，LTFS、故障注入、真实数据库、介质格式与 Staging。 | 已评审 ADR、双语言黄金样本、真实介质与 Fencing 故障记录、容量基准。 |
| M1 / G1 | 对应 G0 后接 CV-009/010/012；介质首份归档、检索、召回、池与 CLI，对账与节点恢复。 | 按 AT-006～009、AT-031～034 的适用条款运行完整系统；含已承诺的 1 TB 校验与进程/断电回读。 |
| M2 / G2 | G1 后接 CV-014，完成签名与版本、LIST、Multipart、Range、Restore、协议兼容、授权和容量。 | 实际 SDK 兼容、共享 Staging 与 GC 故障测试，保留及持有约束无违反。 |
| M3 / G3 | G1 后接 CV-013/015/019，S3 联调依赖 G2；多驱动、1:N、亲和性、分段复制与自动修复。 | 真机分段、多个保护域、背压、公平性、调度死锁及修复结果。 |
| M4 / G4 | G3 与 G0 Fencing 后接 CV-016/020，严格同步、协调、共享 Staging、接管与 Stop Epoch。 | 原三物理节点方案保留实测结论。生产候选须通过经评审拓扑的任一物理故障域、RTO、客户端重试、无双写及停止/隔离验证。 |
| M5 / G5 | G4 后接 CV-017/018/021，Volume Guard、Reclaim、格式化边界、异地 DR 与独立救援。 | 通过 P0 联审和实际异地全损/恢复演练，验证可恢复字节、零误格式化和按范围解禁。 |
| M6 / G6 | G5 后交付管理 UI、审计权限、运维、安装、升级/回滚和稳定性。 | 完整用例、性能和 168 小时负载报告，安装/升级/灾备包、无未解决的 P0/P1 缺陷。 |

调度按前置已满足、失败损失最大及可获得环境的顺序选任务。用 [TASKS](TASKS.md) 固定实施依赖，以 [ACCEPTANCE](ACCEPTANCE.md) 按 AT 登记证据，阻塞条件见 [BLOCKERS](BLOCKERS.md)。

八项契约的联合审查入口为 [目录可见性](../contracts/C01-namespace-visibility.md)、[Staging 耐久](../contracts/C02-staging-durability.md)、[Bundle 发布](../contracts/C03-bundle-atomic-publish.md)、[Volume Guard](../contracts/C04-volume-guard.md)、[设备 Fencing](../contracts/C05-device-fencing.md)、[跨节点数据面](../contracts/C06-cross-node-streaming.md)、[紧急停止](../contracts/C07-cluster-emergency-stop.md) 与 [灾备四维对账](../contracts/C08-disaster-reconciliation.md)。

## 带库 CLI 优先级调整

优先实现磁带入库的预检、意图记录、模拟搬运和落位后登记，并以同一搬运与对账逻辑并行验收出库。格式化先交付详细设计、只读预检、状态查询和模拟验收。真实动作依赖适用门禁与介质授权。AT‑030 与已启动的 FDB 容量试验继续运行，三个 P0 的正式联审、AT‑007 和 G0～G6 出口条件继续跟踪。[CLI 与复验](tape-cli.md)

## AT-048 容量验证安排

以已结束的千万单版和百万多版样本作为预算输入。亿级隔离试验增加独立挂载预检，生产三档与千亿后续项各自保留实测准入。按实际 NVMe、故障域和 AT-052 业务恢复及重平衡结果冻结资源。[候选预算和退出条件](AT048-CAPACITY.md)

## AT-030 活动证据与终态

隔离长跑保留原服务、源提交和检查点。活动期可独立核验已发布前缀及资源趋势。服务退出后，以单一完整会话的时间窗、全部读回结果和故障记录核对连续 168 小时。正式候选环境另行验证实际多物理域、介质、容量增长和故障注入。[取证程序](../../tests/poc_endurance/README.md#活动前缀和连续时长核验)

## AT-007 真带前置

AT-007 私有混合语料夹具按当前对象而非总语料预留本地暂存。写入及提交确认后的精确分片清理与生产回收路径独立。确认设备健康、机械手与驱动所有权、目标测试卷、写入窗口及暂存预算后，按 1 TB 的完整真带流程验证同步、清缓存、退带重挂和逐对象召回。[现有入口、失败保留及校验](../../tests/poc_s3/README-at007.md#ltfs-混合尺寸验收入口)
