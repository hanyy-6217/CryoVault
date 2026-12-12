# C07 · 集群紧急停止

依据 [核心引擎 v1.1 §10.1](../../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-37)。状态为实施与联审候选，接入真实设备前按 AT-040～043 复验。

## 不变量与事务

- 权威模式和 Stop Epoch 为 etcd 持久键。一次原子事务比较状态修订及命令 ID 未登记，再写新状态和凭证。相同命令与输入返回原结果，输入变化时拒绝。权限与命令来源由上游控制面核验。
- Worker 在命令边界核对 FDB 镜像、权威状态、命令 epoch/incarnation 和本地截止时间。watch 用于加速通知。切换后仍可能在途的命令通过队列排空和物理隔离核对。
- 每个节点、Worker、进程会话均取得当前 epoch 的排空或物理隔离证据才可确认 HALTED。租约过期、连接断开或 CAS 成功时仍需核对。
- 恢复 RUNNING 采用独立许可，核对全部 ACK、设备状态、未知操作与控制面一致性，并记录双人审批。旧快照恢复先隔离旧控制面，切换 incarnation 或推进可信 epoch。

| 接口 | 权威失败处理 |
| --- | --- |
| EtcdStops.ApplyStop 与 ReadSafety | 使用线性化 etcd v3 事务，状态缺失或有租约时拒绝。提交结果未知时以同一 ID 重查或重试。 |
| safety.Check | 先读镜像，再读权威状态。不可达、epoch 不一致和期限过期返回不同拒绝结果。 |
| EtcdStops.ApplyScopedHalt、AcknowledgeStop 与 FinalizeHalt | 冻结当前停止 roster，按节点、Worker 和会话持久化 ACK，以同一 Stop Epoch 比较更新 HALTED。命令排空和物理隔离证据由实际设备接入层核验。 |

原生 [Go FDB 镜像](../../internal/safety/fdbmirror/README.md) 只允许更严格的停止状态，禁止用旧 epoch、旧 incarnation 或 RUNNING 观察放宽准入。[Go Worker 协调器](../../internal/workerclient/README.md) 并行请求本地入口关闭及排空，确认只从当前会话接收。真实 C++ 进程以模拟命令复验超时、重复停止、旧会话与在途完成。物理命令、设备隔离与恢复授权按 [验收台账](../development/ACCEPTANCE.md) 继续。[etcd v3 HTTP 接口](https://etcd.io/docs/v3.6/dev-guide/api_grpc_gateway/)
