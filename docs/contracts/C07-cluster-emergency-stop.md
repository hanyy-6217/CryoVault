# C07 · 集群紧急停止

依据 [核心引擎 v1.1 §10.1](../../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-37)。状态为实施与联审候选，接入真实设备前按 AT-040～043 复验。

## 不变量与事务

- 权威模式和 Stop Epoch 为 etcd 持久键。一次原子事务比较状态修订及命令 ID 未登记，再写新状态和凭证。相同命令与输入返回原结果，输入变化时拒绝。权限与命令来源由上游控制面核验。
- 模拟派工在命令边界核对 FDB 镜像、权威状态、命令 epoch/incarnation、持久登记的具体进程会话和本地截止时间。权威模式及会话资格在同一次线性化读取中复核。watch 用于加速通知。切换后仍可能在途的命令通过队列排空和物理隔离核对。
- 每个节点、Worker、进程会话均取得当前 epoch 的排空或物理隔离证据才可确认 HALTED。租约过期、连接断开或 CAS 成功时仍需核对。
- 恢复 RUNNING 采用独立许可，核对全部 ACK、设备状态、未知操作与控制面一致性，并记录双人审批。旧快照恢复先隔离旧控制面，切换 incarnation 或推进可信 epoch。

| 接口 | 权威失败处理 |
| --- | --- |
| EtcdStops.ApplyStop 与 ReadSafety | 使用线性化 etcd v3 事务，状态缺失或有租约时拒绝。提交结果未知时以同一 ID 重查或重试。 |
| safety.Check | 先读镜像，再读权威状态。不可达、epoch 不一致和期限过期返回不同拒绝结果。 |
| EtcdStops.RegisterWorkerSessions 和 ReadRegisteredWorkers | 登记受信的进程会话并保留曾登记的会话。名册和停止状态参与同一次比较更新，较早读取的名单或部分名单不能提交停止。 |
| EtcdStops.ApplyScopedHalt、AcknowledgeStop 与 FinalizeHalt | 仅在存在与请求完全匹配的持久名册时冻结当前停止 roster，按节点、Worker 和会话持久化 ACK，以同一 Stop Epoch 比较更新 HALTED。无登记的旧版无范围停止只允许进入 HALT_IMMEDIATE，无补登记名单或确认 HALTED 的路径。命令排空和物理隔离证据由实际设备接入层核验。 |
| EtcdStops.AuthorizeRecovery、ApplyRecovery 与 ReadRecovery | 两个独立审批记录绑定相同请求、停止命令、适用范围、设备与未知操作摘要及有效期。核对原 HALTED、镜像、冻结 roster 与完整 ACK 后消费许可，以原 incarnation 的下一 epoch 原子写入 RUNNING 和恢复凭证。上游验证审批主体与原始证据。 |
| EtcdStops.AuthorizeSignedRecovery 与 ApplySignedRecovery | 两位复核人分别对完整恢复请求签名。按可信配置核对签署人、独立 Ed25519 公钥及集群范围。许可持久记录复核人和公钥指纹。应用时重新验证当前授权及原许可签署证据。 |
| Mirror.ReconcileRecovery | 只接受当前有效的权威恢复凭证。比较原 HALTED 镜像，在同一个 FDB 事务中写入新 RUNNING 和凭证摘要。返回成功前再次核对权威状态。通用停止同步持续拒绝 RUNNING 输入。 |

[Go Worker 协调器](../../internal/workerclient/README.md) 并行关闭会话入口及排空。[本地 Worker roster](../../internal/workerregistry/README.md) 绑定配置的 Worker、进程会话和私有 socket，成员缺失或端点替换时拒绝使用不完整的 roster。重试已受理停止时使用原始 roster。真实 C++ 进程的模拟命令覆盖超时、重复停止、旧会话、在途完成和恢复。物理命令、设备隔离及生产审批主体认证继续按 [验收台账](../development/ACCEPTANCE.md) 验收。[etcd v3 HTTP 接口](https://etcd.io/docs/v3.6/dev-guide/api_grpc_gateway/)

签名入口接口为 `RecoveryVotePayload`、`NewRecoveryAuthorizer`、`AuthorizeSignedRecovery` 与 `ApplySignedRecovery`。请求绑定恢复标识、原停止、Stop Epoch、集群、设备及未知操作证据摘要、原因和有效期。密钥轮换后使用新的恢复 ID 及经当前密钥签发的审批。原许可只保留作审计。控制面在授权和应用前各读取可信密钥配置，身份证书、配置发布时序和原始设备证据由联审接入。开发验收使用独立测试密钥，不持久化签名或私钥。

```sh
CRYOVAULT_TEST_ETCD=/path/to/etcd go test -race ./internal/safety -run TestEtcdSignedRecovery
```

登记面只增加当前 incarnation 的会话。进程不响应或有同名新会话时仍保留旧成员。发令路径在首次使用会话前登记该会话，每个 incarnation 当前最多保留 64 个会话，达到上限拒绝新增。生产登记主体、会话退役和实际物理隔离证据由控制面和 HAL 另行核验。

```sh
CRYOVAULT_TEST_ETCD=/path/to/etcd go test -race ./internal/safety -run TestEtcdWorkerRegistration
```

## 调度排空期间的暂存上传

`DRAIN_SCHEDULING` 的签名 S3 隔离探针默认拒绝新 PUT。显式许可绑定当前 Stop Epoch。网关先核对 etcd 的停止状态和配置与 FDB 镜像，再从 Upload 分区取得本次请求的持久预约。请求体读取前复核许可。许可撤销时归还尚未写入的预约。完成 Staging 写入后，逻辑发布再次核对权威状态，并在发布事务中读取 FDB 镜像。镜像变更会阻止在途事务提交。已落盘但无法发布的对象保持不可见，保留计费供后续对账。接受的对象归档状态为 PENDING，召回入口保持关闭。

试验复用实际停止和镜像键值格式，配置发布及切换由隔离夹具驱动。设备派工与排空保持独立，生产策略发布、共享 Staging、在途请求确认及故障窗口按 C07 集成验收。[node94 证据](../development/evidence/node94-drain-staging-upload-ab27ae3-20261213.json)

## 运维命令

`cryovaultctl safety drain` 使用操作者指定的稳定命令 ID、当前 incarnation 和 Stop Epoch 请求 `DRAIN_SCHEDULING`。凭证受 etcd 对本集群状态键和命令回执键的读写权限约束，`--actor` 记录调用方填写的操作者标识。服务端原子持久化新模式及回执。提交响应丢失时沿用完整原命令重试，核对原回执。设备排空、镜像追平及执行面收敛以各自的安全证据确认。[命令与恢复操作](../development/HANDOVER.md#发起调度排空)

`cryovaultctl safety halt` 从权威登记名册请求 `HALT_IMMEDIATE`。名册为空或预期 fence 失效时拒绝。受理事务同时写入模式、命令回执和冻结名册。重试沿用原命令和已冻结范围。设备入口关闭、排空 ACK、FDB 镜像和最终 HALTED 由协调器及相应证据推进。隔离 HTTPS 用例分别验证排空权限、停机请求权限和 Worker ACK 写权限。[紧急停止运维](../development/HANDOVER.md#请求紧急停止)

## 权威签署人登记

`AuthorizeRegisteredRecovery` 和 `ApplyRegisteredRecovery` 使用由身份授权方管理的 etcd 键 `/cryovault/safety/{cluster}/recovery-signers`。记录是 `RecoverySigner` 列表，公钥使用 Go JSON 的 Base64 字节表示，`Scope` 必须等于所在集群，键须持久化。签核和恢复提交都在 CAS 中比较登记表修订号。许可记录其签署人修订，任何再次发布都会按新修订处理，即使重新发布原公钥也须使用新的恢复 ID。确认已经生效的恢复结果可通过 `ReadRecovery` 查询，用于后续镜像对账。

管理登记表的凭据与发起恢复的凭据分离。撤销全部签署人时保留空登记记录。已有兼容调用会在其写事务中确认该登记键仍为空缺。生产身份发布、真实设备审查和接入控制仍需联合评审。[node94 验收](../development/evidence/node94-c07-registered-recovery-715243b-20261213.json)

`cryovaultctl safety status --recovery-id` 通过 `InspectRecovery` 读取权威状态、许可、回执和当前登记表修订。当前和历史结果均可审计，镜像恢复继续使用要求当前结果有效的 `ReadRecovery`。[恢复状态查询](../development/HANDOVER.md#核对双签恢复回执)

FDB 版运维 CLI 分别提供 `authorize-recovery`、`apply-recovery` 与 `reconcile-recovery`。前两步复用权威签署人登记和原生 FDB HALTED 核验，签署人登记由独立权限发布。第三步读取当前运行回执，再推进 FDB 镜像。[运维流程](../development/HANDOVER.md#提交经两人签署的恢复请求)

### HTTPS 恢复权限

使用独立 etcd 凭据管理签署人、签发许可、提交恢复和对账。签署人管理员只写本集群登记表。许可签发者读取证明和状态，仅写许可键。恢复提交服务读取证明与许可，仅写权威状态和恢复回执。镜像对账身份对 etcd 只读，同时具有对应集群的 FDB 镜像写入权限。

etcd 按键授权。恢复提交服务持有状态和回执键的写权限，签名、已冻结名册和事务条件由受信服务校验。生产部署需限制服务凭据的分发，审批者使用独立签名密钥。[node94 验收](../development/evidence/node94-c07-recovery-https-rbac-e692475-20261213.json)

```sh
python -m tests.poc_safety.recovery_rbac_probe "$fdb_fixture" "$etcd_binary" "$native_cli"
```
