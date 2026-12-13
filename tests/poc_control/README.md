# CV-006 · 配置发布与协调一致性 PoC

此探针使用临时单节点 PostgreSQL 17、单进程 FDB 和单节点 etcd。在 PostgreSQL 持久化配置版本与 Outbox，在 FDB 发布生效快照和操作凭证。etcd 保存协调 owner，FDB 只镜像经核对的 epoch 与 etcd revision。三者采用 v1.1 §4.3/4.4 的权威划分。

- PostgreSQL 在一个事务内写入期望代次、策略快照、Outbox 和管理审计回执。审计回执关联操作 ID、代次、策略摘要、调用方传入的操作者标识和 UTC 时间。审计写入触发真实约束失败时，整笔事务回滚。
- 相同操作 ID、代次、操作者及策略摘要重试返回原回执。异参重试拒绝。并发请求按期望代次所在的行串行核对，后续版本和旧 Outbox 的移除都不会使保留的审计回执失效。PG 回执证明配置请求已登记，策略是否已生效仍通过 FDB 凭证查询。调用方身份由正式接入层核验。
- FDB 用取消和预先构建的冲突事务复现发布前中断、发布后丢应答、重复提交及迟到旧代次。重复发布通过稳定操作 ID、版本和内容摘要匹配持久凭证，且不能令生效版本回退。
- etcd 用真实 ModRevision 比较拒绝旧提交，并以线性化读取核对丢应答场景中的 owner。未获得模拟的前任隔离证据时保持 FDB 准入镜像缺失或不一致。稳定证据匹配后才允许记录新镜像。

## 复现

在已有 Python 3.11 与 FoundationDB 7.4.8 客户端绑定的隔离研发机准备 FDB 发布二进制目录。使用本机已安装的 Podman 和已缓存的 `docker.io/library/postgres:17` 镜像，并获取经发布校验值验证的 Linux etcd 二进制。PostgreSQL 使用临时无网络容器，FDB 与 etcd 只绑定临时的回环端口。释放时仅停止本次探针启动的服务。 [etcd 3.6.17 发布](https://github.com/etcd-io/etcd/releases/tag/v3.6.17) · [etcd v3 JSON API](https://etcd.io/docs/v3.6/dev-guide/api_grpc_gateway/) · [FoundationDB 7.4.8 发布](https://github.com/apple/foundationdb/releases/tag/7.4.8)

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc_control.activation_probe /path/to/fdb /path/to/etcd
```

本次实测 PostgreSQL 17.12、FoundationDB 7.4.8、etcd 3.6.17。数据库提交、事务冲突与 CAS 使用真实服务，应答丢失和设备隔离为可控模拟。观察一致性只用于验收，实际危险命令仍需正式授权、设备隔离和命令级准入。Patroni 严格同步、真实故障注入、三级容量与三节点 HA 按 AT-004 / AT-052 执行。

## 远端持续验证

控制面变更会触发 `Control plane acceptance`。作业固定 PostgreSQL 基础镜像摘要，校验 FoundationDB 和 etcd 下载，运行配置发布、派工、原生同步、备份恢复、PITR、Patroni 严格同步和 DCS 接管用例。测试容器关闭外部网络。Patroni 版本与镜像标识记录在作业日志中，三物理节点和生产 RTO 仍由正式验收覆盖。[工作流](../../.github/workflows/control-ci.yml)

## PostgreSQL 17 原生同步复制

`replication_probe` 在同一个无外部网络的临时容器内启动 PostgreSQL 17 主实例和基于 `pg_basebackup` 的备实例。主实例启用 `FIRST 1`，客户端事务要求 `remote_apply`。停止备实例后，写入会话在 `SyncRep` 等待。备库恢复后，主备读出相同的期望配置、策略、Outbox 和审计回执。

第二次断开备库时，从另一 SQL 会话取消仍在 `SyncRep` 的写请求。客户端收到同步等待取消告警，主库可以读出该操作的本地审计回执。同步确认仍属未知。相同操作 ID 重试时仍等待备库应用 WAL，确认后返回原审计回执，各业务记录仍仅一条。客户端须把同步等待取消的告警或回执传输中断当成结果待定，并以原操作 ID 对账。

```sh
python3.11 -u -m tests.poc_control.replication_probe
```

测试只停止本次的备库。验证 PostgreSQL 17.12 的复制确认行为，应用不把未确认的请求视作失败或成功。Patroni 的选主、DCS 和严格同步自动维持需要独立验证，多物理节点断电和接管仍由正式 AT-004 验收。 [PostgreSQL 17 同步复制设置](https://www.postgresql.org/docs/17/runtime-config-replication.html#RUNTIME-CONFIG-REPLICATION-PRIMARY) · [Patroni 严格同步](https://patroni.readthedocs.io/en/latest/replication_modes.html)

## Patroni 严格同步

`patroni_probe` 在另一个无外部网络的容器中使用真实 etcd3 DCS、两个 Patroni 进程和两套 PostgreSQL 数据目录。启用 `synchronous_mode`、`synchronous_mode_strict` 和单同步副本。终止本轮备库的 Patroni 进程并停止其数据库后，等待主库 Patroni 将同步候选配置为 `*`，跨多个 HA 周期确认仍无候选且写入在 `SyncRep` 等待。备实例重新加入并达到同步后，由原请求获得确认。稳定操作 ID 重试后，主备的期望配置、Outbox 和原审计回执一致。

```sh
podman build --pull=never --network=host -t localhost/cryovault-patroni-poc:pg17 \
  -f tests/poc_control/Containerfile.patroni tests/poc_control
python3.11 -u -m tests.poc_control.patroni_probe /path/to/etcd
```

镜像构建需要访问基镜像的 Debian / PGDG 软件包仓库。运行阶段不使用宿主网络，只启动本次无外部网络的测试节点。实测版本为 PostgreSQL 17.12、Patroni 4.1.5、etcd 3.6.17。该场景覆盖 Patroni 对备库丢失后严格同步的维持及恢复，主库失效、提升接管、DCS 仲裁故障与多物理节点拓扑仍按 AT-004 另行验证。

### 主库提升与 DCS 仲裁

`patroni_failover_probe` 在同一个无外部网络的容器内启动三个独立 etcd Raft 成员、两个 Patroni 进程和两个 PostgreSQL 17 实例。断开第一个 etcd 成员后，验证剩余两成员仍可确认 DCS 读，以及 PostgreSQL 同步写入能被主备读取。确认 DCS `/sync` 已记录可提升备库后，再终止本轮主库 Patroni 进程并停止对应数据库。等候同步备库取得 leader 锁，核对之前确认的审计回执、策略和 Outbox。启动旧主后确认它作为备节点回归，在其 SQL 端口主动写入得到 `25006`。在已同步的新主重试原操作仍返回相同审计回执，随后验证新策略可继续登记。

再停止第二个 etcd 成员，使最后一个成员进程继续响应版本查询，线性化 leader 读因仲裁不足失败。本轮保持 `failsafe_mode=false`。确认已提升的主库转为 recovery，两个实例主动写入均得到 `25006`。恢复一个 etcd 成员后核对 DCS 和 SQL 的唯一主库、同步备库、既有收据和恢复后的新写入。

```sh
python3.11 -u -m tests.poc_control.patroni_failover_probe /path/to/etcd
```

在 PostgreSQL 17.12、Patroni 4.1.5、etcd 3.6.17 的一次实测中，从触发主库停止到观察到备库提升及读取确认凭证用时约 20.70 秒；从触发仲裁丢失到观察到双端拒绝写入用时约 8.56 秒。此前一次运行尚未确认 DCS 的 `/sync` 提升资格，备库保留只读。最终复跑加入该前置取证。结果仅覆盖容器内真实进程及 Raft 成员故障和恢复，物理主机、电源、共享 FC 设备隔离与生产拓扑仍由相应验收覆盖。 [Patroni DCS 仲裁丢失处理](https://patroni.readthedocs.io/en/latest/dcs_failsafe_mode.html)

## AT-029 PostgreSQL 物理备份和还原

备份探针在无外部网络的 PostgreSQL 17 容器内运行 `pg_basebackup`，以流式 WAL 和 SHA‑256 清单取得基础备份。`pg_verifybackup` 校验文件及 WAL，再用修改了 `PG_VERSION` 的独立副本验证拒绝损坏。恢复使用另一份副本，保留原备份供重复校验。备份后提交另一代 PostgreSQL 期望配置并在隔离 FDB 发布生效。

恢复副本到达第一个一致点即暂停回放。审计角色通过独立 Unix socket 的 peer 认证登录，核对期望配置、Outbox 及审计回执在同一快照中的内容。测试核对重启前后快照一致，以及配置提交、写事务、恢复回放和提升实例均被拒绝。旧 Outbox 不能覆盖当前生效代次。源库和原备份均保持完整。[PostgreSQL 17 恢复目标](https://www.postgresql.org/docs/17/runtime-config-wal.html#RUNTIME-CONFIG-WAL-RECOVERY-TARGET) · [恢复控制函数](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-RECOVERY-CONTROL)

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc_control.backup_probe /path/to/fdb
```

测试需要本机缓存的 PostgreSQL 17 镜像与 FDB 7.4.8。结果覆盖基础备份完整性、实际启动、日志范围及生效代次保护。生产 PITR、跨版本迁移、异地恢复和持久只读隔离按其门禁验证。[PostgreSQL 17 备份](https://www.postgresql.org/docs/17/app-pgbasebackup.html) · [PostgreSQL 17 备份核验](https://www.postgresql.org/docs/17/app-pgverifybackup.html)

### 仅正向迁移的时间点恢复

在具备 Podman、缓存 PostgreSQL 17 镜像和 FDB 7.4.8 的开发机执行。

```sh
LD_LIBRARY_PATH="$release" python3.11 -u -m tests.poc_control.pitr_probe "$release"
```

探针使用私有、禁外部网络的 PostgreSQL 容器和隔离 FDB。先核验物理基础备份，随后完成新事务并设立命名恢复点，确认该点所需 WAL 不在基础备份中。恢复点后的模拟迁移将带前导零的文本列转为整数并删除另一条记录，生效策略推进到代次 3。缺归档 WAL 的独立副本无法达到目标。提供实际归档 WAL 后，另一个恢复副本在命名点暂停，复验两个原始文本值和代次 2 的配置与 Outbox。恢复副本拒绝普通写入和显式切换读写模式，旧 Outbox 无法覆盖 FDB 上的生效代次。此用例仍需正式环境的发布级迁移、异地 WAL 持久性和恢复审批验证。[PostgreSQL 17 时间点恢复](https://www.postgresql.org/docs/17/continuous-archiving.html)

## AT‑043 生效策略与纪元派工

```sh
LD_LIBRARY_PATH="$release" python3.11 -u -m tests.poc_control.dispatch_probe "$release" "$etcd_binary"
```

探针使用隔离 PostgreSQL、FDB SSD 实例及 etcd。PostgreSQL 先持久化新的期望策略，再暂停该临时容器以验证读取确实失败。模拟派工仍绑定 FDB 已发布的策略，重复请求只留一条决策。恢复 PostgreSQL 并发布新策略后，先前准备的事务以原生 `1020` 失败。etcd 纪元推进而 FDB 镜像滞后时，旧纪元和新纪元的当前请求均拒绝。缺隔离证据无法更新镜像；镜像更新后旧事务再次以 `1020` 失败，当前纪元才可记录模拟决策。临时移除生效策略对应的持久发布凭证时，既有事务冲突，新请求也会拒绝，且不会新增模拟决策。

隔离证明由夹具提供，派工写入的是测试记录。旧发起端是否能继续发出已接收的硬件命令，须依靠真实 Worker 和物理 fencing 的单独门禁。
