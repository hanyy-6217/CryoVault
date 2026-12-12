# CV-006 · 配置发布与协调一致性 PoC

此探针使用临时单节点 PostgreSQL 17、单进程 FDB 和单节点 etcd。在 PostgreSQL 持久化配置版本与 Outbox，在 FDB 发布生效快照和操作凭证。etcd 保存协调 owner，FDB 只镜像经核对的 epoch 与 etcd revision。三者采用 v1.1 §4.3/4.4 的权威划分。

- PostgreSQL 用真实唯一约束冲突中断 Outbox 写入，验证期望代次、配置记录及 Outbox 原子回滚。
- FDB 用取消和预先构建的冲突事务复现发布前中断、发布后丢应答、重复提交及迟到旧代次。重复发布通过稳定操作 ID、版本和内容摘要匹配持久凭证，且不能令生效版本回退。
- etcd 用真实 ModRevision 比较拒绝旧提交，并以线性化读取核对丢应答场景中的 owner。未获得模拟的前任隔离证据时保持 FDB 准入镜像缺失或不一致。稳定证据匹配后才允许记录新镜像。

## 复现

在已有 Python 3.11 与 FoundationDB 7.4.8 客户端绑定的隔离研发机准备 FDB 发布二进制目录。使用本机已安装的 Podman 和已缓存的 `docker.io/library/postgres:17` 镜像，并获取经发布校验值验证的 Linux etcd 二进制。PostgreSQL 使用临时无网络容器，FDB 与 etcd 只绑定临时的回环端口。释放时仅停止本次探针启动的服务。 [etcd 3.6.17 发布](https://github.com/etcd-io/etcd/releases/tag/v3.6.17) · [etcd v3 JSON API](https://etcd.io/docs/v3.6/dev-guide/api_grpc_gateway/) · [FoundationDB 7.4.8 发布](https://github.com/apple/foundationdb/releases/tag/7.4.8)

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc_control.activation_probe /path/to/fdb /path/to/etcd
```

本次实测 PostgreSQL 17.12、FoundationDB 7.4.8、etcd 3.6.17。数据库提交、事务冲突与 CAS 使用真实服务，应答丢失和设备隔离为可控模拟。观察一致性只用于验收，实际危险命令仍需正式授权、设备隔离和命令级准入。Patroni 严格同步、真实故障注入、三级容量与三节点 HA 按 AT-004 / AT-052 执行。

## PostgreSQL 17 原生同步复制

`replication_probe` 在同一个无外部网络的临时容器内启动 PostgreSQL 17 主实例和基于 `pg_basebackup` 的备实例。主实例启用 `FIRST 1`，客户端事务要求 `remote_apply`。停止备实例后，验证没有活动备库、写入会话在 `SyncRep` 等待且客户端请求尚未完成。重新启动备实例后，等待同步状态并验证首个事务获得确认。通过稳定操作 ID 重跑，在主实例和仍处于 recovery 的备实例上均只读到一条原始记录及一条 Outbox 事件。

```sh
python3.11 -u -m tests.poc_control.replication_probe
```

测试只停止本次的备库。验证 PostgreSQL 17.12 的复制确认行为，应用不把未确认的请求视作失败或成功。Patroni 的选主、DCS 和严格同步自动维持需要独立验证，多物理节点断电和接管仍由正式 AT-004 验收。 [PostgreSQL 17 同步复制设置](https://www.postgresql.org/docs/17/runtime-config-replication.html#RUNTIME-CONFIG-REPLICATION-PRIMARY) · [Patroni 严格同步](https://patroni.readthedocs.io/en/latest/replication_modes.html)

## Patroni 严格同步

`patroni_probe` 在另一个无外部网络的容器中使用真实 etcd3 DCS、两个 Patroni 进程和两套 PostgreSQL 数据目录。启用 `synchronous_mode`、`synchronous_mode_strict` 和单同步副本。终止本轮备库的 Patroni 进程并停止其数据库后，等待主库 Patroni 将同步候选配置为 `*`，跨多个 HA 周期确认仍无候选且写入在 `SyncRep` 等待。备实例重新加入并达到同步后，由原请求获得确认。稳定操作 ID 重试后，主备均可见一条收据和对应 Outbox 事件。

```sh
podman build --pull=never --network=host -t localhost/cryovault-patroni-poc:pg17 \
  -f tests/poc_control/Containerfile.patroni tests/poc_control
python3.11 -u -m tests.poc_control.patroni_probe /path/to/etcd
```

镜像构建需要访问基镜像的 Debian / PGDG 软件包仓库。运行阶段不使用宿主网络，只启动本次无外部网络的测试节点。实测版本为 PostgreSQL 17.12、Patroni 4.1.5、etcd 3.6.17。该场景覆盖 Patroni 对备库丢失后严格同步的维持及恢复，主库失效、提升接管、DCS 仲裁故障与多物理节点拓扑仍按 AT-004 另行验证。
