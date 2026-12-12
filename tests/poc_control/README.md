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
