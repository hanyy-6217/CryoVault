# CV‑020 · FoundationDB 安全准入镜像

此适配器使用 FoundationDB 7.4.8 的原生 Go 客户端和安全准入键。绑定配置中的 cluster ID，命令准入正常读取 FDB，再核对 etcd 当前权威状态。拷贝中断、旧写入和新 incarnation 均不能把镜像退回更早或宽松的状态。通用镜像同步只接受 Stop 状态。受控恢复通过独立的 `ReconcileRecovery`，将有效 etcd 凭证的摘要和下一 epoch 的 RUNNING 在同一个事务中写入，并复核权威状态。初始 RUNNING 由部署时引导。

普通 Go 构建不依赖 FDB 原生客户端。使用官方 Linux 客户端包中的头文件和库构建原生适配器。以下命令假设已有验证过的 FDB 服务端、客户端发布目录和 etcd 二进制。

```sh
export CGO_CFLAGS="-I/path/to/client-root/usr/include"
export CGO_LDFLAGS="-L/path/to/fdb"
export LD_LIBRARY_PATH=/path/to/fdb
go test -race -tags foundationdb -c -o /tmp/cryovault-mirror.test ./internal/safety/fdbmirror
python3.11 -m tests.poc_safety.run_go_mirror /path/to/fdb /path/to/etcd /tmp/cryovault-mirror.test
```

集成测试启动隔离的回环 etcd 和 FDB，使用真实事务验证镜像滞后拒绝、新旧写入冲突、重复同步和凭证复用。生产 Worker 命令边界、审批主体认证与设备证据仍按 [C07](../../../docs/contracts/C07-cluster-emergency-stop.md) 验收。[FoundationDB 7.4.8 发布](https://github.com/apple/foundationdb/releases/tag/7.4.8)
