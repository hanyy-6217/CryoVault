# Go 到 C++ Worker 的停止联调

CV‑020 协调器在 etcd 接受停止并冻结 roster 后，同步 FDB 准入镜像，并行请求每个会话关闭入口，再核对排空 ACK 的节点、Worker、会话及 Stop Epoch。RPC 超时、失联或证据不匹配时保留未确认状态。最终 HALTED 由 etcd 比较更新，在 FDB 镜像成功后返回。重试使用同一个命令 ID 和原 roster。只有经过核验的物理隔离可以由相应的独立授权路径记录，模拟器适配器仅接受队列排空证据。

进程联调启用 C++ 模拟器，提供空 sysfs 和临时的私有 Unix socket。正常只读 Worker 保持已有 Discover/Health。下列程序会启动隔离的 etcd、FDB 和两种 Worker，先让一条模拟命令进入，再以短期限发起停止；验证入口关闭、在途工作完成、错误 epoch 或会话拒绝和重复停止收敛。当本次启动的 etcd 在停止受理后真实暂停时，两个 Worker 仍关闭入口，FDB 的旧 RUNNING 镜像无法使新请求建立命令意图。恢复 etcd 后以同一停止 ID 和 roster 登记 ACK，最终在原 Stop Epoch 收敛为 HALTED。测试再用两份绑定同一请求的审批记录推进 epoch，验证镜像滞后期间继续拒绝，并确认新进程只接受新 epoch。已排空的旧进程保持关闭。

AT-040 的独立范围通过 etcd 实际进入 `DRAIN_SCHEDULING`。在 FDB 镜像同步前后，默认准入都拒绝新调度、上传、召回装载和读取、后台写入与销毁，并检查没有新命令意图。模式切换前已受理的 C++ 模拟命令安全结束，重放仅返回存量回执，排空模式与 Stop Epoch 保持。可配置的安全上传属于单独的授权路径，本用例使用默认规则。

```sh
cmake -S worker -B /tmp/cryovault-workers
cmake --build /tmp/cryovault-workers --parallel
export CGO_CFLAGS="-I/path/to/client-sdk/usr/include"
export CGO_LDFLAGS="-L/path/to/fdb"
export LD_LIBRARY_PATH=/path/to/fdb
go test -race -tags foundationdb -c -o /tmp/cryovault-worker-stop.test ./internal/workerclient
python3.11 -m tests.poc_safety.run_go_mirror /path/to/fdb /path/to/etcd \
    /tmp/cryovault-worker-stop.test --worker-bin /tmp/cryovault-workers
```

`InvokeJournaled` 为模拟命令增加持久意图。首次派发前同步本地日志，将操作身份绑定逻辑 Worker、角色、Stop Epoch、命令和时长。成功回执可以重读；RPC 结果丢失时保留 UNKNOWN，同 ID 的重试及替换会话都不会再次下发。日志应由同一部署保管到操作 ID 的复用禁期结束。准入核对 etcd、FDB 和会话登记后，还会在建立新意图前读取实际 Worker 的身份、纪元和入口状态。Worker 接收命令时再次核对。生产设备确认仍需独立证据。

FDB 依赖和镜像说明见 [原生 FDB 适配器](../safety/fdbmirror/README.md)。生产命令仍需真实设备队列、fencing 及签名授权接入。

## AT‑046 旧站点仍在线

上述联调同时启动两套隔离的 etcd/FDB。源站先完成真实的双签名模拟恢复。目标载入源站的 FDB 准入状态与结果凭据，以及 etcd 的历史审批和结果记录；目标自身以新 incarnation 进入 `RECOVERY_READONLY`。旧镜像滞后和同步期间均验证旧 incarnation、旧 epoch 和当前只读纪元的派工拒绝。重放仍有效的旧签名请求，以及直接使用旧站点仍可读的成功回执，均无法推进新权威状态。

源站保留 `RUNNING` 且仍返回原恢复回执。实际 C++ 模拟 Worker 在旧站点状态未变时关闭队列入口，使后续请求在写入本地意图前失败。两站各自检查日志中零新增意图。启动新 incarnation 的引导与物理隔离均由夹具模拟。生产故障域、旧站点硬件隔离及完整跨站快照恢复须按对应门禁复验。
