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

`InvokeJournaled` 为模拟命令增加持久意图。首次派发前同步本地日志，将操作身份绑定逻辑 Worker、角色、Stop Epoch、命令和时长。成功回执可以重读；RPC 结果丢失时保留 UNKNOWN，同 ID 的重试及替换会话都不会再次下发。日志应由同一部署保管到操作 ID 的复用禁期结束。生产设备确认仍需独立证据。

FDB 依赖和镜像说明见 [原生 FDB 适配器](../safety/fdbmirror/README.md)。生产命令仍需真实设备队列、fencing 及签名授权接入。
