# CV-004 C++ Worker 基础进程

`cryo-tape-worker` 与 `cryo-changer-worker` 使用独立进程及各自的私有 Unix socket。默认模式支持指定角色的 `Discover` 和 `Health` RPC，并读取 Linux sysfs。`SimulateCommand` 和 `Drain` 在默认模式下返回 `UNIMPLEMENTED`。设备所有权、磁带 I/O、机械臂命令和 LTFS 操作留待 HAL 详细设计与对应门禁。

构建需要 C++17、CMake、gRPC 和 Protobuf 的 C++ 开发库及代码生成器。CTest 还需要 Python 3。

```sh
cmake -S worker -B /tmp/cryovault-workers
cmake --build /tmp/cryovault-workers --parallel
ctest --test-dir /tmp/cryovault-workers --output-on-failure
```

将 Go CLI 构建为二进制后，可用
`cryovaultctl inventory --tape-socket /private/tape.sock --changer-socket /private/changer.sock`
查询两个 Worker。两条路径都必须可用，缺少一个角色时报错。读取缓存 SCSI VPD 0x80 与可用的独立序列号属性，将每条路径的证据状态传入 Go 多路径校验。旧 Worker 缺少序列号字段时按证据缺失归档。每条路径的属性均从已打开的 sysfs 设备目录读取。内核别名重绑或同地址的目录换代会使盘点请求返回 `UNAVAILABLE`。下一次扫描重新读取当前绑定。为 CTest 传入 `-DCRYOVAULT_GO_CTL=/path/to/cryovaultctl` 可验证 Go 到 C++ 的 RPC 路径。测试在读取属性期间切换别名或替换同地址目录，检查失败不返回 JSON 盘点，并验证新扫描读到更新后的 WWID。

更新 API 后使用 `protoc-gen-go v1.36.12`、`protoc-gen-go-grpc v1.5.1` 更新 Go 存根：

```sh
protoc -I api/proto --go_out=. --go_opt=module=cryovault \
  --go-grpc_out=. --go-grpc_opt=module=cryovault api/proto/worker_inventory.proto
```

以当前用户拥有且仅当前用户可访问的目录作为 socket 目录。正常的 SIGINT 或 SIGTERM 停止 gRPC 服务，CTest 验证一个 Worker 停止时另一个仍能查询。socket 已存在时启动拒绝覆盖，请先确认原进程和 socket 归属。测试使用合成 sysfs，真机侧的权限、轴向接管与设备 fencing 另行验收。

## CV-020 命令门控模拟

在隔离试验显式指定 Worker 身份及启动 fence。

```sh
cryo-tape-worker --socket /private/tape.sock --sysfs /path/to/fixture \
  --simulator --node node94 --worker tape --incarnation test-incarnation --epoch 9
```

- `Health` 返回进程会话、fence、入口状态与在途计数。每次启动生成新的进程会话，旧会话请求会被拒绝。
- `SimulateCommand` 核对节点、Worker、会话及 fence。单进程同一时间只允许一个模拟命令，持续时间为 1～2,000 毫秒。已进入模拟执行的命令走到完成边界再释放在途计数。 Go 在写入新意图前核验相同的时长与操作 ID 字符范围，拒绝无效请求且不改变队列。已存在的原意图仍以操作日志对账；已派发命令丢失 RPC 应答时保持 UNKNOWN。
- `Drain` 要求匹配的 Worker 会话和高于启动值的 Stop Epoch。它先关闭本地命令入口，再等待在途计数归零。完成后返回匹配会话、Stop Epoch 和排空证据。同一 Stop Epoch 可重查，过期身份或 Stop Epoch 被拒绝。已受理的 Drain 即使丢失应答或等待超时，也保持入口关闭。模拟 Worker 无恢复入口的 RPC。

跨进程或未送达 RPC 的情况仍由控制面按权威 Stop Epoch 隔离，并等待相应会话的证据。CTest 在两个 Worker 上验证拒绝默认命令、会话变化、排空超时、丢应答与新旧 Stop Epoch。模拟 RPC 只执行有界延迟和进程内状态更新，使用的 sysfs 仍是只读盘点路径。
