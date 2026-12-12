# CV-004 C++ Worker 基础进程

`cryo-tape-worker` 与 `cryo-changer-worker` 使用独立进程及各自的私有 Unix socket。两者只导出确定角色的 `Discover` 和 `Health` RPC，并读取 Linux sysfs。设备所有权、磁带 I/O、机械臂命令和 LTFS 操作留待 HAL 详细设计与对应门禁。

构建需要 C++17、CMake、gRPC 和 Protobuf 的 C++ 开发库及代码生成器。CTest 还需要 Python 3。

```sh
cmake -S worker -B /tmp/cryovault-workers
cmake --build /tmp/cryovault-workers --parallel
ctest --test-dir /tmp/cryovault-workers --output-on-failure
```

将 Go CLI 构建为二进制后，可用
`cryovaultctl inventory --tape-socket /private/tape.sock --changer-socket /private/changer.sock`
查询两个 Worker。两条路径都必须可用，缺少一个角色时报错。为 CTest 传入 `-DCRYOVAULT_GO_CTL=/path/to/cryovaultctl` 可验证 Go 到 C++ 的 RPC 路径。

更新 API 后使用 `protoc-gen-go v1.36.12`、`protoc-gen-go-grpc v1.5.1` 更新 Go 存根：

```sh
protoc -I api/proto --go_out=. --go_opt=module=cryovault \
  --go-grpc_out=. --go-grpc_opt=module=cryovault api/proto/worker_inventory.proto
```

以当前用户拥有且仅当前用户可访问的目录作为 socket 目录。正常的 SIGINT 或 SIGTERM 停止 gRPC 服务，CTest 验证一个 Worker 停止时另一个仍能查询。socket 已存在时启动拒绝覆盖，请先确认原进程和 socket 归属。测试使用合成 sysfs，真机侧的权限、轴向接管与设备 fencing 另行验收。
