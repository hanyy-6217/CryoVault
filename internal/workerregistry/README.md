# CV-004/CV-020 · 本地 Worker 名册

在受信任的本地部署配置中登记每个成员的角色、节点 ID、Worker ID、进程会话和绝对 Unix socket 路径。进程会话来自受控启动和登记，配置必须包含该停止范围的全部成员。普通只读 Worker 使用现有 Discover/Health 接口。当前可核验排空的本地传输是独立 C++ Worker 的命令队列模拟接口。

用 `workerregistry.New` 固定完整配置，再用 `Resolve` 对照当前权威 incarnation 和 epoch。查询上限为 64 个成员和 8 路并发，每成员最多 2 秒、全轮最多 5 秒。名册按节点与 Worker ID 稳定排序。重复逻辑身份、重复 socket、缺失进程、角色或已登记会话不符、过期 epoch 和探测时替换 socket 均阻止取得可用名册。完整快照提供 `Roster()` 和 `Endpoints()`，可交给 `workerclient.Coordinator`。使用结束后调用 `Close()`。

不完整快照的 `Observations()` 保留每个已配置成员及失败原因。成员离线时保留其既有权威范围，重新登记必须由受信任的管理路径处理。当前已接受的停止操作依照自身持久名册重试。连接中断与本地探测失败不构成队列排空或物理隔离证据。

配置使用无符号链接的规范路径，直接父目录和 socket 必须由当前 UID 持有且为私有。健康检查前后核对目录和 socket 的文件身份，排空确认再次核对连接目标、进程会话和停止 epoch。该证据依赖当前 UID 与其受控部署路径的信任边界。跨节点发现、mTLS 和物理命令隔离另按其门禁接入。

```sh
go test -race -count=20 ./internal/workerregistry
CRYOVAULT_TEST_WORKER_BIN=/path/to/built/workers go test -race \
  -run '^TestRealCPPWorkersWithConfiguredRegistry$' -count=10 ./internal/workerregistry
```

第二项启动真实的 Tape 和 Changer Worker 进程，使用独立的私有 socket 与空 sysfs。它核对两个活动会话、退出造成的成员缺失，以及同一路径重启后的新会话拒绝。
