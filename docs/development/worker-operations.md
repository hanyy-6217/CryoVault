# 只读 Worker 运维手册

适用于 v1.1 的开发安装和只读诊断。设备接管、LTFS 写入、正式数据库迁移和恢复由各自验收门禁管理。

## 设备与已验证环境

| 组合 | 已验证证据 | 待验收 |
| --- | --- | --- |
| node94 与 Rocky 9 开发包 | 本地 ABI 预检、私有临时安装根测试、轮换和回滚 | 生产安装、服务滚动升级及断电耐久 |
| node94 IBM 3573 与 LTO‑9 | 两条路径直接盘点、序列号与 WWID 归并、物理元素地址、只读 PR IN、空载健康读取 | 主机重启、FC 切换、多发起端物理隔离及长时间介质负载 |
| TS4300、LTO‑8 及其它目标组合 | v1.1 的计划验收范围 | 型号、固件、驱动、路径切换与读写实测 |

设备路径由现场盘点确定，WWID、序列号与实际机械手元素地址来自独立审核的设备基线。保留测试版本、驱动和机械手身份、路径、证据时间及结果。当前证据见 [验收台账](ACCEPTANCE.md)、[IBM 3573 只读核对](../hal-lld.md#ibm-3573-驱动元素只读核对)与[开发包 ABI 清单](evidence/rocky9-worker-direct-elf-dependencies.json)。

## 发布、回滚与状态核对

1. 在带有目标 Linux ABI 的可信环境验证包清单和依赖，使用独立目录完成两个 Worker 的私有 socket 冒烟。预检失败时保留详细错误，并检查目标机架构、动态库及包摘要。
2. 将已核验的包登记到私有安装根。记录本次操作者、授权变更 ID、选中版本、目标版本、结果及 UTC 时间。切换和回滚均使用已核对的 `--expect-current`，读取 `status` 确认实际选择。
3. 选择变更仅影响之后按该版本启动的进程。运行进程由各自维护边界处理。只读开发验证通过两个私有 socket 的设备盘点确认角色和身份。操作及诊断命令见[开发安装](../../scripts/release/README.md#预检分批安装和回滚)和[Worker](../../worker/README.md)。
4. 结果未知时先核对 `status`，再对照运行进程和 socket。已看到目标版本时按开发安装手册以当前目标为期望值重试，完成目录同步。选中包异常时保留其清单、当前指针及独立证据，并使用已预检的回滚版本。数据库迁移恢复与软件版本切换分别验收，见 [v1.1 §12.4](../../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-49)。

## 只读故障取证

| 观测 | 处理 |
| --- | --- |
| 一类 Worker 缺失、socket 不可访问或发现多份身份 | 收集两边进程和发现结果，核对角色、路径与权威名册。诊断失败时保留未知状态。 |
| WWID、序列号或实际元素地址不匹配 | 暂停相关设备的自动派工，保留冲突记录；按已审核基线重新取证。 |
| TapeAlert 持续或两路采样互相矛盾 | 保留每条路径的原始代码、时间和身份。按 HAL 核对告警，再决定是否恢复，清洗任务按调度准入执行。 |
| `HALT_IMMEDIATE` 仍缺 Worker 回执 | 按原停止 ID 核对冻结名册与回执，保留独立物理隔离证据。恢复审批按 C07。 |

证据命令见[设备基线核对](../../internal/resource/README.md)、[TapeAlert](../hal-lld.md#所有权与命令结果)及[停止凭证](HANDOVER.md#核对停止凭证)。操作记录中保留权限主体和变更结果，证书私钥和登录凭据由授权环境单独管理。

## 磁带驱动健康监控

按 WWID 为每个驱动选择一条当前有效的设备路径。只读采集通过后，`--format prometheus` 输出 64 位 TapeAlert 状态、采样时间和可用传感器读数。没有报告的温湿度采样省略对应时间序列，真实零值保留。双路径指向同一 WWID 时共用一个发布目标。

```sh
scratch=$(mktemp "$textfile_dir/.cryo-tape.XXXXXXXX") || exit 1
if python3 tests/hardware/tapealert_response.py "$drive_path" "$drive_wwid" --environment --format prometheus > "$scratch"; then
  mv -f -- "$scratch" "$textfile_dir/cryo-tape-${drive_wwid}.prom"
else
  rm -f -- "$scratch"
  exit 1
fi
```

通过 `cryovault_tape_alert_active{code="23h"}` 监视驱动湿度告警。采集失败时，可用 `cryovault_tape_health_observed_timestamp_seconds` 与采样周期核对旧文件。指标为健康诊断输入，设备命令准入仍依赖实际隔离与卷证据。

## 停止状态监控

`cryovaultctl safety status --format prometheus` 使用状态 JSON 命令的同一个只读 etcd 查询，保留现有 TLS 与证书参数。停止超过运维允许的等待时间时，告警应保留原 Stop ID 并进入只读对账。使用 `--stop-id` 读取冻结名册时，输出的各类会话计数互斥。仅查询登记名册时，输出 `registry` 或 `uninitialized_registry`，该观测没有逐会话回执指标。所有指标只带固定的模式、来源或证据类别标签。故障诊断中需要具体身份时使用默认 JSON 输出。

```sh
cryovaultctl safety status --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" \
  --stop-id "$stop_id" --ca "$etcd_ca" --cert "$operator_cert" --key "$operator_key" \
  --format prometheus
```

| 观测 | 告警处理 |
| --- | --- |
| `cryovault_safety_mode{mode="HALT_IMMEDIATE"}` 为 1，且 `cryovault_safety_stop_sessions{evidence="pending"}` 大于 0 | 以维护窗口记录的允许等待时间评估，查看冻结名册、缺失回执及独立物理证据。 |
| 停止中但 `cryovault_safety_session_scope{source="frozen_stop"}` 缺失 | 使用本次权威 Stop ID 查询，补齐范围证据。 |
| `cryovault_safety_observed_timestamp_seconds` 缺失或老于允许采样间隔 | 检查采集进程、etcd 连通性及 TLS 身份。查询失败不会输出新样本。 |

批量采集可把成功输出先写入相同目录中的临时文件，再原子重命名为 `.prom`。查询失败时保留旧文件的采样时间，便于发现陈旧状态。指标只说明权威停止模式和已持久的回执。物理隔离失败计数需要独立的 HAL 事件来源。 [Prometheus Node Exporter textfile collector](https://github.com/prometheus/node_exporter#textfile-collector)

```sh
go build -o /tmp/cryovaultctl ./cmd/cryovaultctl
python3 -u -m tests.poc_safety.observe_metrics /tmp/cryovaultctl "$etcd_binary"
```

### 跨主机时间取证

跨节点 TLS、凭据有效期及时间型验收记录采样时读 `timedatectl show -p NTPSynchronized`、`chronyc tracking` 与 `chronyc activity`。如果 chronyd 自报本地参考、无来源，记录该状态及相对差值。可将 SSH 返回的目标实时时钟夹在同一次调用前后的本机观测之间，报告时差上下界。单机故障时长使用同一个单调时钟。已有节点提供 NTP 服务时，将同步源配置及其依赖方列入维护窗口评审。

### 只读 etcd 角色

启用 etcd RBAC 后，`safety status --token-file PATH` 使用授权服务签发的短期网关 token。凭据由操作者或受控采集进程放入 Linux 私有常规文件，可使用 `0600`。文件只含 token 和可选行尾。命令仅通过受信 HTTPS 向配置端点的事务入口传输 token。客户端证书选项仍可按网关部署要求使用，角色权限由 etcd 单独校验。不要将 token 放入参数、日志、报告或指标。

```sh
cryovaultctl safety status --endpoint "$etcd_endpoint" --cluster "$cryovault_cluster" \
  --ca "$etcd_ca" --token-file "$etcd_token_file" --format prometheus
```

运维账号按职责授予相应安全集群前缀的只读权限。验收样本覆盖一个集群前缀的读取权限、相似集群名称的越权拒绝、对自己集群写入的拒绝及撤销角色后无法读取。诊断凭据不可作控制面写入或审批许可。集成命令需 `openssl` 和隔离 etcd 3.6。

```sh
go build -o /tmp/cryovaultctl ./cmd/cryovaultctl
python3 -u -m tests.poc_safety.observe_rbac /tmp/cryovaultctl "$etcd_binary"
```

[etcd v3.6 网关认证](https://etcd.io/docs/v3.6/dev-guide/api_grpc_gateway/#authentication)
