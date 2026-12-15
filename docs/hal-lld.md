# HAL-LLD 草案 · 设备绑定、所有权与安全停止

适用 [v6.2.1 研发基线](architecture-review-v6.2.1.md)与核心引擎验收规范。关联 CV-003、CV-004、CV-005、CV-016、CV-018、CV-020。目前已具备只读发现和单发起端 PR 验证。写会话、抢占、格式化与故障恢复按各自门禁实施。

## 设备与进程边界

C++ Changer Worker 持有机械手会话，Tape Worker 持有驱动器与 LTFS 会话。每个角色独立进程、Unix socket 和权限。Go 调度器协调指令，机械手搬带与驱动读写分别受各自拥有权约束。当前 `Discover` 描述内核路径、SCSI 地址、型号、固件及 WWID，属于盘点证据。同一角色内按 WWID 合并别名，缺失或冲突的身份不能用于自动选择写设备。

设备稳定身份记录至少包含设备类型、厂商、序列号、WWID 及允许的 FC 发起端。Changer 的逻辑库和 Data Transfer Element 绑定须以实际序列号、LUN 和带库查询结果核对，禁止根据 `/dev/sgN` 序号推断。自动匹配失败时登记人工核对结果。换 HBA、变更 zoning 或更换驱动触发重新盘点及授权审查。

### IBM 3573 驱动元素只读核对

在仓库根目录分别对两条已审核的路径执行工具。传入的 WWID 来自已核对的设备基线。工具只读取驱动与机械手的 sysfs 身份，并在机械手发出带 DVCID 的只读 READ ELEMENT STATUS。输出是真实 SCSI 元素地址，`mtx` 展示的驱动编号仅用于界面定位。元素序列号与型号须匹配驱动的 Linux VPD 与 sysfs，缺失、冲突、截断、设备异常或身份变化时拒绝提供绑定。

```sh
python3 -m tests.hardware.drive_element /dev/sg6 "$changer_wwid" /dev/sg5 "$drive_wwid"
python3 -m tests.hardware.drive_element /dev/sg10 "$changer_wwid" /dev/sg9 "$drive_wwid"
python3 -m unittest -v tests.hardware.test_drive_element
```

当前解析器覆盖 IBM 3573 本轮验证的无卷标签 ASCII 描述符。将两路的机械手身份、驱动身份及地址逐项比较，再将结果纳入人工审核的绑定。 [IBM TS3100/TS3200 SCSI 参考](https://www.ibm.com/support/pages/system/files/support/ssg/ssgdocs.nsf/0/8fbcc06556e509b28525718d0060ed17/%24FILE/a77sr1ct.pdf#page=76)

### IBM 3573 卷位只读盘点

用已审核的机械手 WWID 采集卷位。工具在同一次 READ ELEMENT STATUS 响应中核对运输、存储、进出库和驱动元素，采集前后校验路径、设备号、WWID 和 VPD 序列号。输出使用物理元素地址。`elements` 保留占用和异常证据。[IBM 3573 SCSI 参考](https://www.ibm.com/support/pages/system/files/support/ssg/ssgdocs.nsf/0/8fbcc06556e509b28525718d0060ed17/%24FILE/a77sr1ct.pdf#page=68)

```sh
cryovaultctl inventory > device-inventory.json
python3.11 -m tests.hardware.volume_inventory /dev/sg6 "$changer_wwid" > volume-path-a.json
python3.11 -m tests.hardware.volume_inventory /dev/sg10 "$changer_wwid" > volume-path-b.json
jq -n --slurpfile device device-inventory.json --slurpfile path_a volume-path-a.json \
  --slurpfile path_b volume-path-b.json --slurpfile bindings reviewed-volume-bindings.json \
  '{inventory: $device[0], element_snapshots: [$path_a[0], $path_b[0]], bindings: $bindings[0]}' |
  cryovaultctl topology reconcile
```

`reviewed-volume-bindings.json` 是经审核的 `VolumeBinding` 数组。盘点时为所涉带库在设备清单中的每条路径采集一次。对账会核对路径、WWID 和序列号，比较全部物理元素，并用设备清单核对驱动元素的型号及序列号。对账自行推导条码可读且无异常的卷位。如果盘点同时带有 `observed` 列表，还会核对该列表与推导结果的一致性。关键条码未确认时，检查元素层的占用和设备异常。现有人工卷位对账仍可使用顶层 `observed` 输入。

盘点与对账均为只读。 只读工具打开并核对最初观测的字符设备节点，再使用继承的描述符路径发出查询。查询后重新核对设备节点、sysfs 目录及稳定身份，变化时拒绝采用本次输出。IBM 3573 探针要求一次完整响应，发现截断、异常页结构、重复物理地址或重复条码时拒绝出具卷位报告。元素快照的一致性只是诊断证据。调度入口须按操作边界重新采集，并核对当时的设备拥有权与卷身份。


## 所有权与命令结果

1. 取得逻辑租约后核对设备、卷 UUID、代次、拥有权 epoch 和 Stop Epoch。支持 PR 的设备先通过目标硬件对 type 03h 及在途命令行为的验证。前任命令未被可靠隔离、保留状态未知或设备身份失配时禁止授予写会话。
2. 不支持 PR 的设备默认静态绑定到一个节点。迁移须凭旧 FC 访问路径被隔离、旧命令已排空的证据，由人工确认并记录新旧设备身份和拥有权 epoch。向新节点发令前重新验证排他能力。
3. 控制操作使用稳定 `operation_id`、不可变请求指纹和拥有权 epoch。先登记意图，再下发命令，按实际设备及介质取证登记结果。同 ID 不同输入拒绝。同 ID 已完成时返回持久结果；结果未知按原 ID 查询卷与设备，禁止将超时当作未执行。
4. 停止时关闭派工及设备队列入口。读占用与格式化互斥按 [CR4-001 DB-LLD](db-lld-cr4-001.md#42-在途召回纳入-volume-guard-排空)处理。已在途任务完成、正常中止或可靠隔离后才释放设备资源。正常关闭采用经过验证的 LTFS 卸载及索引同步；禁止用强退或进程退出作为索引已持久化的凭据。
5. TapeAlert 记录实际告警项、设备及卷身份、观测时间和处置结果。经授权在指定测试卷上执行单次例外时，记录实测环境与原告警。例外不改变生产默认行为及真机验收条件。

Worker 在途崩溃后，按原操作 ID 保留 UNKNOWN，在冻结名册中保留原进程会话。新进程使用独立会话，沿用操作日志并阻止原命令重发。原会话证据缺失期间保持 HALT_IMMEDIATE。恢复须核对真实设备状态、介质证据和原队列隔离，才能推进停止及占用释放。[node94 进程中断证据](development/evidence/node94-worker-crash-42245b2-20261213.json)

在空载驱动上，可用只读响应页采集设备告警。先核对驱动的 WWID 与当前 SCSI 通用路径，再执行以下命令。返回值中的时间、地址、WWID 和告警码可纳入验收记录。缺失、截断及身份变化均拒绝输出成功结果。工具只采集驱动告警；带卷身份由独立的库位盘点和挂载证据关联。

```sh
python3 tests/hardware/tapealert_response.py /dev/sgN naa.DRIVE_WWID
python3 tests/hardware/tapealert_response.py /dev/sgN naa.DRIVE_WWID --environment
python3 tests/hardware/tapealert_response.py /dev/sgN naa.DRIVE_WWID --environment --format prometheus
python3 -m unittest -v tests.hardware.test_tapealert_response
```

LTO‑9 的 `--environment` 在同一次采集中追加读取 `0Dh/01h`，分别报告 deck 温度、按参数编号区分的组件温度和 deck 相对湿度。每次只读命令后重新检查 SCSI 路径和 WWID。设备未报告的当前读数显示为 `null`，已知参数损坏、读页失败或路径改变时整次采集失败。环境采样用于健康诊断，正常派工仍使用独立的硬件准入与隔离证据。[IBM LTO 环境报告页及编码](https://www.ibm.com/support/pages/system/files/inline-files/%5BAPPROVED%5D%20LTO%20SCSI%20Reference%20GA32-0928-06.pdf#page=295)

[IBM LTO TapeAlert Response 日志页](https://www.ibm.com/support/pages/system/files/inline-files/%5BAPPROVED%5D%20LTO%20SCSI%20Reference%20GA32-0928-06.pdf#page=318) · [IBM 告警码](https://www.ibm.com/docs/en/ts4300-tape-library?topic=flags-tapealert-supported-by-drive)

## LTFS 持久化与结果未知

候选签发条件为实际卷身份、当前设备 epoch、写入校验及已验证的 LTFS 同步完成，凭据内容按 [DB-LLD §4.3](db-lld-cr4-001.md#43-封存须绑定当前-attempt-的实际介质结果)保留。node94 的 IBM LTFS LE 试验以 `leadm tape sync`、平滑卸载和独立工作目录重挂回读取得正常路径证据。恢复断电后的脏卷、未知同步及不同介质版本须单独验证后再确定可依赖的原语。

格式化结果未知时保持排他：目标卷标记、索引和代次确认成功才补交；能证明原操作未执行时，重新核对有效引用、占用、恢复路径与权限后签发新许可；其他情况隔离。未通过 CR4-001～003 的适用门禁和 CR4-006 详设审查，不进入正式格式化编码。

| 结果未知时的介质证据 | 下一事务与派工边界 |
| --- | --- |
| 目标条码、预期新 UUID/代次及与原操作绑定的格式化证明一致 | 按原操作 ID 比较提交新代次与结果事件，核对 FDB 仍持有同一 `LOCKED_FOR_FORMAT` 许可。重复回执返回持久结果。 |
| 可靠设备日志与原卷身份共同证明原命令未生效 | 保留排他，复核恢复路径、有效引用、排空、目标身份与当前设备 epoch。以新的受控尝试登记旧操作结果和新许可链，之后才可重派。 |
| 脏卷、结果缺失、旧命令未隔离、无法关联操作 ID 或读到其他卷 | 转隔离状态，保留原卷身份与完成证据。停止自动派工，进入只读取证流程。 |

## 验收要求

CV-003 核对多路径、设备发现和更换路径后的稳定身份。CV-004 验证角色分离、控制请求去重、取消与结果未知。POC-1 分别保存单发起端生命周期和多发起端抢占证据，覆盖旧发起端仍可发命令。POC-2 保存明示同步、卸载和重挂证据，另注入同步前后断电验证。测试介质、真机窗口和预期设备身份须事前明确。
