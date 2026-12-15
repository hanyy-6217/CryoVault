# CV-003 read-only device identity

The direct inventory reads the kernel WWID and the unit serial reported by cached SCSI VPD page 0x80. Where the kernel also exposes a decoded serial attribute, both reports must agree. The inventory keeps tape drive and changer roles separate, and distinguishes complete, missing, partial, unavailable, malformed and contradictory serial evidence. A complete reported serial requires consistent evidence on every path in its WWID group. Worker inventory transports the same path evidence through `Discover`. Older workers that omit both serial fields are accepted as missing evidence.

Direct and Worker inventory read each path from one open sysfs device directory. They check the alias and directory identity again before accepting the sample. An alias rebound or a directory replaced at the same SCSI address during the read invalidates the observation. A fresh scan can report the new binding.

To capture live node94 evidence, use the plain inventory command and record WWID, serial status, serial, kernel name and SCSI address for each authorized device.

```sh
go build -o /tmp/cryovaultctl ./cmd/cryovaultctl
/tmp/cryovaultctl inventory
```

Compare independent observations with a known device baseline using `CompareDeviceBinding`. A matching WWID and serial with changed aliases reports path drift, and a prior alias seen on another WWID reports path reassignment. If a current candidate path shares a kernel name or SCSI address with a different device, it reports an identity conflict. The address check covers both tape and changer classes. Incomplete or conflicting identity remains a review item. Hardware I/O still requires the HAL admission checks.

`cryovaultctl device compare < binding.json` compares a reviewed binding against the current local sysfs inventory. Use a baseline captured and checked separately from the live scan. A binding includes `role` (`tape` or `changer`), `wwid`, `unit_serial`, and a `paths` array of `kernel_name` plus `scsi_address` pairs. It outputs a JSON comparison report with the observed identity and added or missing paths.

```sh
go test -race -count=20 ./internal/resource
```

The tests cover sysfs VPD parsing, complete multipath groups, missing evidence, malformed pages, path drift and conflicting device names. Live reboot, FC path-change and stable element-address evidence remain separate AT-001 checks. [Linux SCSI sysfs](https://kernel.googlesource.com/pub/scm/linux/kernel/git/torvalds/linux/%2B/refs/heads/master/drivers/scsi/scsi_sysfs.c)

## C05 · 无 PR 静态绑定与人工移交

`CheckStaticOwner` 只在权威记录确认设备不支持 PR、状态为 `ACTIVE`，且设备角色、WWID、序列号、节点、Worker 会话、FC 发起端集合、incarnation 和所有权 epoch 全部一致时通过。Worker 重启、别名漂移和旧控制面失联按各自的重新取证流程处理。

人工移交先关闭旧命令入口并读取 `FENCING` 状态的权威绑定。用 `StaticHandoffIntent` 把人工操作 ID 和操作者绑定到设备、新旧完整会话及 FC 发起端、目标路径和当前 epoch。旧路径隔离、旧队列排空和人工批准从三个独立可信入口核验。证明缺失、未知、过期、复用到其他操作，或目标盘点无法精确核对时，`PlanStaticHandoff` 不生成下一所有者。租约失效本身不作物理隔离或排空证明。

成功的计划保留完整上次记录，将新所有权 epoch 递增一位，并给出三个证明各自的权威记录及非零修订号和最早截止时间。计划中的新所有者仍为 `FENCING`。权威存储须在证明仍有效时比较并更新旧记录，设备在目标节点另行核实排他性后才可进入后续准入。本地测试采用可信读器夹具。C05、CR4-006 与 AT-054 的真实 FC 隔离和人工移交仍按 [HAL-LLD](../../docs/hal-lld.md) 验收。

```sh
go test -race -count=20 ./internal/resource -run 'Test(NoPRStaticAssignment|ManualNoPRHandoff)'
```

原生并发检查由 S3 workflow 的基础设施套件启动独立 FDB，运行带 `foundationdb` 构建标签的 `TestManualNoPRHandoffFDBRejectsStaleBinding`。它在准备比较更新后变更旧 FC 清单，并分别撤销三类证明，核对 FDB `1020`、同内容重发和旧计划到期后的拒绝。新计划写入时与同操作回执共用一个提交，结果未知可按原 ID 对账，目标命令入口仍关闭。此处使用测试夹具提供的证据来源及持久状态键。实际 FC 隔离、生产权威证据接入与设备命令准入继续按 HAL-LLD 验收。
