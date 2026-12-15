# 磁带出入库模拟 CLI 与格式化预检

适用 v1.1 §11、§12、§13.1 及 CV-012、CV-017、CV-018。CLI 只接入本地模拟状态，读取与现有卷位对账相同的设备身份和元素盘点格式。实体装载、搬运、出库及格式化由相应门禁和授权单独准入。

## 模拟出入库

~~~sh
go build -o /path/to/cryovaultctl ./cmd/cryovaultctl
cryovaultctl tape simulate-init --simulator /path/to/new-sim < cmd/cryovaultctl/testdata/tape-simulator.json
cryovaultctl tape import --simulator /path/to/new-sim --check < import.json
cryovaultctl tape import --simulator /path/to/new-sim --simulate-interruption after-move < import.json
cryovaultctl tape status --simulator /path/to/new-sim --id import-1
cryovaultctl tape reconcile --simulator /path/to/new-sim --id import-1
cryovaultctl tape export --simulator /path/to/new-sim < export.json
~~~

入库请求如下。出库用新 ID，源改为 storage 10，目标在同一库用 import_export 21。

~~~json
{
  "id": "import-1",
  "actor": "qa",
  "barcode": "TEST001",
  "pool": "archive",
  "source": {"library_wwid": "sim-library", "kind": "import_export", "address": 20},
  "target": {"library_wwid": "sim-library", "kind": "storage", "address": 10}
}
~~~

- **预检。** 使用完整、多路径一致的卷位证据。源必须条码匹配且可访问，目标必须明确为空且无既有绑定。池必须已配置。出库要求源是该池登记的库内卷，活动任务数明确为零，每个受影响有效版本在目标卷离线后仍有足够的已验证在线独立故障域。不同策略所允许的离线副本在真实接入前联审。
- **意图与搬运。** 先以 ID、类型、操作者、条码、池和端点持久化 UNKNOWN，再修改模拟盘点。未决搬运完成对账前挡住新请求。同 ID 同请求返回原结果，同 ID 不同请求冲突。模拟盘点和搬运回执在一次文件替换中提交。
- **落位与登记。** 以持久搬运回执及当前双路径盘点证明源空、目标条码一致，才登记新池位置。条码不符保留 UNKNOWN 和占用。若模拟搬运未发生，原盘点位置、原修订号和无回执共同证明未发生，可记录失败并关闭原 ID。真机中的原位置不能单独证明未执行，仍需独立设备与队列证据。出库成功表示落到指定进出库槽，池身份保留。
- **恢复。** 每个测试场景使用独立目录。模拟状态置于本地可信 Linux 文件系统。初始化通过原子重命名一次发布完整目录，已有目录保留。操作锁定实际打开的目录及旧版兼容锁文件，并以该目录描述符读取和发布状态。目录或锁文件身份变化时退出，接手进程按原 ID 核对持久搬运结果。运维时保留状态及锁文件，尤其在新旧工具混用时。每个操作结果标记为 simulated。

## 格式化详细设计与只读命令

运行 `cryovaultctl tape format-preflight --simulator DIR < format.json` 时，按条码读取测试夹具中的 format_evidence。请求包含 id、actor、barcode、volume_uuid 和 generation。符合模拟准入时返回 SIMULATION_PREFLIGHT_PASSED。卷代次不符、引用或命令未知、恢复或保留证明缺失、独立许可不匹配，均报告 BLOCKED。预检不创建格式化意图。

运行 `cryovaultctl tape format-status --simulator DIR --id ID` 时，只读检查测试夹具的 format_observations。查询要求原请求与授权的操作 ID、操作者、条码、UUID 和代次完全一致，且当前盘点匹配登记槽、没有待对账搬运。重挂证据须单独提供 `observed_barcode`、`observed_volume_uuid`、`observed_move_revision` 和 `observed_format_id`。搬运修订号必须与当前模拟状态一致，卷返回同槽也须重新取证。

下一代次上的标记等于原操作 ID 时报告 COMPLETION_CANDIDATE。原代次须同时证明内容完整、命令未执行，并且观察标记与基线 `previous_format_id` 一致，才报告 VERIFIED_NO_EFFECT。基线标记和观察标记均接受显式空字符串来表示已验证无标记。缺失、冲突或过期证据保持 UNKNOWN。命令只查询证据，结果用于模拟对账。[格式化只读验收](../../cmd/cryovaultctl/tape_simulator_test.go)

| 真实执行边界 | 拟定契约与验收 |
| --- | --- |
| 预检与许可 | 核对权威卷代次、机械手和驱动拥有权、Stop Epoch、任务、有效引用、保留、DR 水位和故障域。证明排空和零引用，由独立审批签发绑定操作及介质的销毁许可。 |
| 登记与下发 | 按 CR4-001～003 和 CR4-006 联审结果使用 Volume Guard 原子占用。记录操作 ID 与许可摘要，设备重新核对 WWID、实际卷标、卷 UUID/代次及 Worker epoch。超时保持排他与 UNKNOWN。 |
| 对账完成 | 独立读取设备日志和同步后重挂卷标。证据明确成功时仅补交原操作及下一代次。证明原命令未执行且内容完整时关闭旧操作，经重新预检和批准后才允许新操作。其余情况隔离。 |
| 真机范围 | 在明确批准的介质、动作和故障窗口内验证同步前后、重挂以及结果未知。核对零误格式化、零重复下发及旧代次拒绝。覆盖许可不等同于格式化许可。 |

实体机械手控制、围栏、介质兼容性与 G5 审核按正式验收继续跟踪。[94 设备及授权](BLOCKERS.md)

节点 94 在模拟验证后仅进行只读驱动和机械手复查。双路径仍返回湿度告警 23h、3% 相对湿度，机械手在同一 FC 端口仍有独占保留，原操作身份待核实。实体搬运和格式化均未执行。[最新原始观测](evidence/node94-tape-cli-readonly-gate-20261215.txt)
