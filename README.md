# CryoVault（玄武冷库）

项目已基于 **v6.2.1** 启动基础开发。总体架构评审已通过（Approved），HLD 研发基线已冻结（Frozen）。当前阶段允许开展基础模块研发、专项 PoC 和详细设计。涉及数据提交、版本永久删除、格式化、Reclaim 和灾难恢复的模块须先通过对应的 P0 详细设计评审。

- [v6.2.1 终审意见与项目评估](docs/architecture-review-v6.2.1.md)记录正式基线、参考稿差异及 CR4-001～CR4-006 的关闭条件。
- [v6.2.1 研发计划](docs/development-plan-v6.2.1.md)列出模块依赖、三个 P0 的 LLD 和 PoC 安排，以及正式编码前的停点。
- [核心引擎实施与验收规范 v1.1](CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html)是待复审的实施规范，包含 P0 编码入口与验收矩阵。
- [v6.2 架构参考稿](CryoVault-DevSpec-v6.2.html)提供结构与设计背景。若与终审记录冲突，以终审记录为准。
- [开发验收记录](docs/acceptance-progress.md)记录真机盘点、事务 PoC 的实测范围与未关闭项。
- [研发与验证规则](CONTRIBUTING.md)说明各阶段的准入与验收证据。

旧 Phase 1 实现已从主工作区移除。[v5.0 设计](CryoVault-DevSpec-v5.0.html)供查阅版本演进。

## Linux 磁带设备盘点

运行 `go run ./cmd/cryovaultctl drive list`，从 Linux sysfs 读取磁带驱动路径、SCSI 地址、型号、固件和可用的 WWID。命令无需打开磁带设备，可在开发环境使用；无内核可见磁带时输出空 JSON 数组。每个内核路径单独列出，设备编号和 SCSI 地址仅用于当前盘点。运行 `go run ./cmd/cryovaultctl inventory` 分别按 WWID 汇总驱动器和机械手，缺失 WWID 的路径单独保留，同一 WWID 下属性冲突的路径标为 `conflicting`。设备访问权限和机械手、驱动器的稳定绑定由 HAL 契约单独验证。

也可用两个本地 Unix socket 通过 Go CLI 调用独立 C++ Worker，见 [Worker 构建与验证](worker/README.md)。
