# CV-002 · 只读 Worker 开发安装

安装包包含 `cryovaultctl`、`cryo-tape-worker` 和 `cryo-changer-worker`。版本目录以 SHA-256 清单标识，记录源提交、目标架构、工具链和各二进制摘要。工具只使用当前用户的开发目录，验证使用合成 sysfs 和短路径私有 Unix socket。

## 构建

使用 Linux、Python 3.9+、Git、tar、仓库要求的 Go 以及 [Worker 构建依赖](../../worker/README.md)。C++ 构建使用 GNU 兼容工具链、CMake 与 pkg-config。相同提交、架构、工具链和依赖版本用于复现。同一 Linux ABI 下运行预检和安装，目标机需要自身的 gRPC、Protobuf 及其他链接库。

```sh
work=$(mktemp -d)
release_tool=./scripts/release/worker-dist.py
python3 "$release_tool" build "$work/bundle-a" --ref HEAD
```

已有目标兼容工具链镜像时，可在构建命令上加 `--image "$local_builder_image"`。该路径使用本地 Podman 镜像 ID，在禁网容器中只读挂载 Go 工具链和模块缓存。先确保需要的依赖已进入 Go 模块缓存。构建从指定 Git 提交的归档开始，使用固定提交时间和路径归一化，再执行 CTest、Go 到 C++ Worker 的 RPC 冒烟测试，以及进程停止和缺失角色检查。校验和用于字节完整性，安装包的来源和传输渠道须可信。


构建完成后先同步所有二进制、清单与包目录，再用 Linux `renameat2(RENAME_NOREPLACE)` 将完整目录发布到目标路径。随后同步源、目标的父目录。两个构建争用同一目的地时，后到者保留对方的目录并报错。若构建进程在发布附近中断，先检查目标路径。目标存在时以 `preflight` 和清单中的 `source_commit` 核对结果，目标缺失时可使用相同目标重新构建。

```sh
python3 scripts/release/test-build-publication.py -v
```

## 导出直接 ABI 依赖

在具备 GNU `readelf` 的 Linux 主机上，从已建包导出每个 ELF 的解释器、直接动态库 SONAME 和绑定的包清单摘要。命令先验证三个二进制的内容摘要，再读 ELF 元数据。目标机的动态库解析及运行兼容性由随后预检核对。

```sh
python3 "$release_tool" dependencies "$work/bundle-a" > "$work/bundle-a-dependencies.json"
```

## 预检、分批安装和回滚

```sh
root="$work/installed"
python3 "$release_tool" preflight "$work/bundle-a"
python3 "$release_tool" init "$root"
release_a=$(python3 "$release_tool" stage "$root" "$work/bundle-a")
python3 "$release_tool" activate "$root" "$release_a" --expect-current none
```

跨机交付时，从已核实的发布记录获取预期包摘要，并在目标机的预检与登记中传入同一个值。

```sh
python3 "$release_tool" preflight "$bundle" --expect-release "$approved_release_id"
python3 "$release_tool" stage "$root" "$bundle" --expect-release "$approved_release_id"
```

`approved_release_id` 是经过核实的发布清单原始字节的 SHA-256。两条命令在运行包内程序前核对该值和每个二进制的摘要。预检在私有副本内运行冒烟测试。登记以私有副本作为安装候选，即使省略 `--expect-release`，候选也须匹配初始读取的清单。发布记录的真实性由可信交付渠道提供。

`init` 先在同一父目录下创建仅当前用户可访问的候选目录，同步安装标记、`releases` 和候选目录，再原子发布安装根并同步父目录。已有目标会保留。首次安装中断后，目标缺失时可重试 `init`。若已发布，用 `init "$root" --resume` 校验原有安装结构并补同步父目录，再通过 `status` 读回选择状态。旧工具留下的半成品目录会被拒绝，可使用另一个空闲路径安装并保留原现场。每次 `stage` 在根下先校验复制后的整个包并冒烟，成功后登记不可变版本。已登记的同一版本可重复检查。`activate` 校验目标内容和运行兼容性，再原子切换本地 `current` 指针。指针供后续手动启动选择所需版本，已有进程的生命周期由操作者独立管理。部署路径使用显式版本目录，便于检查或保留上个版本。

准备另一个提交的安装包后，可分批切换和回滚。`status` 在共享锁内核对 `current` 指向和目标包的摘要。尚未切换时 `selected_release_id` 为 `null`。目录越界、摘要不符或目标不存在时返回非零。状态只代表私有安装根选中的版本，进程和服务状态需单独核对。

```sh
python3 "$release_tool" status "$root"
release_b=$(python3 "$release_tool" stage "$root" "$work/bundle-b")
python3 "$release_tool" activate "$root" "$release_b" --expect-current "$release_a"
python3 "$release_tool" status "$root"
python3 "$release_tool" activate "$root" "$release_a" --expect-current "$release_b"
```

`--expect-current` 在同一个切换锁内与当前版本 ID 比较。版本 ID 发生变化时拒绝该请求。需识别 A→B→A 中返回同一版本的情况时，启用下方的选择 ID。切换响应未知时，先用 `status` 核对选中版本。确认已选中目标后，用该目标 ID 作为 `--expect-current` 重试原切换，以补齐安装根目录同步。登记包响应未知时重试原 `stage`，复核已登记内容后同步 `releases` 目录。若状态检查发现完整性异常，先保留现场，核对预批准的回滚版本及当前指针，再按维护窗口恢复。

### 用选择 ID 约束升级与回滚

首次启用时，空安装根用 `--expect-selection none` 选择首个版本。已经使用旧版直接指针的根，用当前版本执行一次固定选择。命令会核对该根实际选中的版本，成功后为本次选择登记独立 ID。

~~~sh
python3 "$release_tool" activate "$root" "$release_a" --expect-selection legacy --expect-current "$release_a"
python3 "$release_tool" status "$root" --include-selection
~~~

每次升级或回滚从已核验的状态读取 `selection_id`，随后使用 `--expect-selection "$selection_id"` 提交。选择 ID 变化即拒绝旧请求，即使又选中了同一发布包。启用后，每次切换需要提供选择 ID。`current` 仍可用于访问选中的二进制。管理该根时使用支持选择 ID 的安装工具。

工具先创建并同步独立选择记录，再原子切换 `current` 并同步安装根。如果切换应答未知，读取 `status --include-selection` 核对当前版本及选择 ID。随后使用当前 ID 再次选中同一版本可补做同步，原选择 ID 会保留。保留 `releases/.selections` 和相关发布包以便对账。

以两个不同提交的已构建包运行以下验收。测试使用专用临时安装根，覆盖校验和拒绝、路径保护、重复安装、回滚和并发过期回滚拒绝。并发试验在原子重命名前及重命名后、目录同步前分别暂停安装进程，确认第二个操作者被安装根的锁挡住，再终止第一个进程。两个中断点分别验证旧版或新版始终完整可用。锁释放后，状态读取方返回校验通过的新版本，持旧选择的回滚方退出。重命名前遗留的私有临时链接不会参与后续切换。另在包目录和指针刚完成重命名时分别终止进程。重试使用实际 `fsync` 核对相应父目录已同步，并核对原包目录或指针的 inode 未替换。该证据覆盖进程中断，主机断电耐久性由环境验收验证。

```sh
python3 scripts/release/test-worker-dist.py "$work/bundle-a" "$work/bundle-b"
```

本工具覆盖只读开发安装、核验和回滚。生产交付、系统服务升级、数据库迁移和 HA 依照相应验收门禁。

## 运维命令与回滚验证

开发包内的 `cryovaultctl safety drain` 仅对明确指定且已授权的 etcd 集群发起调度排空。私有安装的版本回滚只切换本地二进制。运维验收应在相同权威 etcd 上另行核对当前 Stop Epoch 和命令回执。

在已准备 Worker ABI 库和探针依赖的 Linux 测试环境，可用以下命令在私有目录验证。探针启动临时 etcd，使用新包发起排空，回滚后用旧包读取原停止状态。

```sh
python3 -m tests.poc_safety.drain_release_probe scripts/release/worker-dist.py \
  "$older_bundle" "$newer_bundle" "$etcd_binary"
```

[开发包实测证据](../../docs/development/evidence/node94-c07-release-54d8d1d-20261213.json)

## FDB 版恢复运维包

在已核验的 FoundationDB 7.4.8 客户端 SDK 上增加 `--fdb-sdk`。构建从同一 Git 提交生成 Worker 和 FDB 版 `cryovaultctl`，在清单中记录实际原生客户端的完整版本、构建修订和线协议标识。

```sh
python3 scripts/release/worker-dist.py build "$bundle" --ref "$source_commit" \
  --image "$local_builder_image" --fdb-sdk "$extracted_client_sdk"
export LD_LIBRARY_PATH="$fdb_client_lib:$worker_runtime_lib"
python3 scripts/release/worker-dist.py preflight "$bundle"
```

SDK 目录须包含 `usr/include/foundationdb/fdb_c.h` 和 `usr/lib/libfdb_c.so`。安装包的 Worker 与 FDB 依赖由部署环境提供。预检和切换会从包内 CLI 查询已加载的客户端，缺库或完整标识不符时拒绝继续。旧版普通开发包可和 FDB 版部署到同一私有安装根并回滚。实际集群凭据和生产安装授权仍按运维门禁核对。[node94 验证](../../docs/development/evidence/node94-fdb-operator-bundle-246ae4c-20261213.json)
