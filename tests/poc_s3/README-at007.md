# AT-007 流式合成语料工具

`at007_corpus.py` 按固定种子、总字节数及分片大小确定语料身份、对象键、长度和内容。默认总量为十进制 1 TB（1,000,000,000,000 字节），最大对象 30 MiB，适用于现有 32 MiB PoC 请求上限。对象按组分目录。生成和读回每次处理至多 1 MiB 数据块。三种命令须使用相同参数，默认种子为 32 个零字节。并行实验可通过不同种子隔离对象键。

```sh
python3 -m tests.poc_s3.at007_corpus plan
python3 -m tests.poc_s3.at007_corpus emit 0
python3 -m tests.poc_s3.at007_corpus verify -- /path/to/read-recalled-object
```

`plan` 逐行输出对象序号、对象键及期望字节数。上传端根据记录将 `emit` 的二进制标准输出直接交给上传程序，无需在本机保留整套语料。召回端收到附加在命令末尾的完整对象键，从验收端点读取该对象并将二进制内容写入标准输出，诊断写入标准错误。可通过 `timeout` 包装读取命令处理端点卡住。`verify` 逐对象比较实际收到的字节数和重新生成的期望 SHA-256，检查读取命令退出状态。只有全部对象成功才输出累计字节数、对象数与按序摘要。该摘要按顺序涵盖每个对象的实际长度和摘要，并绑定语料身份。

## 大容量召回复验的中断续跑

先在本次验收的私有工作目录确定唯一运行 ID，并记录介质、端点、归档批次及
冷态召回证据。将运行 ID 用于召回读回记录。设备重挂或读取中断后，核对
仍是同一验收对象集，再用原命令续跑。

```sh
python3.11 -m tests.poc_s3.at007_corpus verify --profile mixed \
  --checkpoint /path/to/run/readback.db --run-id at007-run-001 \
  -- /path/to/read-recalled-object
```

每个对象在长度和摘要一致、读取命令成功退出后才持久化。重启时先核对运行
ID、语料、读取命令和已验证前缀，再读取首个未完成对象。报告包含此前已验证
对象数，最终累计字节数及顺序摘要与一次性完整读回相同。续跑期间保留数据库
及其 SQLite 日志，完整结束后归档数据库和最终 JSON。续跑从固定语料重新生成已记录对象的摘要，即使原检查点的摘要链被一起重算也会拒绝与语料不符的前缀。读取命令参数无需包含
凭据。更换归档批次、设备或读回来源时使用新的验收记录。


## v1.1 §14.1 混合尺寸语料

使用 `--profile mixed` 在同一语料中循环安排 4 KiB、1 MiB、64 MiB、1 GiB 和一个更大的对象。最大类别默认 2 GiB，可用 `--large-object-bytes` 配置。不同尺寸分布在不同深度的目录，最后一轮按剩余字节截断以满足精确总量。`--total-bytes` 至少须容纳一个完整循环。混合语料需要支持相应对象长度的验收端点；均匀模式继续使用 `--object-bytes`，原有对象键及内容保持兼容。

```sh
python3 -m tests.poc_s3.at007_corpus plan --profile mixed
python3 -m tests.poc_s3.at007_corpus emit --profile mixed 0
python3 -m tests.poc_s3.at007_corpus verify --profile mixed -- /path/to/read-recalled-object
```

本工具提供语料与实际读回内容的核对。归档完成、缓存清除、介质和端点来源仍需由验收流程单独记录。工具本身没有磁带操作，也不修改端点。AT-007 正式大容量真机验收仍待执行。

```sh
python3 -m unittest tests.poc_s3.test_at007_corpus
```


使用真实隔离 FDB 和目录模拟介质运行签名 S3 回归。探针覆盖 4 KiB、1 MiB、2 MiB、4 MiB、8 MiB 和 211 字节尾段。签名上传后归档并清空 Staging，重建网关后核对冷态 HEAD 和 GET。全部对象召回后，用独立语料校验逐对象核对字节和 SHA-256，同时检查逻辑对象 ID、已提交位置、ETag 和长度跨阶段一致。依赖见 [requirements.txt](requirements.txt)。

```sh
export LD_LIBRARY_PATH=/path/to/fdb
python3.11 -u -m tests.poc_s3.at007_s3_smoke /path/to/fdb
```

## 真实尺寸的签名 Multipart 验证

```sh
LD_LIBRARY_PATH="$release" python3.11 -u -m tests.poc_s3.at007_multipart_smoke "$release" --full-mixed
```

这次试验运行一轮完整的五档混合语料，包含真实的 4 KiB、1 MiB、64 MiB、1 GiB 和 2 GiB 对象，共 3,289,387,008 字节。大对象通过单段不超过 32 MiB 的签名 Multipart 上传，校验、合并、目录介质复制和 HTTP 读回使用 1 MiB 缓冲。单段持久化及目录合并完成后才开启发布事务，重新检查会话、段记录和配额。未确认的预写内容保留供 PoC 对账。

探针在归档后清除本轮 Staging，重建网关，逐对象检查冷态拒读、召回后的元数据和流式读回摘要。验证通过后，仅将该次召回在夹具时钟中推进到过期，再移除该次模拟缓存。五档试验需约 13.0 GB 初始可用空间，含 2 GiB 预留和 node94 实测的 XFS 扩展分配峰值。使用 `TMPDIR` 将夹具放在容量充足的预授权测试分区。大档试验默认允许单次持久化或召回用时最多 720 秒，可用 `--io-timeout` 设定环境期限。报告读取 Linux 的 `VmHWM`，统计运行网关与签名客户端的同一 Python 进程。独立 FDB 进程另计。省略 `--full-mixed` 运行包含 64 MiB 加 211 字节对象的 CI 用例。目录介质复验用于验证真实对象尺寸下的软件路径，1 TB 真带门禁按正式环境执行。

## LTFS 混合尺寸验收入口

真带入口复用单对象联调的设备绑定、卷位、保留和 TapeAlert 预检。以确认
可写的测试卷及预授权 Staging 路径运行。以下命令生成十进制 1 TB 的完整混合
语料，省略 `--total-bytes` 可运行单轮五档试验。普通 CI 仍执行目录介质。

```sh
python3.11 -u -m tests.poc_s3.at007_multipart_smoke "$fdb_release" \
  --hardware --full-mixed --total-bytes 1000000000000 --work-parent "$staging_parent" \
  --barcode "$test_barcode" --slot "$home_slot" --drive "$drive" --changer "$changer" \
  --drive-wwid "$drive_wwid" --changer-wwid "$changer_wwid" --handles "$device_paths"
```

每个归档先经过 LTFS 同步和本次写入校验，再在隔离 FDB 发布。在移除该对象
的热载荷前，持续写入并同步归档回执。记录包含原逻辑身份、提交位置、
卷条码、上传身份及段数。清理前重新读取权威提交状态、原 Multipart
完成回执、段账本以及实际文件长度，且仅释放本次私有夹具的精确分片和已拼装载荷。
同步失败、未决发布、身份不符或文件验证失败时保留源文件。此清理不接入
生产 Staging GC。完成写挂载并退带后，建立独立只读挂载并重建网关，
逐对象验证冷态拒绝、签名召回、ETag、逻辑身份和完整内容摘要。

`recalled.jsonl` 在每个对象通过长度和 SHA-256 校验、签名 GET 完成及测试缓存过期后同步落盘。记录包括原对象 ID、Attempt、卷、HTTP ETag、字节数、SHA-256 及对应 `archived.jsonl` 原始行的 SHA-256。汇总前逐行复核两份回执的卷身份、顺序、原始归档身份和有序内容摘要。

`media-phases.jsonl` 按顺序记录写挂载、归档释放、只读重挂和召回释放。真带两次释放均实查驱动空载、测试卷回原槽及预约清除。归档释放和重挂绑定已落盘的归档回执摘要，最终释放同时绑定召回摘要。汇总须重新核对四个阶段、卷和设备身份、独立写入与读取挂载路径、返槽盘点，以及实际逐行读取的回执摘要。阶段缺失、重复、错序或与回执冲突时，保留日志供对账并拒绝生成通过汇总。模拟记录带有 `simulated` 标识。完整带内恢复仍须权威 FDB 和介质证据。召回结果发布若因 FDB 读版本过期或提交应答未知而中断，会用新事务核对原任务、位置和提交标记，再复用已同步的缓存结果。

硬件夹具启动及每次处理前确认本地空间。预算为当前最大对象的四倍加
2 GiB 余量，默认 2 GiB 最大对象对应 10 GiB。本地目录模拟还需存放
完整模拟介质。成功报告记录确认释放的 Multipart 分片数。可以在隔离 FDB
上复验同步失败、错误上传和精确分片释放的分支。

~~~sh
python3.11 -u -m tests.poc_s3.at007_fixture_sources_probe "$fdb_release"
~~~

真实硬件运行目录保留 LTFS 日志、归档回执与未确认失败现场。设备或进程异常后
按原操作检查介质位置、回执和未决状态。隔离 FDB 的生命周期仍与试验进程绑定。
回执用于审计原运行，不得单独据此补发未知的物理命令或重建权威提交。
