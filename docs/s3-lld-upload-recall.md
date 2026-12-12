# S3-LLD 草案 · 单对象上传、归档与召回

本文对接 [研发计划](development-plan-v6.2.1.md)、[CR4-001 DB-LLD](db-lld-cr4-001.md) 与 [CR4-002 版本契约](cr4-002-version-reclaim-lld.md)。当前可运行的 [S3 联调探针](../tests/poc_s3/acceptance.py)使用独立的临时 FDB、回环 HTTP 和指定卷，验证单对象协议与正常归档路径。正式 Go 网关和 Worker 写入实现仍以对应门禁为准。

## 请求与状态边界

| 请求 | 成功条件和外部行为 |
| --- | --- |
| PutObject | 受理前校验权限与对象摘要，写入已验证耐久的 Staging，再以 FDB 事务建立逻辑版本。成功时可读 Staging。 |
| HeadObject | 从权威逻辑版本查询长度、ETag、存储类别和召回状态，无需访问磁带内容。 |
| GetObject | 热状态读取有效 Staging。归档且未召回或已过期时返回 `403 InvalidObjectState`。召回有效时对已校验临时副本提供完整下载或单 Range 下载。 |
| RestoreObject | 校验版本及已提交磁带位置，事务登记或确认召回任务。首次返回 `202`，处理中同请求返回 `409 RestoreAlreadyInProgress`，已召回且未过期返回 `200`。失败时保持冷态，可通过明确的新任务重试。 |

协议依据为 [AWS GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)、[HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html) 和 [RestoreObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_RestoreObject.html)。

## 提交与召回

逻辑受理与磁带提交各有权威结果。归档可用位置在卷守卫与 Attempt 权威记录中登记。预发布的数据与清单先写入磁带，完成介质索引同步和封存后，在 FDB 同事务更新 Bundle、归档结果与提交事件。同步结果未知时保留 Staging，归档保护确认须等成功状态。当前版本的逻辑身份和可见性不会被归档提交改写。

召回通过同一 FDB 读点解析逻辑版本、获胜 Attempt 与已提交位置，正式实现按 HAL-LLD 获取读占用，并校验卷代次、清单和完整内容摘要。经校验的召回副本耐久写入缓存以后才将任务标为可读。丢失或损坏时维持冷态。现有联调以单机 LTFS 挂载和明确的卷条码隔离，真实 Worker 写入、Volume Guard 持久证明和读占用排空仍须补齐。

隔离网关在召回受理结果未知时，仅在原逻辑版本和归档位置仍匹配的前提下复核原任务。受理记录未出现时采用短事务比较原槽位，以相同任务 ID 和预算预约重试。无法复核时保留预约、返回 503 且不启动读取。缓存已校验写入后，仅重试同一任务的结果提交，处理过程中无需再次读介质。进程更换后的任务接管按正式 Worker 与 Staging 契约验收。[签名压力探针](../tests/poc_s3/restore_pressure.py) · [原生提交探针](../tests/poc_s3/restore_admission_native.py)

## 联调范围与复现

探针覆盖签名校验、单次 PutObject、HeadObject、热态 GetObject、提交后拒读、RestoreObject、召回状态与 SHA-256 校验下载。为确认下载来自磁带，归档后仅移除本次运行生成的 Staging 测试文件，重建网关实例，再卸载、退带及只读重挂。测试强制冷态下未完成召回的请求继续拒绝。该测试清理独立于产品的 Staging GC。

使用 Python 3.11、[FoundationDB 7.4.8](https://github.com/apple/foundationdb/releases/tag/7.4.8) 的 Linux AMD64 服务端与客户端。核对发布校验值，把 `fdbserver.x86_64`、`fdbcli.x86_64` 和原生客户端库放到同一目录，供脚本启动回环测试集群。客户端库应能以 `libfdb_c.so` 加载。

```sh
python3.11 -m pip install -r tests/poc_s3/requirements.txt
export LD_LIBRARY_PATH=/path/to/fdb
python3.11 -m tests.poc_s3.acceptance /path/to/fdb
python3.11 -m tests.poc_s3.faults /path/to/fdb
```

真机运行由 `--hardware` 启用，须传入设备路径、预期 WWID、设备句柄集合以及授权卷条码和槽位，详见 `--help`。夹具在启动 LTFS 前复查驱动、机械手绑定及完整 TapeAlert Response，拒绝无法确认的读取和未授权的活动告警。真正访问挂载内容前再次复核，并在写入同步前复核健康状态。已有湿度例外选项仅用于明确授权的单次试验，且只匹配单一 `23h` 告警。[node94 联调结果](acceptance-progress.md#s3-上传到召回--单对象联调) · [IBM TapeAlert 标志](https://www.ibm.com/docs/en/ts4300-tape-library?topic=flags-tapealert-supported-by-drive)

故障探针使用目录模拟介质，分别覆盖索引同步失败、清单损坏与内容损坏。单次 PUT 限于 32 MiB，命名空间是预置的独立桶，测试密钥每次重新生成。签名 SDK 流程测试单 Range、无效 Range、冷态拒读和模拟时钟推进后的权限收回。独立 [Multipart 与 LIST 探针](../tests/poc_s3/multipart.py) 验证签名分页、完成与取消竞争、完成前中断及应答丢失。探针最多支持 16 个分段，单上传当前分段的逻辑上限为 32 MiB。替换、取消及未发布的测试文件由测试目录统一清理，生产物理容量回收另行验收。生产鉴权、共享 Staging 故障及网关跨节点接管属于后续验收。

版本化 PUT 的隔离探针在更新版本头的事务中检查条件。当前版本为 Delete Marker 时，`If-None-Match: *` 可新建版本，`If-Match` 返回 404。未命中现有 ETag 或目标已存在时，按对应条件返回 412。并发冲突后只读复查条件；条件仍满足时返回 409，由客户端提交新请求。拒绝的请求不会留下新版本或物理引用。生产网关接入及 CopyObject 继续按各自用例验收。[版本化探针](../tests/poc_versions/s3_version_probe.py) · [Amazon S3 条件写](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)

Multipart 隔离探针在组装前及最终事务中检查条件，发布同时记录请求指纹、完成回执和关联发布凭据。请求指纹包含分片清单及条件。新回执以原发布凭据核对已完成结果，允许同名对象随后正当更新；旧布局只在原对象仍是当前版本时按原证据核对。分片重传在读回已持久文件后再核对原上传仍开放且当前分片身份一致。[Multipart 探针](../tests/poc_s3/multipart.py) · [Amazon S3 CompleteMultipartUpload](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html)

隔离网关在 PutObject 和 UploadPart 写入前同时核对签名载荷及显式校验和。SDK 声明的算法必须有对应的校验和值。不支持的算法返回明确错误。验证失败时不发布对象或分片，预算入口归还已申请的预约。生产校验算法矩阵及 Multipart 合成校验继续单独验收。[Amazon S3 PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)

ListObjectsV2 的隔离探针按键序读取，每个折叠分组占一个页面名额。每页使用一次 FDB 读版本。新游标绑定当前测试命名空间、Prefix 与 Delimiter，最后一项为分组时从该分组完整范围之后继续。页间变更按下一页的读版本可见，游标已越过的范围不再展开。[LIST 探针](../tests/poc_s3/multipart.py) · [Amazon S3 ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)

版本化网关的 `ListObjectVersions` 在一个 FDB 读点查询当前头与有效版本索引。按对象键排序，同一键内按版本序号降序，当前删除标记显示为 `IsLatest`。已永久淘汰的版本和标记从列表消失。每页最多 1,000 条，折叠的分组计一条。版本游标继续读取同一键的更旧版本，锚点被删除时仍按其原序号定位。分组游标跳过已返回的整个分组。各页独立读取，已越过的范围不再展开。新记录在版本提交时持久化大小、ETag 与时间，列表无需读取对象字节。旧夹具记录可从现有载荷校验恢复大小和 ETag，未记录的时间省略。生产分页、授权和跨节点性能继续按 G2 验收。[签名探针](../tests/poc_versions/s3_version_probe.py) · [Amazon S3 ListObjectVersions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)

版本列表使用独立的桶版本枚举权限。签名验证后先选择授权桶的 FDB 命名空间，再检查枚举权限。能读取已知对象版本的主体也须经授权才能枚举其历史。审计记录请求 ID、主体、桶、操作和结果，省略对象键、筛选条件及密钥。[跨租户签名探针](../tests/poc_s3/tenant_probe.py)
