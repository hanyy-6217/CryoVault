# CV-007 Manifest 页候选

这是 ADR-005 的可运行候选，用于独立解析和有界输入验证。正式磁带格式尚待联审。

- 页首绑定格式、版本、Bundle、Attempt、卷身份和代次。成员序号从页首的 `first_member` 连续递增。
- 成员包含不可变版本、复制槽、Chunk、段 ID、物理区间与 SHA-256。对象键以原始字节的标准 Base64 表示，保留字节并与介质路径分离。
- Canonical V1 按 Go 类型和仓库黄金样本中的字段顺序编码紧凑 JSON，整数为十进制，不带终止换行。解析拒绝重复或多余字段、不支持的版本、截断输入、无效标签、校验格式及区间溢出。
- 单页最多 50,000 个成员，编码最多 64 MiB。黄金样本由 Python 标准库生成，Go 解码后回编码逐字节比对。独立 C++17 解码器核对同一份样本的全部字段，覆盖零长度对象、原始键字节及损坏输入。C++ 检查工具从指定文件或标准输入只读解析单页，输出已核对的身份和成员数。Go 与 C++ 使用[共同的字节兼容测试表](testdata/v1-wire-cases.tsv)核对版本、字段形式、数值边界及 Base64 原始键字节，并拒绝两个黄金页的一切截断前缀。
- [Go `VerifySequence`](sequence.go) 可依据独立取得的 Bundle、Attempt、卷代次和有序 SHA‑256 逐页核对同卷候选清单。它验证页序和成员序号连续、覆盖预期成员数，随后关闭输入。两页黄金样本也分别通过 C++ 检查工具读取。调用方须从独立权威证据取得预期值，候选清单不能给自己提供证明。
- 实际介质摘要根的存储与签发、段布局、跨卷副本完整性、介质身份核验与实际字节校验由后续封存和救援协议定义。成功解析或匹配候选页不会为对象或副本发布授权。

从仓库根目录运行 AT-005 候选页检查。

```sh
go test ./format/manifest
cmake -S format/manifest -B /tmp/cryovault-manifest
cmake --build /tmp/cryovault-manifest
ctest --test-dir /tmp/cryovault-manifest --output-on-failure
/tmp/cryovault-manifest/cryovault-manifest-inspect format/manifest/testdata/v1-page.json
```

验收证据适用于 V1 JSON 页候选。ADR-005 仍需确认正式容器布局、跨页权威根与介质完整性、与既有介质的兼容路径和独立救援。

## Linux 本地证据校验

`cryovaultctl manifest verify` 从标准输入读取有界 JSON 证据，从命令行读取按页号排列的普通文件。证据列出 Bundle、Attempt、卷身份和代次、首页和首成员编号、预期成员数及逐页小写 SHA‑256。操作者从独立记录取得这些值，候选文件及路径只作为待核对输入。[示例证据](testdata/v1-sequence-evidence.json)

```sh
go run ./cmd/cryovaultctl manifest verify \
  format/manifest/testdata/v1-page.json \
  format/manifest/testdata/v1-page-next.json \
  < format/manifest/testdata/v1-sequence-evidence.json
```

请传入本地收集的清单副本。工具逐个核对文件类型和大小，拒绝设备节点、FIFO 和文件符号链接。验证通过时输出 JSON 候选记录和已核对的页数、成员数。失败时返回非零退出码和对应页号或证据字段。逻辑发布、版本存续和实体数据仍由各自的权威证据确认。

对来自只读快照或静止本地副本的原始段，可以用同一证据核对每个成员指明的物理范围。将候选段放在单一目录，文件名使用 Manifest 中的段 ID。参数 `--max-bytes` 限制所有成员累计读取的字节数，默认 1 GiB。

```sh
cryovaultctl manifest verify-extents --segment-dir /path/to/read-only-spool \
  --max-bytes 1073741824 /path/to/page.json < /path/to/evidence.json
```

工具在读取某页引用的段前核对该页的独立 SHA-256，按偏移和长度分块验证每个成员摘要，并拒绝缺失、短读、超限和非普通文件。每个范围核对完成后，输出候选物理证据和累计字节数。应提供稳定的本地段快照，介质身份、段布局和孤儿数据判定仍需各自的证据。

`manifest extract-extent` 将指定成员序号对应的一个候选物理范围输出到标准输出。它先校验全部页面的独立证据，再从指定的只读本地段副本读取最多 32 MiB，核对内容摘要与段读取结果后才输出原始字节。空范围输出零字节，需检查命令退出码。输出用于离线救援分析；组装跨 Chunk 对象、判定版本存续和导入 S3 命名空间分别需要相应权威证据。

```sh
cryovaultctl manifest extract-extent --segment-dir /path/to/read-only-spool \
  --ordinal 14 /path/to/page-9.json /path/to/page-10.json < /path/to/evidence.json
```

`manifest extract-object` 按独立对象证据重组单一 Manifest 序列中的一个完整副本，适用于最多 32 MiB、4096 个 Chunk 的候选对象。对象证据是独立留存的 JSON，包含 `bucket_id`、标准 Base64 `object_key`、`version_id`、`copy_slot`、总 `length`、小写 `sha256` 和按 Chunk 索引从零顺序排列的 `chunk_ordinals`。不同 Chunk 的物理成员序号可与逻辑顺序不同。工具在读取段前核对完整页证据和所有对象成员，并在输出原始字节前验证每个范围和整对象摘要。对象证据需从独立可信记录获取；救援输出保留候选属性，版本存续和导入授权由源站权威证据确认。

```sh
cryovaultctl manifest extract-object --segment-dir /path/to/read-only-spool \
  --object-evidence /path/to/object.json /path/to/page-9.json /path/to/page-10.json \
  < /path/to/evidence.json
```

`manifest extract-object-volumes` 重组来自 2 至 16 个独立序列的小对象。同一卷代次可使用不同 Bundle 或 Attempt 的序列；同卷不同代次或重复的序列身份会被拒绝。每个序列传入一组 `--volume-evidence` 和 `--volume-dir`，两个参数按出现顺序配对。卷证据沿用独立页证据 JSON。每个本地序列目录用 `pages/page-N.json` 存放页号 N 的候选清单，用 `segments/段ID` 存放该卷的本地原始段。这个目录约定仅用于本地救援输入。

标准输入为独立对象证据，字段沿用单卷形式，但以 `chunks` 替代 `chunk_ordinals`。`chunks` 按逻辑 Chunk 索引从零排列，每项包含 `bundle_id`、`attempt_id`、`volume_uuid`、`volume_generation` 和 `ordinal`。卷输入顺序与 Chunk 顺序可不同，同名段和相同成员序号按卷独立解析。工具先验证所有序列的页面与归属，再核对各范围和整对象摘要。输出仍为候选数据；实际介质身份、版本存续和导入授权依据源站独立权威证据。

```sh
cryovaultctl manifest extract-object-volumes \
  --volume-evidence /path/to/volume-b.json --volume-dir /path/to/spool-b \
  --volume-evidence /path/to/volume-a.json --volume-dir /path/to/spool-a \
  < /path/to/object.json
```

### 将大对象写入离线救援文件

两个对象提取命令都支持 `--output FILE`。在已有的本地输出目录内创建仅当前
用户可访问的临时内容，以 128 KiB 缓冲逐块核对和写入。全部清单、各段读回
与整对象摘要一致后，先同步文件，再以不覆盖现有路径的方式发布和同步目录。
验证失败会清除本次临时内容。若命令在发布后、目录同步前异常退出，核对该
输出的长度和独立对象摘要。标准输出模式继续适用于最多 32 MiB 的小对象。

`--max-bytes` 用于文件输出，默认 1 GiB。可按经过核对的证据与文件系统空间
显式提高上限。输出为离线候选对象，保留现有逻辑存续和导入授权边界。

```sh
cryovaultctl manifest extract-object-volumes --output /path/to/new-rescued-object \
  --max-bytes 2147483648 \
  --volume-evidence /path/to/a-evidence.json --volume-dir /path/to/a-spool \
  --volume-evidence /path/to/b-evidence.json --volume-dir /path/to/b-spool \
  < /path/to/object.json
```
