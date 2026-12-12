# AT-007 流式合成语料工具

`at007_corpus.py` 按固定种子、总字节数及分片大小确定语料身份、对象键、长度和内容。默认总量为十进制 1 TB（1,000,000,000,000 字节），最大对象 30 MiB，适用于现有 32 MiB PoC 请求上限。对象按组分目录。生成和读回每次处理至多 1 MiB 数据块。三种命令须使用相同参数，默认种子为 32 个零字节。并行实验可通过不同种子隔离对象键。

```sh
python3 -m tests.poc_s3.at007_corpus plan
python3 -m tests.poc_s3.at007_corpus emit 0
python3 -m tests.poc_s3.at007_corpus verify -- /path/to/read-recalled-object
```

`plan` 逐行输出对象序号、对象键及期望字节数。上传端根据记录将 `emit` 的二进制标准输出直接交给上传程序，无需在本机保留整套语料。召回端收到附加在命令末尾的完整对象键，从验收端点读取该对象并将二进制内容写入标准输出，诊断写入标准错误。可通过 `timeout` 包装读取命令处理端点卡住。`verify` 逐对象比较实际收到的字节数和重新生成的期望 SHA-256，检查读取命令退出状态。只有全部对象成功才输出累计字节数、对象数与按序摘要。该摘要按顺序涵盖每个对象的实际长度和摘要，并绑定语料身份。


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
