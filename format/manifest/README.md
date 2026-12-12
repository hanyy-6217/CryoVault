# CV-007 Manifest 页候选

这是 ADR-005 的可运行候选，用于独立解析和有界输入验证。正式磁带格式尚待联审。

- 页首绑定格式、版本、Bundle、Attempt、卷身份和代次。成员序号从页首的 `first_member` 连续递增。
- 成员包含不可变版本、复制槽、Chunk、段 ID、物理区间与 SHA-256。对象键以原始字节的标准 Base64 表示，保留字节并与介质路径分离。
- Canonical V1 按 Go 类型和仓库黄金样本中的字段顺序编码紧凑 JSON，整数为十进制，不带终止换行。解析拒绝重复或多余字段、不支持的版本、截断输入、无效标签、校验格式及区间溢出。
- 单页最多 50,000 个成员，编码最多 64 MiB。黄金样本由 Python 标准库生成，Go 解码后回编码逐字节比对。独立 C++17 解码器核对同一份样本的全部字段，覆盖零长度对象、原始键字节及损坏输入。C++ 检查工具从指定文件或标准输入只读解析单页，输出已核对的身份和成员数。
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
