# C01 · 逻辑目录与可见性

[v1.1 §4/5/7](../../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html) 与 [DB-LLD](../db-lld-cr4-001.md) 定义逻辑版本事务。PUT 的请求凭证、逻辑版本和当前指针原子提交。归档只发布物理位置，逻辑 head 由命名空间维护。Delete Marker 和历史版本按 [版本删除契约](../cr4-002-version-reclaim-lld.md) 处理。

GET、HEAD、LIST 和按版本读取在可证明的一致读点上执行，未知提交以原 request ID、指纹和权威凭证重查。CV‑009/014 对应 AT‑010/031 与 SDK 版本测试，接口错误遵循 S3 协议。
