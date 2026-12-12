# C02 · Staging 耐久与回收

[v1.1 §4/5](../../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html) 要求数据与摘要达到承诺耐久后才可提交对象及上传凭证。配额预约先于写入，单列恢复预留。StoreVerified 的本地行为见 [Staging 基础](../../internal/staging/README.md)。

失败窗口包括持久化前故障、对象事务未知和 GC 与活跃引用竞争。未知时保留数据与占用，按稳定 ID 对账。物理清理由 [CR4‑002](../cr4-002-version-reclaim-lld.md) 的有效引用和领取事务授权。CV‑008 对应 AT‑006/011/032/054，真实共享后端需独立复验。
