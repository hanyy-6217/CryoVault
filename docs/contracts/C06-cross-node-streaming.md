# C06 · 跨节点数据面

[v1.1 §9.4](../../CryoVault-Core-Engine-Implementation-Acceptance-v1.1.html#section-35) 要求有界数据帧、持久回退和分层确认。每帧绑定传输、Attempt、分段、流序号、偏移、摘要、两端 epoch 和目标代次。收包、spool 耐久、磁带封存与 FDB 发布分别确认。断线仅从已核对耐久点续传。

慢目标触发背压或已评审的持久路径。两端预留和顺序分配见 [调度 LLD](../scheduling-lld.md)。CV‑019、AT‑038/039 现有 [本地数据面探针](../../tests/poc_dataplane/README.md)，真实跨主机及双驱动仍待验收。
