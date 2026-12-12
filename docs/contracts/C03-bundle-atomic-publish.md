# C03 · Bundle 原子发布

以 [CR4‑001 DB-LLD](../db-lld-cr4-001.md) 的 Attempt 隔离、最小最终事务和 HAL 封存凭据为准。索引及封存先完成，最终事务以冲突读核对守卫、获胜 Attempt 和卷，原子更新 Bundle、归档结果及单一事件。

只有两个 COMMITTED 标记均确认才对账成功。失败 Attempt 清理按所有权、epoch 和精确键执行，陈旧写入及旧 GC 无法改动获胜记录。CV‑005/009、AT‑008/009/033/049 和 [POC‑4](../poc-4-validation-plan.md) 提供专项证据。
