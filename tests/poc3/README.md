# POC-3 · FoundationDB 角色进程故障

针对 CV-006、CR4-004 和 AT-052，`fdb_role_probe` 在单主机回环地址启动 19 个独立 FDB 7.4.8 进程，配置 3 个 Coordinator、独立进程代号及逻辑 zone、`triple ssd`。通过 FDB 状态确认角色和数据健康后，依次停止仅承担 Storage、TLog、Commit Proxy、GRV Proxy 的进程。Storage 专项选择报告持有数据字节的进程。每次注入后先观察旧进程缺席时的活动角色，再用原数据目录恢复失败进程并确认健康基线。

两个持续客户端以稳定操作 ID 写入并在独立事务中读回。分别记录故障后新建请求的首次读写确认、距故障前最后确认的间隔以及新角色地址出现且活动角色数量恢复的时间。角色观察上限 35 秒。测试结束后按原始操作 ID 独立核对全部已确认记录。已在途请求本身的晚应答不计为故障后新请求的首次成功。

```sh
LD_LIBRARY_PATH=/path/to/fdb python3.11 -u -m tests.poc3.fdb_role_probe /path/to/fdb
```

使用 `--role storage`、`--role log`、`--role commit_proxy` 或 `--role grv_proxy` 可重复指定角色测试。准备 FDB 7.4.8 AMD64 服务端、CLI、原生库与对应 Python 绑定，核对原始发布校验值。 [FoundationDB 7.4.8](https://github.com/apple/foundationdb/releases/tag/7.4.8) · [FDB 进程角色与 class](https://apple.github.io/foundationdb/configuration.html#guidelines-for-setting-process-class)

## 单机采样

| 被终止角色 | 故障后新请求首次确认 | 确认间隔 | 角色替补 | 旧进程在原目录重新加入后恢复基线 |
| --- | ---: | ---: | ---: | ---: |
| Storage | 0.012 s | 0.047 s | 35 s 内未观察到第四个角色，存活三个，数据状态健康 | 2.575 s |
| TLog | 4.604 s | 4.634 s | 5.135 s | 8.005 s |
| Commit Proxy | 0.021 s | 0.046 s | 6.500 s | 8.935 s |
| GRV Proxy | 4.405 s | 4.432 s | 5.155 s | 8.038 s |

该轮逐一复核了 2,861 条已确认记录。19 个逻辑请求经过客户端透明重试，最多尝试 4 次，终态失败为零。三个非 Storage 的原进程重新加入后保留为备用。读写确认时间与角色补足时间分别记录。

另一次 Storage 专项在角色状态报告目标持有 30,250 字节后终止该进程。故障后新请求首次确认用时 0.037 秒，确认间隔 0.048 秒。35 秒观察内活跃角色保持 3 个、数据状态健康且最小存活副本数为 3。原进程在原数据目录重新加入并恢复 Storage 角色用时 2.608 秒。1,732 条已确认记录全部核对一致。

结果来自单台主机上的逻辑 zone 与 SSD 引擎小数据量场景。集群角色和卷都可共用相同物理设备及 OS。既有 POC-3 三进程及五进程拓扑的超时观测仍适用原记录。AT-052 的 5 秒目标需在正式拓扑中复验并另行记录副本重建、数据重平衡及任一物理节点失效。
