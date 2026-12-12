# AT-029 · FoundationDB 原生文件备份恢复 PoC

本探针使用 FoundationDB 7.4.8 官方 `fdbbackup`、`fdbrestore` 与 `backup_agent`。源和目标分别使用本次创建的回环单节点 SSD 引擎测试集群。源存有固定二进制键值、空值和合成对象元数据。备份完成后，取工具返回的可恢复版本，再向源提交覆盖、删除和新增。目标以该版本恢复，逐键逐字节核对备份前的完整用户键空间，并核对源仍持有后续变更。

从 [FoundationDB 7.4.8 发布页](https://github.com/apple/foundationdb/releases/tag/7.4.8) 下载并按发布校验值核对 Linux AMD64 服务端、CLI、客户端共享库和 `foundationdb-clients_7.4.8-1_amd64.deb`。解包客户端包以取得备份工具，设置同版 Python 绑定和原生库路径。使用官方已核验文件运行。

```sh
dpkg-deb -x foundationdb-clients_7.4.8-1_amd64.deb /path/to/client-root
export LD_LIBRARY_PATH=/path/to/fdb-release
python3.11 -u -m tests.poc_recovery.backup_restore_probe /path/to/fdb-release /path/to/client-root
```

探针生成自己的 cluster 文件、备份目录和进程，备份使用本地 `file://` 存储，恢复目的集群在开始前须为空。输出包含备份版本、源端下一次业务提交版本及完整用户键空间的 SHA-256。测试覆盖同版工具的本地恢复子集。跨版本升级和回滚、生产拓扑、异地备份、密钥恢复及真实介质兼容性仍需 AT-029 对应验收。[FoundationDB 备份工具文档](https://apple.github.io/foundationdb/backups.html)
