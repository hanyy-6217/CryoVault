# P4-01 / AT-009 · 大 Bundle 并发发布

本探针在独立回环 FoundationDB 上预写 16 卷、50,000 个成员。每批写入最多 300 个索引键，共提交 1,000 批。两个读者持续使用独立 FDB 事务访问首尾、中点和相邻批次边界，分别核对空、部分预写、25,000 个成员的中点、完成预写、封存和已发布。每次观测的权威状态、事件与对象位置共用同一 read version。

发布前，读者只能看到有效的 Staging 引用或既有提交的历史 Bundle 位置。新 Bundle 的裸索引会逐批落库，只有最终发布事务提交后才能通过权威位置解析。另一个读者在最终事务已准备时取得固定 read version，发布后再次使用同一事务复核，随后在新事务中读取发布结果。最后逐键校验全部 50,000 个位置和唯一发布事件。

```sh
LD_LIBRARY_PATH=/path/to/fdb \
  python3.11 -u -m tests.poc4.concurrent_publication_probe /path/to/fdb
```

此项运行真实 FDB 读写和版本隔离，Staging 与磁带位置是元数据夹具。原有规模矩阵仍可独立运行 `tests.poc4.fdb_probe`。
