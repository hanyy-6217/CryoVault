# CV-019 · 有界传输和持久续传 PoC

测试覆盖 v1.1 §9.4 及 AT-038/039 的部分数据面契约。固定帧头包含会话、Attempt、副本槽、owner epoch、stop epoch、卷代次、顺序、偏移、长度和 SHA-256。会话绑定及大小在读取载荷前检查，载荷在返回传输回执前校验。收到内容仅产生 TRANSPORT 回执，SQLite 临时 spool 将候选段和断点同事务持久化后方可产生 SPOOL_DURABLE 回执。

- 使用本地 socket 发送完整帧及中途断开的帧。恢复实例使用持久断点续传，完整重复帧返回同一回执；拒绝外来身份、有缺口的偏移、不同内容的重复帧或损坏数据。
- 在检查点事务提交前注入中断，复开 spool 发现之前生效断点。复开时在同一 SQLite 事务核对已有分段的连续序号、偏移、SHA-256 和最终断点。内容被篡改、超长段、分段缺失或断点被跳进时，拒绝继续续传。校验逐行读取，只有合法大小的帧载入 Python。并发追加测试在两个 SQLite 连接上使用 WAL，确认摘要读取的断点与分段始终来自同一个快照。
- 两条并发测试路径共享一帧大小的载荷窗口。慢接收方占满窗口时定位到明确等待事件。释放配额后已等待流继续；另一次测试通过取消唤醒等待方并归零占用。

```sh
python3.11 -m unittest -v tests.poc_dataplane.test_stream
```

独立的回环 TCP 验收可单独运行，输出两个接收端 PID、已接收的半帧字节数、恢复断点和最终 SHA-256。

```sh
python3.11 -m tests.poc_dataplane.tcp_restart
```

发送端确认接收进程读到第二帧的部分载荷后发送 TCP FIN，核对该帧未收到回执、断点停在第一帧且接收额度归零。发送端随后用 SIGKILL 终止仍持有 spool 的进程，以同一 SQLite 文件启动新接收进程。新进程拒绝错误会话和错误 Attempt 的帧头及完整损坏帧，返回原断点，并对第一帧的重发返回相同持久回执。续传完成后，以只读 SQLite 连接逐帧核对内容、顺序、偏移和 SHA-256，并核对源文件字节。

## 回环双向 TLS 验收

本地发端与独立接收进程使用 TLS 1.3 和临时生成的双向证书。接收端打开已有一帧的 SQLite spool。缺失客户端证书和发端信任错误 CA 的两个握手均在进入帧协议前被拒绝，原持久断点及摘要保持一致，缓冲占用和峰值均为零。双方以受信任证书核对对端身份后恢复传输，验证重复帧的原 ACK、后续帧的持久 ACK、完整字节和 SHA-256。

```sh
python3.11 -m tests.poc_dataplane.mtls_resume
```

运行需要 OpenSSL 3 CLI 和支持 TLS 1.3 的 Python。窗口统计覆盖应用持有的帧载荷，源字节只读。跨主机 mTLS / gRPC、真实磁带封存、生产 FDB checkpoint、系统内存压测、网络抖动及双任务反序竞争驱动仍须按 ADR-011、AT-038/039 专项验收。


## 两主机 SSH 转发复验

在发端仓库目录执行。选择身份已验证、可非交互 SSH 登录的授权实验节点。SSH 只转发两端的回环端口。接收进程和 SQLite spool 在节点上新建的专用临时目录，试验后保留 spool 便于取证。

```sh
target=user@authorized-test-node
remote=$(ssh -o BatchMode=yes -o StrictHostKeyChecking=yes "$target" 'mktemp -d /var/tmp/cryovault-tcp.XXXXXXXX')
tar -cf - tests/__init__.py tests/poc_dataplane/tcp_restart.py tests/poc_dataplane/stream.py |
  ssh -o BatchMode=yes -o StrictHostKeyChecking=yes "$target" "cd '$remote' && tar -xmf -"
python3.11 -m tests.poc_dataplane.tcp_restart_ssh "$target" "$remote"
```

首次连接的主动断开用真实 TCP 半关闭，接收进程验证退回持久断点后由发端终止。发端再以独立连接读取 node94 spool 并逐字节比较。生产跨节点身份、mTLS/gRPC、FDB 断点及磁带封存仍按 AT-038/039 验收。

## FDB 复制检查点

```sh
LD_LIBRARY_PATH="$release" python3.11 -u -m tests.poc_dataplane.fdb_checkpoint "$release"
```

本用例在隔离 FDB 7.4.8 SSD 实例和独立 SQLite spool 上验证 AT‑038。恢复时完整核对 spool 的连续前缀。正常逐帧登记时在同一 SQLite 快照读回当前有界帧及其持久边界，FDB 才登记当前 Attempt 的逐帧凭证及逻辑断点。只有本地落盘时，权威断点仍可能落后；越过 FDB 既有断点、仅有内存数据、内容不同的重复回执都拒绝。子进程在同一原生事务提交前或提交后退出，均未发送应答。重新查询核对到相应断点，提交成功后的同一帧重试不会增加记录。控制面切换在 FDB 内比较完整当前绑定后提交。同一流和副本范围内分别核对夹具的数字 Attempt、owner epoch、stop epoch 与卷代次，任一字段倒退均拒绝。两个竞争切换与旧检查点提交都持有原绑定的读冲突。先提交切换后，次选切换和旧检查点事务实际返回 `1020`。旧绑定保留已确认断点，获胜绑定从新 spool 持久化并确认第一帧。

这组记录用于确认权威复制检查点，真实磁带封存、最终副本发布、跨物理节点故障恢复及源数据释放继续按各自门禁验收。

## 两路 TCP 的额度等待超时

```sh
python3.11 -m tests.poc_dataplane.tcp_backpressure
```

使用两个真实回环 TCP 连接和两个独立 SQLite spool，共享 64 KiB 应用载荷窗口。一条流持有整个窗口时，另一条流验证帧头后等待额度，达到本流的单调时钟期限后返回可重试的背压结果。等待超时只影响这一条流，无载荷读取、无 TRANSPORT 或 SPOOL_DURABLE 回执，持久断点保持零。持有额度的流安全结算后，另一条流用新连接传输并读回校验。窗口统计限于应用载荷，内核 socket 缓冲和系统峰值内存仍需独立验收。

## 不规则分片下的 TCP 帧期限和续传

```sh
python3.11 -m tests.poc_dataplane.tcp_frame_deadline
```

同一帧头读取、信用额度等待和载荷读取共用单调时钟期限。真实回环 TCP 发送端用不同间隔递送分片。首帧正常落盘，次帧在已收到 21,321 字节时仍缺数据，达到 750 毫秒总期限后释放应用缓冲，无传输或持久回执。重开 SQLite spool 后核对原断点，再用新连接重发并核对全部字节摘要。分片间隔由探针控制。跨主机链路抖动、gRPC 和真实介质仍待验收。

同一探针可经 SSH 回环转发运行跨主机复验。发端发送不规则分片，远端进程在本机计时并使用独立 SQLite spool。新建专用目录，保留 spool 供回放和检查。

```sh
target=user@authorized-test-node
remote=$(ssh -o BatchMode=yes -o StrictHostKeyChecking=yes "$target" 'mktemp -d /var/tmp/cryo-deadline.XXXXXXXX')
tar -cf - tests/__init__.py tests/poc_dataplane/{stream,tcp_backpressure,tcp_frame_deadline,tcp_restart,tcp_restart_ssh}.py |
  ssh -o BatchMode=yes -o StrictHostKeyChecking=yes "$target" "cd '$remote' && tar -xmf -"
python3.11 -m tests.poc_dataplane.tcp_frame_deadline --via-ssh "$target" "$remote"
```

## 两主机双向 TLS 续传

发端使用经完整握手往返测量的时钟偏差上界签发短时实验凭据。发端需要支持显式设置起止时刻的 OpenSSL（已实测 3.5），接收端在私有目录生成私钥，仅将 CSR 返回发端。SSH 转发两端回环端口，应用继续启用 TLS 证书链、有效期及双方身份核验。时钟差上界超过两分钟时停止实验。没有修改系统时钟。

~~~sh
target=user@authorized-test-node
remote=$(ssh -o BatchMode=yes -o StrictHostKeyChecking=yes "$target" 'mktemp -d /var/tmp/cryovault-mtls.XXXXXXXX')
git archive HEAD tests/__init__.py tests/poc_dataplane |
  ssh -o BatchMode=yes -o StrictHostKeyChecking=yes "$target" "tar -xmf - -C '$remote'"
python3.11 -m tests.poc_dataplane.mtls_resume_ssh "$target" "$remote"
~~~

发端在已认证连接中发送第一帧和部分第二帧，从接收端实测已读取部分字节后关闭连接。旧接收进程检查没有提交第二帧，然后由测试发端终止。新接收进程先拒绝缺客户端证书、错误 CA 和同一 CA 签发但不匹配发送方名称的连接，再从原 SQLite 断点对照重发与续传。通过独立只读连接核对最终数据，远端保留 spool 与公有证书并删除本次临时私钥。该用例覆盖跨主机 TLS 与 SQLite 落盘。直接网络上的生产身份和 gRPC 接线、权威 FDB 检查点、数据面真实磁带封存仍在各自门禁验收。

## 两主机续传与隔离 FDB 断点

沿用上一节的 SSH、OpenSSL 和远端夹具准备步骤。发端另需本地的 FoundationDB 7.4 隔离测试发行目录，包含 `fdbserver.x86_64`、`fdbcli.x86_64`、客户端库和 Python 绑定。使用新建的远端私有目录执行。

~~~sh
LD_LIBRARY_PATH="$release" PYTHONPATH="$release/python" \
  python3.11 -m tests.poc_dataplane.mtls_fdb_ssh run "$target" "$remote" "$release"
~~~

发端在旧进程终止后和新进程读回后分别经 SSH 导出只读 SQLite 一致性快照。探针重新校验帧及其顺序，再请求本地隔离 FDB 事务推进权威断点。部分帧无持久证据时不能推进。第二帧分别注入提交前退出和提交后无应答，核对真实事务收据，原样重试不重复推进。更换所有者后拒绝旧代次请求。生产路径仍需完成接收端证据交付、gRPC 与 FDB 接线、故障域和真带验证。
