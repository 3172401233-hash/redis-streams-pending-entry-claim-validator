# Redis Streams Pending Entry Claim Validator

零第三方依赖的 Python 标准库确定性校验器。它把题面中的 `XCLAIM`、消费者重启、主从切换、`XTRIM`、PEL 分歧和租户/ID/消费者名复用压缩到同一条可重复时间线中，验证一个 fail-closed 的安全消费协调层是否满足：

- 每个 stream entry 在任意时刻只绑定一个有效 consumer incarnation、一个当前 delivery generation 和一份不可变内容摘要。
- 旧 consumer 的迟到 `ACK`、`XCLAIM`、`XDEL` 会被 fence 拒绝，不能修改新 delivery。
- `XTRIM` 只删除主流历史；仍在 PEL 中的消息保留内容快照，不会因 trim 丢失。
- 主从切换递增 group fence epoch，旧消费者全部失效；恢复出的分歧 PEL 经过对账，已完成记录不复活，缺失但有快照的 PEL 进入重投队列。
- tenant、stream epoch、entry ID、consumer name、instance/incarnation、delivery count 和 generation 共同界定投递代次；另一个租户复用 ID/名称不会误确认。
- 业务提交按租户、stream epoch 和稳定业务键幂等；同一 delivery generation 只有一次有效 ack，重复 ack 返回 receipt replay。
- 切换后逻辑恢复并重新投递耗时 `300 ms`，门禁为 `3000 ms`；进程内恢复探针的墙钟耗时也远低于门禁。
- PEL、consumer、waiting claim、redelivery queue、failover recovery 等注册表均有条目数和 UTF-8 记账字节双上限。
- 未受影响的 billing consumer group 使用独立 group fence epoch，16 条消息全部正常提交和确认。

这不是真实 Redis 服务端或网络压测程序；它是可执行的权威语义回归基线，用来把协议顺序、代次栅栏、恢复对账和有界内存变成可测试、可复现的断言。

## 一分钟运行

```bash
./run_checks.sh
```

该脚本依次执行：

1. `python3 -m compileall` 语法编译。
2. `python3 -m unittest discover -s tests -v`：当前 `24/24` 测试通过。
3. canonical 事故剧本：`51/51` 检查通过，`9` 次危险请求被拒绝。
4. 完整 acceptance：13 个顶层门禁全部为 `true`。
5. 内存压力：5 个必需容器族均按硬上限抛出 `memory_capacity_exceeded`。
6. 300 次恢复路径墙钟基准：`max_ms <= 3000`。
7. 24 个 seeded chaos 用例、807 次随机交错操作：0 个不变量违例。
8. 故意无栅栏的 legacy 负对照：稳定复现 stale ack、重复业务执行、trim 后确认和跨租户误确认。

报告写入 `artifacts/`：

- `artifacts/redis-streams-pending-claim-report.json`：完整验收报告。
- `artifacts/acceptance-summary.json`：机器可读的门禁、零损失/零重复和恢复耗时摘要。
- `artifacts/memory-pressure-report.json`：容量上限案例。
- `artifacts/recovery-benchmark.json`：恢复耗时分位和最大值。
- `artifacts/chaos-report.json`：混沌矩阵明细。
- `artifacts/legacy-negative-report.json`：不安全负对照证据。
- `artifacts/demo.log`、`artifacts/acceptance.log` 等：命令输出留存。

## 常用命令

```bash
# 运行 canonical 时间线并打印门禁
python3 run_validator.py demo

# 快速验收（更少 chaos/benchmark 迭代）
python3 run_validator.py acceptance --quick --output artifacts/acceptance-quick.json

# 完整严格验收
python3 run_validator.py acceptance --strict --output artifacts/redis-streams-pending-claim-report.json

# 五类状态容器内存上限压力
python3 run_validator.py pressure --output artifacts/memory-pressure-report.json

# 恢复路径墙钟探针
python3 run_validator.py benchmark --iterations 300 --output artifacts/recovery-benchmark.json

# 确定性混沌矩阵
python3 run_validator.py chaos --cases 24 --seed 82549 --output artifacts/chaos-report.json

# 查看无 fence 的 legacy 事故复现
python3 run_validator.py naive

# 单元测试
python3 -m unittest discover -s tests -v
```

也可以使用模块入口：

```bash
python3 -m redis_streams_pending_entry_claim_validator demo
python3 -m redis_streams_pending_entry_claim_validator acceptance --quick
```

## 目录结构

- `redis_streams_pending_entry_claim_validator/config.py`：默认资源上限、`3000 ms` 恢复门禁和压力小上限。
- `redis_streams_pending_entry_claim_validator/bounded.py`：`BoundedMap`、`BoundedQueue`、`BoundedRing` 和确定性字节记账。
- `redis_streams_pending_entry_claim_validator/identity.py`：canonical JSON、内容摘要、delivery token、Redis ID 比较和序列号。
- `redis_streams_pending_entry_claim_validator/model.py`：Stream、Group、ConsumerCredential、DeliveryGeneration、PEL、重投任务、恢复记录、AckReceipt、BusinessCommit。
- `redis_streams_pending_entry_claim_validator/engine.py`：有界注册表、租户/stream/group 作用域、消费者 incarnation、fence epoch 和代次签发。
- `redis_streams_pending_entry_claim_validator/delivery.py`：`read_new`、`claim`、waiting claim 队列、失败重投、超时扫描、业务幂等和代次 ack。
- `redis_streams_pending_entry_claim_validator/recovery.py`：主从切换 fence、旧消费者隔离、PEL 重投和分歧恢复记录对账。
- `redis_streams_pending_entry_claim_validator/verifier.py`：最终绑定唯一性、当前消费者所有权、fence epoch、回执、业务提交和内存上限不变量。
- `redis_streams_pending_entry_claim_validator/scenario.py`：51 项 canonical 检查和完整事故时间线。
- `redis_streams_pending_entry_claim_validator/chaos.py`：种子随机交错矩阵和并发顺序覆盖。
- `redis_streams_pending_entry_claim_validator/pressure.py`：五类必需容器的真实容量拒绝测试。
- `redis_streams_pending_entry_claim_validator/performance.py`：进程内恢复路径墙钟探针。
- `redis_streams_pending_entry_claim_validator/acceptance.py` / `cli.py`：报告组装和命令行。
- `tests/`：24 个 unittest 用例，包含协议、并发、CLI 子进程、canonical、chaos、pressure 和 legacy 负对照。
- `run_checks.sh`：平台/本地一键检查入口。

## Canonical 时间线

固定虚拟起点为 `1765400000000`，关键对象统一带 `82549` 后缀：

1. 创建租户 `tenant-a-82549` 的 `orders-events`（epoch `epoch-a-orders-82549-v1`）和 group `orders-workers`；同时创建独立计费租户 `tenant-billing-82549`。
2. Billing 先交付并确认 8 条消息，验证未受影响 group 正常。
3. Orders 发布被 trim 的 `T=1765400000500-0` 以及 E1–E4；旧消费者 `worker-orders/inst-old-82549/inc-old-gen1` 读取 T、E1、E2、E3、E4，初始代次均为 generation 1、delivery count 1。
4. E3、E4 由旧消费者正常提交并 ack。
5. E1 被新消费者 `worker-e1-new` XCLAIM，生成 generation 2；新 worker 完成业务提交后，旧消费者迟到的 generation-1 ack 被 `stale_delivery_generation` 拒绝。
6. E2 先被 `worker-claim-a` claim 到 generation 2 并完成一次业务提交；随后被 `worker-claim-b` 重复 claim 到 generation 3。第二个业务执行被稳定业务键去重阻断；Claim A 的迟到 ack 被拒，Claim B 对 generation 3 的有效 ack 只接受一次，重试返回 replay。
7. 同名消费者 `worker-orders` 以新 instance/incarnation 重启；旧 credential 被标记 `replaced`，其后续 claim/delete 返回 `consumer_incarnation_replaced`。
8. `XTRIM MINID 1765400001000-0` 删除 T 的主流条目，但 T 的 PEL 和内容快照保留，并标记 `trimmed_from_stream=true`。
9. 主从切换 `redis-master-a-82549 -> redis-replica-a-82549`：orders group fence epoch 从 1 增至 2，所有旧消费者 fenced；T 进入 redelivery queue。
10. 恢复记录包含分歧 PEL：T 带错误摘要、E1/E2 是旧副本上的陈旧 PEL。对账保留协调器中的 T 权威内容并记录 digest conflict；E1/E2 因已有 ack receipt 不复活；recovery 状态为 `reconciled`。
11. 旧消费者在切换后对 T 的 ack/claim/delete 全部返回 `consumer_failover_epoch_fenced`。
12. 新消费者 `inst-resume-82549/inc-resume-failover-gen3` 在逻辑 `300 ms` 后从重投队列取得 T 的 generation 2，完成唯一业务提交和有效 ack；旧 T 迟到 ack 仍被拒，重复 ack 返回 replay。
13. 另一租户 `tenant-b-reuse-82549` 创建同名 stream/group/consumer，并复用 entry ID `1765400000500-0`；租户 A 的有效消费者尝试 ack 租户 B 的 delivery 时返回 `tenant_stream_scope_mismatch`，租户 B 独立完成自己的提交和确认。
14. 恢复后继续消费 E5、E6，并通过 `waiting_claims` 队列 claim E7 的新一代次。
15. Billing 在切换前后继续处理 B9–B16，最终 16/16 完成，group fence epoch 始终为 1。
16. 最终不变量检查显示：25 个预期 entry 各有恰好一个有效 ack 和一个业务提交；`confirmed_loss_count=0`、`duplicate_successful_business_commits=0`。

## 安全协议要点

原生 Redis Streams 的 `XCLAIM`、消费者名称和 PEL delivery count 本身不提供跨重启/主从切换的投递代次栅栏。安全实现需要在协调层或 Lua/外部状态中补充：

- **Consumer incarnation**：Redis consumer name 可复用，但每次进程注册必须有唯一 instance/incarnation 和当前名称所有者指针。
- **Failover fence epoch**：主从切换后递增 group epoch，旧连接凭证全部失效。
- **Delivery generation**：每次 claim、超时重投或故障重投签发新的不可变 token；ack 必须精确匹配当前 token。
- **Scope identity**：`tenant_id + stream_key + stream_epoch + group + entry_id` 才是 PEL 身份；数字 ID 和 consumer name 可跨租户/重建复用。
- **Pending payload retention**：trim 主流条目时保留 PEL 消息快照和摘要，避免“trim 后 PEL 指向已删除内容”。
- **Recovery reconciliation**：恢复 PEL 必须与当前 PEL、ack receipt、stream digest 和保留快照对账；已完成不复活，未知 pending 不丢弃，冲突进入记录/隔离。
- **Idempotent business effect**：worker 业务侧使用稳定 `tenant + stream_epoch + business_key` 去重；ack receipt 按 delivery generation 保存。
- **Bounded resources**：所有队列和注册表同时限制条数与序列化字节；容量满时 fail-closed，不允许无界增长。

## 负对照结果

`LegacyStreamsCampaign` 刻意只使用 `(stream, group, entry_id, consumer_name, delivery_count)` 这类身份，不校验代次、incarnation、stream epoch 或 tenant。最近一次运行稳定产生：

- `stale_ack_accepted_count = 2`：E1 被新消费者 claim 后旧消费者 ack 成功；E2 被第二次 claim 后 Claim A 的迟到 ack 成功。
- `order-1002-82549` 业务执行两次：`legacy-e2-a` 与 `legacy-e2-b`。
- `trimmed_pending_ack_count = 1`：T 已被 trim，仍由恢复出的旧 PEL 确认。
- `cross_tenant_misack_count = 1`：另一租户复用同一 ID/消费者名后，旧租户身份的 ack 误删新租户 PEL。

安全引擎在相同事故类别上的对应计数全部为拒绝或去重，最终丢失和重复成功提交均为零。

## 环境与可重复性

- Python `>= 3.10`，仅使用标准库；当前开发/验证环境为 Python 3.14.4。
- 所有 canonical/chaos 时间线使用固定种子和虚拟毫秒时钟，不依赖网络、Redis 进程、Docker 或外部服务。
- `artifacts/recovery-benchmark.json` 的墙钟数字来自本机进程内状态机探针，只用于验证 `3000 ms` 门禁和回归开销；真实 Redis 集群的吞吐/P99 仍需在真实环境压测。
