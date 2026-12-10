# Feature Rollout Cohort Validator

纯 Python 标准库实现的**功能开关滚动发布安全参考模型 + 确定性验收器**。它把题面中的
“cohort 漂移、入口/后端/SDK 规则不一致、属性更新导致会话切组、重试重复开通/计费、
kill switch 后旧 worker 提交副作用、回滚状态分裂、补偿缺失、跨租户规则共享和无界内存”
落成可执行协议、并发测试和 SLO 门禁。

> **模拟声明**：所有 cohort 规则、配置代次、worker、资源、计费、延迟写入、撤销、退款、
> 等待队列和内存记账都是进程内确定性模型；不连接真实开关平台、云资源、计费系统或消息队列。
> 本仓库用于协议设计、回归测试和验收口径，不能直接控制现网。

## 一分钟运行

```bash
# 32 个 unittest：有界容器、cohort/代次、幂等、kill、回滚补偿、并发、CLI、性能
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 运行主事故剧本和朴素负对照，输出中文摘要
python3 -m feature_rollout_cohort_validator demo

# 纯 JSON demo，适合脚本/CI
python3 -m feature_rollout_cohort_validator demo --json \
  --output artifacts/feature-rollout-cohort-demo.json

# 完整验收：主剧本 + 内存边界 + 3 seed 混沌 + 性能门禁
python3 -m feature_rollout_cohort_validator acceptance --strict \
  --output artifacts/feature-rollout-cohort-acceptance.json

# 快速验收
python3 -m feature_rollout_cohort_validator acceptance --quick --strict

# 外部验收模板入口：生成 artifacts/validation-report.json
python3 validate.py

# 一键编译、测试、demo 和快速验收
./run_checks.sh
```

环境要求 Python 3.10+；开发验证环境为 Python 3.14.4，无第三方依赖。

## 题面要求到实现的映射

| 题面风险/强制要求 | 本仓库机制 | 验收证据 |
| --- | --- | --- |
| 开关同时控制分支、资源开通、计费和延迟写入 | `ConfigGeneration` 将三层 cohort 规则、flags、`ResourcePolicy` 和摘要绑定为不可变完整代次；所有副作用请求携带 `generation_id` 与 `bundle_digest` | `complete-immutable-config-generations`；21 个主剧本检查 |
| 滚动期入口、后端、SDK 使用不同 cohort 规则 | 每层规则都在同一 bundle 中完整保存；cohort 只由入口权威规则解析一次，签发 `ExecutionTicket`；后端/SDK 不得自行 hash 后决定路径 | `test_tampered_request_fails_ticket_validation`；安全 trace 中同一资源全部记录同一 cohort/代次 |
| 用户属性更新使同会话从实验组切回对照组 | 首次解析生成 `CohortAssignment` 并成为 session pin；属性更新只审计，不改变在途 pin；显式迁移必须 `force_new_epoch` 并写 `cohort_epoch_transition` | `test_attribute_update_does_not_flip_pinned_session`、`test_explicit_epoch_transition_is_audited` |
| 同一 rollout、会话、资源只能有一个稳定 cohort/完整代次 | `ResourceOwnership` 固定 `(tenant, rollout, session, cohort, generation, digest)`；新效果若改变血缘抛 `ResourceLineageError`；多个 epoch 只允许出现在显式迁移后 | `single-cohort-complete-generation-per-resource` |
| 已创建资源并计费，重试在新配置下再次执行 | `IdempotencyStore` 以租户内 `idempotency_key` + 请求指纹去重；已执行返回原记录；响应丢失为 `UNKNOWN` 时通过网关 `query` 对账，不再次调用外部适配器 | `test_unknown_outcome_is_reconciled_without_second_call`；主剧本 billing 首次提交后丢失，重试只对账 |
| 重复请求/回滚重试重复开通或重复计费 | 每个外部动作有确定性幂等键；同一键不同 payload 报 `IdempotencyConflict`；回滚按 `rollback_key + resource_key + decision` 生成键，已撤销资源直接跳过 | 并发 16 线程同键仅 1 次外部调用；`test_revocation_reconciliation_is_idempotent` |
| kill switch 后旧 worker 仍提交副作用 | kill 是单调 fence；执行器在幂等查询后、外部调用前检查权威 kill 状态；旧 worker 即使持有 G1 也由 central ledger/网关拒绝；kill fence 另做投递收敛 | `test_kill_switch_blocks_new_forward_effect_from_old_worker`；主剧本旧 worker 新键调用数为 0 |
| kill 后不能再产生新副作用 | `PROVISION/BILL/DELAYED_WRITE` 为 forward effects，kill 激活后新键一律 `REJECTED/KILL_SWITCH_ACTIVE`；已提交重试走幂等返回；撤销/退款属于受控 remediation，单独允许并记账 | `kill-switch-blocks-new-forward-effects` |
| 回滚时部分服务已撤销、另一些保留 | `ReconciliationReport` 逐资源处理 `revoke/compensate/retain`；已 `REVOKED` 的部分回滚资源跳过；未撤销资源幂等撤销；保留必须写 retention 记录和原因 | 主剧本四种终态；`test_already_revoked_partial_service_is_not_revoked_again` |
| 不可逆动作必须归属或补偿 | `ResourceOwnership.irreversible_action_keys`；不可逆资源进入 `COMPENSATED/ATTRIBUTED`，生成 `CompensationRecord`（退款/credit/manual ticket/attribution） | `irreversible-actions-attributed-or-compensated` |
| 配置切换后 3 秒内收敛 | 虚拟投递时钟驱动 ingress/backend/SDK 三个 delivery job；每次代次记录 `convergence_latency_ms`；门禁阈值 `3000ms` | 默认剧本最大切换收敛 `420ms`，kill fence `120ms`；3 个混沌 seed 均 ≤420ms |
| 正常吞吐保持基线 80% | 配对基准比较最简 flag/hash 基线与 pin/ticket/registry 防护热路径；多轮吞吐取最佳轮并保留中位数 | 完整报告最佳吞吐比约 `1.66`，快速套件约 `1.56`，门禁 `>=0.80` |
| 评估附加 P99 ≤ 2ms | `time.perf_counter_ns` 逐调用采样 P99；门禁同时检查安全路径 P99 和配对附加 P99 | 防护热路径 P99 约 `1–2 μs`，远低于 `2,000 μs` |
| cohort、资源归属、补偿记录、等待请求有真实内存上限 | `BoundedMap`/`BoundedQueue` 同时限制条目数和 `deep_size` 字节数，记录 current/peak/rejected/evicted；安全关键台账满时硬拒绝，LRU 仅用于可淘汰缓存 | `test_*_hard_limit`；紧限度下 cohort 8 条后拒绝、wait queue 恰好 3 项后拒绝 |
| 跨租户规则不能共享 | `RolloutPlatform.tenant(id)` 创建独立 `TenantRuntime`；cohort/config/idempotency/resource/compensation/queue/gateway 全部独立；规则解析 hash 含 tenant；聚合校验对象身份和键空间 | `test_tenants_have_independent_cohort_and_resource_identity`；`tenant-registries-and-rule-state-not-shared` |

## 核心协议

### 1. 不可变完整配置代次

`ConfigGeneration` 是一次发布的唯一完整快照，包含：

- `generation_id` / 单调 `generation_seq` / `parent_generation_id`；
- ingress、backend、SDK 三套 `CohortRule`（hash 桶、属性覆盖、salt、万分之一比例）；
- feature flags 和 `ResourcePolicy`（允许的副作用类型、可撤销资源类型）；
- 三层投递延迟和规范 JSON SHA-256 `digest`。

发布只原子替换 `TenantRuntime.active_generation_id`。旧代次对象保留在有界
`config_generations` 中，因此重试和在途请求可以继续验证其原始完整 bundle，而不会读到
半新半旧的全局可变配置。

### 2. Cohort 钉扎与显式 epoch

权威 cohort 只在会话首次进入时由 ingress 规则计算一次，并保存为
`CohortAssignment`。同一 session 的后续请求复用该 pin；用户属性更新只产生
`AttributeUpdate` 事件。若业务确实要求属性变化后重新分组，必须调用
`resolve_session(..., force_new_epoch=True)` 或新会话边界；系统保留旧 epoch、旧资源
归属和迁移事件，不允许静默翻转。

### 3. ExecutionTicket 与路径校验

入口为每个逻辑操作签发 `ExecutionTicket`，绑定：

`(tenant, rollout, session, request_id, idempotency_key, cohort, generation_id, bundle_digest, kill_fence_seq)`。

后端执行副作用前同时校验 request 与 ticket、保留的配置代次和 digest。任何 tier 自行
根据本地规则算出不同 cohort、使用缺失代次或篡改 digest，都会触发
`CohortMismatchError` / `GenerationMismatchError`。

### 4. 幂等、不确定结果与资源归属

副作用执行顺序为：

1. 校验租户、ticket 和不可变 bundle；
2. 按幂等键查找 `EffectRecord`，校验请求指纹；
3. kill fence 检查（新 forward effect）；
4. 创建 `RESERVED` 记录和/或 `ResourceOwnership`；
5. 调用模拟外部网关；
6. 成功写 `EXECUTED` 和外部 ID；响应丢失写 `UNKNOWN`；
7. 重试 `UNKNOWN` 时先查询外部适配器，确认已提交则对账为 `EXECUTED`，不再调用。

资源 ID 由 `(tenant, rollout, resource_key)` 的摘要确定性生成。一个资源的开通、计费、
延迟写入、撤销和补偿都链接到同一 `ResourceOwnership` 与 cohort/代次。

### 5. Kill switch fence

`activate_kill()` 单调增加 `fence_seq` 并置 `active=True`。权威台账在执行前检查该状态，
所以即使旧 worker 尚未收到投递、仍持有 G1 配置并直接提交，新的 forward effect 也不会
到达外部网关。kill fence 的虚拟投递时间单独计入收敛样本。

撤销、退款和补偿是回滚 remediation，不是新的业务副作用；它们必须引用原资源的
cohort/代次血缘，并使用独立 rollback generation 作为控制代次记录。

### 6. 回滚对账与补偿

`reconcile_rollback(generation, plan, rollback_key)` 对每个资源显式决策：

- `revoke`：已撤销则跳过；否则用确定性键执行幂等撤销；
- `compensate`：创建/复用 `CompensationRecord`，执行退款或人工工单；
- `retain`：记录保留原因，不产生外部撤销调用。

同一 `rollback_key` 重复运行时，所有效果键和补偿键都命中台账；第二次运行的新增网关调用
为 0。

### 7. 有界内存和租户隔离

默认硬上限：

| 结构 | 条目上限 | 字节预算 | 溢出策略 |
| --- | ---: | ---: | --- |
| cohort assignments | 20,000 | 64 MiB | 硬拒绝 |
| active session pins | 20,000 | 16 MiB | 硬拒绝 |
| config generations | 256 | 16 MiB | 硬拒绝 |
| idempotency records | 100,000 | 64 MiB | 硬拒绝 |
| resource ownership | 50,000 | 64 MiB | 硬拒绝 |
| compensation records | 20,000 | 32 MiB | 硬拒绝 |
| waiting requests | 1,024 | 4 MiB | 队列拒绝/背压 |

字节数由 `deep_size` 递归统计实际 Python 对象图；共享 Enum/类型按单例处理。安全关键
台账不做静默淘汰，容量不足时抛出 `CapacityExceeded` 或返回 blocked/rejected。

## 代码结构

```text
feature_rollout_cohort_validator/
  model.py        # 枚举、不可变配置/ticket/请求、资源归属、补偿、RuntimeLimits
  hashing.py      # canonical JSON、SHA-256、确定性 cohort bucket
  bounded.py      # deep_size、BoundedMap、BoundedQueue
  stores.py       # Cohort/Idempotency/Resource/Compensation 有界台账
  effects.py      # 模拟资源/计费/延迟写入/撤销/退款网关与 UNKNOWN 注入
  runtime.py      # TenantRuntime、RolloutPlatform、发布/投递、执行、kill、回滚对账
  naive.py        # 无 pin/无幂等/跨租户共享的朴素事故对照
  scenario.py     # 21 项主事故剧本和代次构造器
  verifier.py     # 不变量扫描与违规码
  chaos.py        # 多 seed 确定性混沌战役
  performance.py  # 配对吞吐和 P99 基准
  acceptance.py   # 验收报告、内存边界、混沌和 SLO 编排
  cli.py          # demo / benchmark / acceptance
tests/            # 32 个 unittest，含真实线程并发
validate.py       # 根目录入口
run_checks.sh     # 编译 + 测试 + demo + 严格快速验收
```

## 编程使用

```python
from feature_rollout_cohort_validator import RolloutPlatform, RuntimeLimits
from feature_rollout_cohort_validator.scenario import make_generation

platform = RolloutPlatform(RuntimeLimits())
tenant = platform.tenant("tenant-a")

generation = make_generation(sequence=1, tenant_id="tenant-a", phase="g1")
tenant.publish_generation(generation)
tenant.converge_config()

pin = tenant.resolve_session("sess-1", {"beta": "true"}, attribute_version=1)
ticket = tenant.issue_ticket(
    "sess-1", "request-1", "idem-provision-1", {"beta": "true"}, pin
)

request = ...  # 使用 feature_rollout_cohort_validator.model.EffectRequest
outcome = tenant.execute_effect(request, ticket)
assert outcome.status.value == "executed"
```

完整事故可直接运行：

```python
from feature_rollout_cohort_validator.scenario import run_safe_incident

result = run_safe_incident(seed=7)
assert result.ok
assert result.verification.ok
assert result.naive.all_pathologies_detected
```

## 校验违规码

安全校验器可能输出：

- `INCOMPLETE_CONFIG_GENERATION` / `MIXED_COHORT_OR_GENERATION_PATH`
- `COHORT_FLIP_WITHOUT_EPOCH`
- `DUPLICATE_EXTERNAL_SIDE_EFFECT`
- `FORWARD_EFFECT_AFTER_KILL_SWITCH`
- `COMPENSATION_OR_ATTRIBUTION_MISSING`
- `CONVERGENCE_DEADLINE_EXCEEDED`
- `MEMORY_BOUND_EXCEEDED` / `WAIT_QUEUE_BOUND_EXCEEDED`
- `CROSS_TENANT_STATE` / `SHARED_TENANT_RULE_OR_STATE` / `CROSS_TENANT_RESOURCE_COLLISION`

朴素对照剧本稳定复现 8 类问题：混合 tier cohort、会话翻转、重复开通、重复计费、kill 后
副作用、重复回滚撤销、缺失补偿和跨租户碰撞。

## 本次验收结果

最近一次完整 `acceptance --strict` 的机器报告位于
`artifacts/feature-rollout-cohort-acceptance.json`：

- `32/32` unittest 通过，包含 16 线程同幂等键并发测试；
- 主剧本 `21/21` 检查通过，平台校验 `0` violation；
- 朴素负对照 `8/8` pathology 被检出；
- 虚拟时钟最大配置收敛 `420ms`，kill fence 收敛 `120ms`，均远低于 `3000ms`；
- seed `7/42/101`、每 seed `120` 步混沌全部 `verification_ok=true`、`violation_count=0`；
- 紧限度内存检查中 cohort 达 `8/8` 后拒绝 16 次，等待队列恰好 `3/3` 后拒绝 21 次；
- 最近一次完整报告的最佳吞吐比为 `1.428`、中位数 `1.439`（门禁 `0.80`），防护热路径 P99 为 `1.443µs`（预算 `2000µs`）；共享主机竞争下仍有充足余量。

性能数字是本机 Python 进程内基准；接入真实服务时，应把 `performance.py` 的 guard
微基准替换为真实配置中心、数据库/台账、外部适配器和压测链路，并保留同一阈值与报告结构。

## 生产化映射

- `ConfigGeneration.digest` 映射到配置中心不可变版本内容哈希、规则包、flag 快照和
  三层路由策略；发布使用 CAS/原子指针，不做原地更新。
- `CohortAssignment` 映射到权威实验平台的 sticky assignment；属性事件进入版本化
  profile，会话 pin 写入请求上下文和持久化会话记录。
- `ExecutionTicket` 映射到短期签名 JWT/mTLS 元数据，后端校验 issuer、tenant、digest、
  deadline 和 fence。
- `IdempotencyStore` 映射到数据库唯一键/事务 outbox；`UNKNOWN` 必须通过外部系统
  幂等查询或对账任务恢复，不能盲目重放。
- `ResourceOwnership` 和 `CompensationRecord` 映射到资源台账、计费台账和补偿工单；
  不可逆动作必须有归属人、原因、金额和补偿状态。
- kill switch 使用分布式 fence/epoch 和快速推送；权威网关在执行前检查，旧 worker 的
  本地缓存只能优化体验，不能作为安全边界。
- `BoundedMap` 的条目/字节预算应替换为数据库容量、TTL、分页和配额；本仓库证明协议和
  溢出语义，不声称 Python 内存记账等于生产 RSS。
