# 架构与核心设计 · 重型吊车塔机档期增量索引与安检撤排回滚 (`crane_yard_index`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：面向 50t–1200t 基建吊装设备的跨城可用档期增量流，构建吨位/臂长/副臂倒排段与力矩器（LMI）安检墓碑索引，以 SQLite WAL `BEGIN IMMEDIATE` 乐观锁切换并传播世代指针 `(epoch_id, config_hash)`，在多路幅重-距离-BM25 检索中应用 Z-Score/RRF/IPS 融合与稳定 LogSumExp 概率校准，并支持 LMI 失检撤排回滚清单生成。
- **业务场景**：工程机械调度检索后端工程师验证跨城档期并发更新、安全规则重叠生效、多路分数融合抗放缩及异常撤排回滚的正确性。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `吊车档期增量解析` | 解析跨城吊车档期增量并执行顺序无关优先级仲裁 | `src/crane_yard_index/boom_fleet_ingest/contracts.py` `src/crane_yard_index/boom_fleet_ingest/fleet_stream.py` `src/crane_yard_index/boom_fleet_ingest/service.py` | `tests/test_boom_fleet_ingest.py` |
| `吨位臂长倒排段` | 按城市/吨位/主臂/副臂分桶建段并线性插值载荷曲线 | `src/crane_yard_index/tonnage_postings_seg/contracts.py` `src/crane_yard_index/tonnage_postings_seg/boom_segment.py` `src/crane_yard_index/tonnage_postings_seg/service.py` | `tests/test_tonnage_postings_seg.py` |
| `安检墓碑门控` | 编译 LMI 过期、风级阈值与副臂锁死半开停机墓碑 | `src/crane_yard_index/jib_lock_tombstone/contracts.py` `src/crane_yard_index/jib_lock_tombstone/safety_tombstone.py` `src/crane_yard_index/jib_lock_tombstone/service.py` | `tests/test_jib_lock_tombstone.py` |
| `世代指针切换器` | 通过 SQLite WAL 写锁乐观推进或回退世代指针 | `src/crane_yard_index/yard_epoch_switcher/contracts.py` `src/crane_yard_index/yard_epoch_switcher/epoch_router.py` `src/crane_yard_index/yard_epoch_switcher/service.py` | `tests/test_yard_epoch_switcher.py` |
| `幅度载荷检索融合` | 执行幅重/距离/BM25 多路召回融合、校准与指标评估 | `src/crane_yard_index/lift_radius_retriever/contracts.py` `src/crane_yard_index/lift_radius_retriever/radius_matcher.py` `src/crane_yard_index/lift_radius_retriever/service.py` | `tests/test_lift_radius_retriever.py` |
| `力矩器撤排回滚` | 识别 LMI 异常突发并生成撤排清单与紧急安全规则 | `src/crane_yard_index/moment_fault_rollback/contracts.py` `src/crane_yard_index/moment_fault_rollback/fault_reverter.py` `src/crane_yard_index/moment_fault_rollback/service.py` | `tests/test_moment_fault_rollback.py` |
| `世代回执账本` | 追加 SHA-256 哈希链式回执并校验世代单调性 | `src/crane_yard_index/crane_epoch_receipt/contracts.py` `src/crane_yard_index/crane_epoch_receipt/dispatch_ledger.py` `src/crane_yard_index/crane_epoch_receipt/service.py` | `tests/test_crane_epoch_receipt.py` |
| `气象预报台账` | 接收气象站预报更正/撤回与紧急停机销号，顺序无关解析逐段风级并裁定吊装支撑时段 | `src/crane_yard_index/gust_bulletin_ledger/contracts.py` `src/crane_yard_index/gust_bulletin_ledger/bulletin_resolver.py` `src/crane_yard_index/gust_bulletin_ledger/service.py` | `tests/test_gust_bulletin_ledger.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 多条调度/锁定事件同区间重叠：显式 `(priority, -event_ts, -seq_id, event_id)` 仲裁并输出冲突记录 | `src/crane_yard_index/boom_fleet_ingest/fleet_stream.py:140` | `tests/test_boom_fleet_ingest.py::TestBoomFleetIngest::test_priority_arbitration_order_invariant` |
| INV-02 | 相邻档期衔接与零长退化窗口：统一半开区间 `[start_ts, end_ts)` 校验与切分累计 | `src/crane_yard_index/boom_fleet_ingest/fleet_stream.py:36` | `tests/test_boom_fleet_ingest.py::TestBoomFleetIngest::test_half_open_adjacent_windows_sum_without_overlap` |
| INV-03 | LMI 标定与风级停机窗口重叠：半开墓碑窗口按边界切分合并并标记 `OVERLAPPING_SAFETY_WINDOW` | `src/crane_yard_index/jib_lock_tombstone/safety_tombstone.py:81` | `tests/test_jib_lock_tombstone.py::TestJibLockTombstone::test_overlapping_safety_windows_emit_explicit_conflict` |
| INV-04 | 多线程并发切换或回滚世代：`BEGIN IMMEDIATE` 内校验世代并抛出 `StaleEpochError`（HTTP 409） | `src/crane_yard_index/yard_epoch_switcher/epoch_router.py:125` | `tests/test_yard_epoch_switcher.py::TestYardEpochSwitcher::test_concurrent_writers_only_one_wins_epoch` |
| INV-05 | 极值融合 Logits（如 `±800`）指数运算：减去极大值 `max(x)` 稳定计算 LogSumExp 与 Softmax 并与 Decimal 对账 | `src/crane_yard_index/lift_radius_retriever/radius_matcher.py:94` | `tests/test_lift_radius_retriever.py::TestLiftRadiusRetriever::test_extreme_logits_stabilized_softmax_vs_decimal_oracle` |
| INV-06 | 查询无相关真值吊车或空候选集：显式标注 `EMPTY_RELEVANT` 并将空集剔除宏平均分母 | `src/crane_yard_index/lift_radius_retriever/radius_matcher.py:179` | `tests/test_lift_radius_retriever.py::TestLiftRadiusRetriever::test_empty_relevant_cranes_safe_metrics` |
| INV-07 | 异构幅重/距离/BM25 直接线性相加：Z-Score 校准 + RRF 秩融合 + IPS 逆倾向位置纠偏 | `src/crane_yard_index/lift_radius_retriever/radius_matcher.py:143` | `tests/test_lift_radius_retriever.py::TestLiftRadiusRetriever::test_channel_scaling_invariance_and_ips_debiasing` |
| INV-08 | 世代切换或超参修改后缓存陈旧：缓存键绑定 `(epoch_id, config_hash)` 并在变更时立即失效 | `src/crane_yard_index/tonnage_postings_seg/service.py:63` | `tests/test_tonnage_postings_seg.py::TestTonnagePostingsSeg::test_cache_invalidation_on_epoch_and_config_change` |
| INV-09 | 晚到旧预报覆盖已生效更正：全集合顺序无关解析，显式引用作废 + `issued_seq` 最大者优先 | `src/crane_yard_index/gust_bulletin_ledger/bulletin_resolver.py:139` | `tests/test_gust_bulletin_ledger.py::TestOrderIndependentResolution::test_late_old_forecast_cannot_overwrite_effective_correction` |
| INV-10 | 常规气象刷新误销紧急停机：应急车道独立解析，仅 `EMERGENCY_CANCEL` 可销号 | `src/crane_yard_index/gust_bulletin_ledger/bulletin_resolver.py:200` | `tests/test_gust_bulletin_ledger.py::TestEmergencyStopLane::test_emergency_stop_survives_routine_refresh_until_cancelled` |
| INV-11 | 预报撤回后缺报时段误派：逐段裁定覆盖缺口封闭停派，安检版本绑定查询缓存即时失效 | `src/crane_yard_index/gust_bulletin_ledger/bulletin_resolver.py:242` | `tests/test_gust_bulletin_ledger.py::TestDispatchQueryIntegration::test_retraction_stops_lift_even_when_just_dispatchable` |
