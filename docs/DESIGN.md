# 系统设计文档 · 重型吊车塔机档期增量索引与安检撤排回滚（`crane_yard_index`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：面向 50t–1200t 基建吊装设备的跨城可用档期增量流，构建吨位/臂长/副臂倒排段与力矩器（LMI）安检墓碑索引，以 SQLite WAL `BEGIN IMMEDIATE` 乐观锁切换并传播世代指针 `(epoch_id, config_hash)`，在多路幅重-距离-BM25 检索中应用 Z-Score/RRF/IPS 融合与稳定 LogSumExp 概率校准，并支持 LMI 失检撤排回滚清单生成。
- 使用者与场景：工程机械调度检索后端工程师验证跨城档期并发更新、安全规则重叠生效、多路分数融合抗放缩及异常撤排回滚的正确性。
- **业务对象与输出**：对象：基建吊装设备跨城可用档期增量流与吨位臂长倒排索引；结果：零冲突可调遣吊车世代指针与力矩器失检撤排回滚清单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 吊车档期增量解析 | 解析跨城吊车档期增量并执行顺序无关优先级仲裁 | `POST /api/v1/cranes/ingest` | `src/crane_yard_index/boom_fleet_ingest/contracts.py` `src/crane_yard_index/boom_fleet_ingest/fleet_stream.py` `src/crane_yard_index/boom_fleet_ingest/service.py` | `tests/test_boom_fleet_ingest.py` |
| 吨位臂长倒排段 | 按城市/吨位/主臂/副臂分桶建段并线性插值载荷曲线 | `POST /api/v1/cranes/ingest` | `src/crane_yard_index/tonnage_postings_seg/contracts.py` `src/crane_yard_index/tonnage_postings_seg/boom_segment.py` `src/crane_yard_index/tonnage_postings_seg/service.py` | `tests/test_tonnage_postings_seg.py` |
| 安检墓碑门控 | 编译 LMI 过期、风级阈值与副臂锁死半开停机墓碑 | `POST /api/v1/cranes/safety` | `src/crane_yard_index/jib_lock_tombstone/contracts.py` `src/crane_yard_index/jib_lock_tombstone/safety_tombstone.py` `src/crane_yard_index/jib_lock_tombstone/service.py` | `tests/test_jib_lock_tombstone.py` |
| 世代指针切换器 | 通过 SQLite WAL 写锁乐观推进或回退世代指针 | `POST /api/v1/cranes/epoch/switch` | `src/crane_yard_index/yard_epoch_switcher/contracts.py` `src/crane_yard_index/yard_epoch_switcher/epoch_router.py` `src/crane_yard_index/yard_epoch_switcher/service.py` | `tests/test_yard_epoch_switcher.py` |
| 幅度载荷检索融合 | 执行幅重/距离/BM25 多路召回融合、校准与指标评估 | `POST /api/v1/cranes/retrieve` | `src/crane_yard_index/lift_radius_retriever/contracts.py` `src/crane_yard_index/lift_radius_retriever/radius_matcher.py` `src/crane_yard_index/lift_radius_retriever/service.py` | `tests/test_lift_radius_retriever.py` |
| 力矩器撤排回滚 | 识别 LMI 异常突发并生成撤排清单与紧急安全规则 | `POST /api/v1/cranes/rollback` | `src/crane_yard_index/moment_fault_rollback/contracts.py` `src/crane_yard_index/moment_fault_rollback/fault_reverter.py` `src/crane_yard_index/moment_fault_rollback/service.py` | `tests/test_moment_fault_rollback.py` |
| 世代回执账本 | 追加 SHA-256 哈希链式回执并校验世代单调性 | `GET /api/v1/cranes/receipts` | `src/crane_yard_index/crane_epoch_receipt/contracts.py` `src/crane_yard_index/crane_epoch_receipt/dispatch_ledger.py` `src/crane_yard_index/crane_epoch_receipt/service.py` | `tests/test_crane_epoch_receipt.py` |
| 气象预报台账 | 接收预报更正/撤回与紧急停机销号，顺序无关解析逐段风级并裁定吊装支撑时段 | `POST /api/v1/cranes/weather/bulletins` `POST /api/v1/cranes/weather/adjudicate` | `src/crane_yard_index/gust_bulletin_ledger/contracts.py` `src/crane_yard_index/gust_bulletin_ledger/bulletin_resolver.py` `src/crane_yard_index/gust_bulletin_ledger/service.py` | `tests/test_gust_bulletin_ledger.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 规则优先级冲突仲裁 | 多条调度/锁定事件同区间重叠；直觉处理易导致：按输入顺序覆盖导致打乱序列后结果不一致 | 显式 `(priority, -event_ts, -seq_id, event_id)` 仲裁并输出冲突记录 | `src/crane_yard_index/boom_fleet_ingest/fleet_stream.py:140` | `tests/test_boom_fleet_ingest.py::TestBoomFleetIngest::test_priority_arbitration_order_invariant` |
| 半开时间与数值区间边界 | 相邻档期衔接与零长退化窗口；直觉处理易导致：闭区间端点重复计入时长或静默接受零长窗口 | 统一半开区间 `[start_ts, end_ts)` 校验与切分累计 | `src/crane_yard_index/boom_fleet_ingest/fleet_stream.py:36` | `tests/test_boom_fleet_ingest.py::TestBoomFleetIngest::test_half_open_adjacent_windows_sum_without_overlap` |
| 版本生效时间窗重叠控制 | LMI 标定与风级停机窗口重叠；直觉处理易导致：后写规则覆盖前规则导致安全原因或风限丢失 | 半开墓碑窗口按边界切分合并并标记 `OVERLAPPING_SAFETY_WINDOW` | `src/crane_yard_index/jib_lock_tombstone/safety_tombstone.py:81` | `tests/test_jib_lock_tombstone.py::TestJibLockTombstone::test_overlapping_safety_windows_emit_explicit_conflict` |
| 并发更新乐观锁冲突拦截 | 多线程并发切换或回滚世代；直觉处理易导致：陈旧 `expected_epoch` 无条件覆盖新世代 | `BEGIN IMMEDIATE` 内校验世代并抛出 `StaleEpochError`（HTTP 409） | `src/crane_yard_index/yard_epoch_switcher/epoch_router.py:125` | `tests/test_yard_epoch_switcher.py::TestYardEpochSwitcher::test_concurrent_writers_only_one_wins_epoch` |
| 极端得分数值溢出稳定性 | 极值融合 Logits（如 `±800`）指数运算；直觉处理易导致：直接 `math.exp` 触发 `OverflowError` 或 `NaN` | 减去极大值 `max(x)` 稳定计算 LogSumExp 与 Softmax 并与 Decimal 对账 | `src/crane_yard_index/lift_radius_retriever/radius_matcher.py:94` | `tests/test_lift_radius_retriever.py::TestLiftRadiusRetriever::test_extreme_logits_stabilized_softmax_vs_decimal_oracle` |
| 空集与零正样本安全评测 | 查询无相关真值吊车或空候选集；直觉处理易导致：计算 `DCG / IDCG` 触发 `ZeroDivisionError` 或返回虚高 1.0 | 显式标注 `EMPTY_RELEVANT` 并将空集剔除宏平均分母 | `src/crane_yard_index/lift_radius_retriever/radius_matcher.py:179` | `tests/test_lift_radius_retriever.py::TestLiftRadiusRetriever::test_empty_relevant_cranes_safe_metrics` |
| 多路异构分数融合与位置纠偏 | 异构幅重/距离/BM25 直接线性相加；直觉处理易导致：BM25 常数放缩导致单一通道垄断排序及首屏偏置 | Z-Score 校准 + RRF 秩融合 + IPS 逆倾向位置纠偏 | `src/crane_yard_index/lift_radius_retriever/radius_matcher.py:143` | `tests/test_lift_radius_retriever.py::TestLiftRadiusRetriever::test_channel_scaling_invariance_and_ips_debiasing` |
| 版本与参数变更缓存自动失效 | 世代切换或超参修改后缓存陈旧；直觉处理易导致：继续命中旧分桶/旧墓碑/旧检索排序缓存 | 缓存键绑定 `(epoch_id, config_hash)` 并在变更时立即失效 | `src/crane_yard_index/tonnage_postings_seg/service.py:63` | `tests/test_tonnage_postings_seg.py::TestTonnagePostingsSeg::test_cache_invalidation_on_epoch_and_config_change` |
| 晚到旧预报覆盖已生效更正 | 气象站报文乱序/重放到达；直觉处理易导致：按到达顺序应用导致旧预报覆盖更正 | 全集合顺序无关解析：显式引用作废 + `issued_seq` 最大者优先 | `src/crane_yard_index/gust_bulletin_ledger/bulletin_resolver.py:139` | `tests/test_gust_bulletin_ledger.py::TestOrderIndependentResolution::test_resolution_independent_of_arrival_order` |
| 常规气象刷新误销紧急停机 | 例行预报整批刷新覆盖应急规则；直觉处理易导致：未销号的紧急停机被静默移除 | 应急车道独立解析，仅 `EMERGENCY_CANCEL` 可销号，跨车道引用忽略 | `src/crane_yard_index/gust_bulletin_ledger/bulletin_resolver.py:200` | `tests/test_gust_bulletin_ledger.py::TestEmergencyStopLane::test_emergency_stop_survives_routine_refresh_until_cancelled` |
| 预报撤回后缺报时段误派 | 撤回造成预报覆盖缺口；直觉处理易导致：沿用撤回前可派结果继续派车 | 逐段裁定覆盖缺口封闭停派，安检版本单调递增并绑定查询缓存 | `src/crane_yard_index/gust_bulletin_ledger/bulletin_resolver.py:242` | `tests/test_gust_bulletin_ledger.py::TestDispatchQueryIntegration::test_retraction_stops_lift_even_when_just_dispatchable` |

## 4. 核心不变式与一致性约束

- 数值精度不变量：稳定化 Softmax 在包含 `±800` 极值 Logits 上相对 50 位 `Decimal` Oracle 最大绝对误差 `< 1e-6`。
- 通道放缩不变性：任意单路原始分（如 BM25）乘以正比例常数 `1000.0` 后，Z-Score + RRF + IPS 融合得分与排序保持逐项一致。
- 顺序与并发不变量：乱序到达的同吊车档期事件经优先级仲裁后结果完全一致；并发世代提交仅单写入者胜出，哈希链账本保持单调递增且可检测篡改。

## 5. 运行边界与非目标范围

- 当前版本聚焦纯 CPU 离线跨城吊装档期索引与撤排决策，不接驳现场车载 CAN 总线实时串口协议与三维碰撞路径规划。
