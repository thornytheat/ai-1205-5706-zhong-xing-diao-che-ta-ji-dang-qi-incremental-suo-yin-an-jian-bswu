# 规格与数学契约 (`docs/SPEC.md`)

## 1. 输入数据契约与区间语义

- **半开调度区间（`ScheduleWindow`）**：所有可用档期、锁定区间与安全停机墓碑均采用半开区间 `[start_ts, end_ts)`（UTC Unix 秒，`int`）。合法区间必须满足 `end_ts > start_ts`；零长或倒挂区间被拒绝并记录原因码 `INVALID_HALF_OPEN_INTERVAL`。两区间相交当且仅当 `a.start_ts < b.end_ts and b.start_ts < a.end_ts`；相邻区间 `[t0, t1)` 与 `[t1, t2)` 不冲突且可直接合并。
- **事件优先级仲裁**：同台设备发生区间重叠时，按确定性键 `(priority, -event_ts, -seq_id, event_id)` 升序裁决（`priority` 数值越小优先级越高），完全独立于输入到达顺序，并生成 `IngestConflict(reason_code="PRIORITY_PREEMPTION")`。
- **安全生效窗口重叠**：同一吊车若存在多个生效窗口相交的安全规则（如 LMI 校验到期与风速超限规则窗口重叠），系统按最高 `severity` 裁决主规则、合并 `reason_codes` 并取最严风级上限 `min(wind_grade_threshold)`，同时输出 `SafetyWindowConflict(reason_code="OVERLAPPING_SAFETY_WINDOW")`。

## 2. 载荷曲线与多路召回评分公式

### 2.1 工作幅度额定起重量插值

给定升序载荷表 `[(r_0, Q_0), ..., (r_{m-1}, Q_{m-1})]` 与目标作业幅度 `r`：
- 若 `r < r_0`：返回 `Q_0`；
- 若 `r > r_{m-1}`：超幅返回 `0.0`（不可调遣）；
- 若 `r_i <= r <= r_{i+1}`：

$$Q(r) = Q_i + \frac{r - r_i}{r_{i+1} - r_i} (Q_{i+1} - Q_i)$$

### 2.2 异构多路信号与融合（Z-Score + RRF + IPS）

对通过物理幅重、半开档期包含与安全墓碑检查的候选吊车 $i$：
1. **幅重裕度**：$m_i = \frac{Q_i(r) - Q_{\text{req}}}{\max(1.0, Q_{\text{req}})}$
2. **跨城调遣距离衰减**：$d_i = \exp\left(-\frac{\text{Haversine}(i, q)}{H_{1/2}}\right)$
3. **属具配置 BM25**：$b_i = \sum_{t \in q} q_t \cdot \ln\left(1 + \frac{N - \text{df}_t + 0.5}{\text{df}_t + 0.5}\right) \cdot \frac{\text{tf}_{i,t}(k_1 + 1)}{\text{tf}_{i,t} + k_1 (1 - b + b \cdot \frac{|D_i|}{\text{avgdl}})}$

各通道分别计算 Z-Score（零方差安全归零）与倒数秩融合 $\text{RRF}_c(i) = \frac{1}{k_{\text{rrf}} + \text{rank}_c(i)}$，并引入逆倾向加权纠偏 $w_{\text{ips}}(i) = \min(4.0, \text{pos}_i^\gamma)$：

$$S_i = \left(0.55 \cdot (k_{\text{rrf}} + 1) \sum_c \tilde{w}_c \text{RRF}_c(i) + 0.45 \cdot \sigma\left(\sum_c \tilde{w}_c z_{c,i}\right)\right) \cdot \left(1 + 0.15 \ln(1 + \max(0, w_{\text{ips}}(i) - 1))\right)$$

该融合形式对任意单通道正比例常数缩放保持排序严格不变。

### 2.3 数值稳定概率校准与误差容限

给定融合得分或原始 Logits 向量 $x$ 与温度 $T > 0$，先计算 $x_{\max} = \max_j (x_j / T)$：

$$\text{LogSumExp}(x / T) = x_{\max} + \ln \sum_j \exp(x_j / T - x_{\max}), \quad p_i = \exp(x_i / T - \text{LogSumExp})$$

相对 50 位精度 `decimal.Decimal` 参考基线（Oracle），最大绝对误差满足 `atol < 1e-6`，且在极端输入 `±500` 下无 `NaN`/`Inf`。

### 2.4 检索排序评估与空正样本语义

- 当查询 `relevant_crane_ids` 非空时计算 `NDCG@K`、`MRR`、`Recall@K`，状态记为 `OK`（无候选时为 `NO_CANDIDATES`）。
- 当查询 `relevant_crane_ids` 为空时，禁止除零或输出虚高分值：返回 `status="EMPTY_RELEVANT"`、各指标为 `0.0`，并在批次汇总中剔除空集查询分母、单列 `empty_relevant_count`。

## 3. 世代切换、缓存失效与账本不变量

- **SQLite WAL 乐观锁**：`yard_epoch_switcher` 在 `BEGIN IMMEDIATE` 写锁内校验 `active_epoch_id == expected_epoch`；陈旧提交抛出 `StaleEpochError`（HTTP 409）并立即 `ROLLBACK`。
- **世代与配置缓存键**：`tonnage_postings_seg`、`jib_lock_tombstone` 与 `lift_radius_retriever` 的缓存均绑定 `(epoch_id, config_hash)`，任一世代推进/回滚或超参变更即触发缓存失效重算。
- **只读容器回退**：若首选运行目录不可写（例如 `/work:ro`），`core/yard_wal.py` 自动回退至系统临时目录下的哈希隔离目录。
- **哈希链账本**：`crane_epoch_receipt` 逐条链接 `prev_receipt_hash -> receipt_hash`（SHA-256），保证世代单调递增与撤排清单可核验。
