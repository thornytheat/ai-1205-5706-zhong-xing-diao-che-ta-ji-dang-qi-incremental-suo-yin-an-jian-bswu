> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 重型吊车塔机档期增量索引与安检撤排回滚 (`crane_yard_index`)

面向基建吊装设备跨城调遣的纯 Python 3.11 标准库搜索引擎与世代状态管理库。核心处理对象为 50t–1200t 汽车吊、全地面吊、履带吊及动臂塔机的跨城可用档期增量流与吨位/臂长/副臂倒排索引；输出零冲突可调遣吊车世代指针及力矩器（LMI）失检撤排回滚清单。

## 系统架构（8 个物理独立领域子包）

1. `boom_fleet_ingest`：跨城吊车档期增量流解析，严格半开区间 `[start_ts, end_ts)` 与顺序无关优先级仲裁。
2. `tonnage_postings_seg`：按 `(city_code, tonnage_bucket, boom_tier, jib_tier)` 构建增量倒排段，含载荷曲线线性插值、中英文属具分词与世代配置缓存绑定。
3. `jib_lock_tombstone`：力矩限制器（LMI）标定过期、风级停机阈值与副臂锁死安全墓碑编译，显式标记重叠生效窗口。
4. `yard_epoch_switcher`：基于 SQLite WAL `BEGIN IMMEDIATE` 事务锁的乐观世代指针切换与只读挂载临时目录回退。
5. `lift_radius_retriever`：跨城幅度载荷与属具 BM25 多路召回，结合 Z-Score、RRF 与 IPS 曝光纠偏融合、稳定 LogSumExp/Softmax 概率校准及空相关集安全 NDCG/MRR 评估。
6. `moment_fault_rollback`：力矩器异常突发撤排，生成可落盘原子回滚清单并通过乐观锁切换世代指针。
7. `crane_epoch_receipt`：SHA-256 哈希链式 SQLite WAL 与原子 JSON 世代回执账本及单调性审计。
8. `gust_bulletin_ledger`：气象站预报/更正/撤回与紧急停机销号台账，顺序无关解析为逐段风级裁定，缺报时段停派封闭，安检版本单调递增并绑定查询缓存。

## 快速运行（零第三方依赖）

### 本地测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

### CLI 演示与退化场景核验

```bash
PYTHONPATH=src python3 -m crane_yard_index.cli demo
PYTHONPATH=src python3 -m crane_yard_index.cli degraded
PYTHONPATH=src python3 -m crane_yard_index.cli weather
```

### HTTP API 服务（默认容器端口 `8000`，宿主机端口 `18606`）

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18606/healthz
curl -s http://127.0.0.1:18606/routes
curl -s -X POST http://127.0.0.1:18606/api/v1/cranes/pipeline/demo
```
