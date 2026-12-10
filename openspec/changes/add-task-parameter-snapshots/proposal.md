<!-- SPDX-License-Identifier: Apache-2.0 -->

## Why

排查历史任务时，需要同时查看该次运行的 DAG `json_conf` 与 `algo_operators/configs/` 算子 YAML。当前共享触发配置、DAG 默认值和算子发布包可能已改变，仅显示当前配置或日志无法可靠还原本次执行使用的参数。

## What Changes

- 在任务实例页面添加与 Ray Dashboard 同级的“任务参数”Tab，分区只读展示 DAG JSON 参数与本次实际引用的算子 YAML。
- 将两类参数保存为任务执行尝试的持久化快照，绑定 `dag_id/run_id/task_id/map_index/try_number`；重试、清理后重跑和动态映射分别隔离。
- 记录本次提交的 `json_conf`、运行时解析后的有效 JSON 配置，以及实际加载的原始 YAML 和覆盖后的有效配置，明确标注来源、采集时间和内容指纹。
- 参数从运行时采集，而非查看页面时回读当前配置；后续修改共享触发配置或算子包不得改变历史快照。
- 支持部分采集、无快照和采集失败的明确展示；不以当前配置补造旧记录。
- 沿用现有 Ray Dashboard/Progress 固定 token 上报契约，仅在既有 POST ingestion 路径内扩展参数快照载荷，读取沿用任务实例授权。

## Capabilities

### New Capabilities

- `task-parameter-snapshots`: 按任务尝试保存 DAG JSON 与算子 YAML 的不可变参数快照，并通过授权 API 和任务参数 Tab 查看。

### Modified Capabilities

无。现有 Ray Dashboard/Progress 行为与共享触发配置语义保持兼容。

## Impact

- Airflow Core：新增参数快照持久化模型、迁移、Execution API ingestion 载荷处理及任务实例参数读取 API。
- Airflow UI：任务页签、路由、尝试选择器联动、JSON/YAML 只读查看与中英文文案；API 客户端按生成流程更新。
- `airflow_dags` 集成：`BasePipelineDAG`/`ConfigurableAlgoOperatorDAG` 捕获本次 JSON，Ray driver 在实际配置加载与覆盖位置捕获 YAML；跨仓集成作为后续实施依赖列入任务，不在本提案阶段改动外部仓库。
- `algo_operators`：以实际运行的发布包中引用的配置为数据来源；仅在现有配置加载接口无法暴露快照时评估最小接口适配。
- 新增数据库存储和相关回归测试，不新增通用依赖，不回填无法可靠重建的历史参数。
