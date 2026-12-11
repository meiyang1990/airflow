<!-- SPDX-License-Identifier: Apache-2.0 -->

## Why

任务参数需要在运行时实际取得后保存，绑定任务实例，重试不应创建另一份参数快照。此前按 try_number 保存并在 GET 时选最早非空记录，会导致首次 pending/failed 的记录遮蔽后续补齐结果。

## What Changes

- 运行时通过既有 ingestion 保存 json_conf 和实际消费的算子 YAML；不在触发请求时采集，不替换任务执行配置。
- 快照绑定 dag_id/run_id/task_id/map_index，与 try_number 无关。已保存的 JSON 值和 YAML 文件不被后续重试覆盖，未采集或失败的组件可补全。
- 新增实例级快照表；增量迁移合并原尝试数据，保留原表用于历史保全和回滚。
- 分别提供 GET parameters/json_conf 和 parameters/operator_yaml；任务参数 Tab 使用两个接口、直接中文文案，无尝试次数选择器。
- 上报仍校验当前尝试及既有固定 token，固定 token 不开放到 GET。增加新旧 Execution API 版本回归。

## Capabilities

### New Capabilities

- task-parameter-snapshots: 在运行后采集并保存实例级 JSON/YAML 不可变快照，支持重试补齐及独立授权读取。

### Modified Capabilities

无。

## Impact

Airflow Core 模型、增量迁移、参数存储服务、公共 GET、Execution API 版本、UI 与生成客户端。生产端继续使用原载荷及固定 token，无需新增凭证或改动实际业务配置加载流程。
