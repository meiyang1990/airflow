<!-- SPDX-License-Identifier: Apache-2.0 -->

## Context

2026-12-11 用户澄清：不是触发时保存；任务运行起来后取得参数再保存。快照属于任务实例，而非运行尝试。该口径替代原先按 try_number 保存与展示的设计。

## Goals / Non-Goals

- 运行时实际采集 submitted/effective JSON、YAML 原文及覆盖后的 effective 内容；不以当前共享配置或 Airflow 本地同名 YAML 回填历史。
- 每个 dag_id/run_id/task_id/map_index 只有一个实例快照，retry/clear 共用它；不同映射、任务和 DagRun 分别隔离。
- 保留已保存参数，允许未完成组件继续补齐，状态可由 pending/failed 升级 captured。
- 不修改任务触发流程、实际执行参数、指标计算或认证方式。

## Decisions

### 1. 独立实例表及保全历史的迁移

TaskParameterSnapshot 使用 task_instance_parameter_snapshot 表，四列身份为主键，不含 try_number。通过任务实例复合外键级联删除。旧 task_parameter_snapshot 映射为 TaskAttemptParameterSnapshot 并保持原始数据。

迁移 e14f9927d321 按原尝试顺序读取每个任务实例，保留已完成组件和首次文件内容，为 pending/failed 组件合并后续缺失文件与状态。相同文件的来源、路径和 scope 确定身份。已知 submitted/effective JSON 值保持首次内容。合并执行总文件数和字节限制，超限保留先前内容并标记失败，原始数据仍留在旧表。不得据当前配置重建历史。

### 2. 运行时写入与补齐

沿用 POST /execution/task-instances/{task_instance_id}/ray-dashboard/ingest 的 parameter_snapshot 载荷。父任务行锁和实例主键保护并发写入。try_number 只用于当前尝试授权和拒绝过期写入，不用于选择参数记录。

JSON 首次保存已知 submitted/effective 值后不允许替换；submitted_present 未填写也不能替换已有非 null 的 submitted（包含空对象、空列表、false、0 和空字符串）。明确标记已提供的 null 仍作为已知值保护。YAML 组件级 effective 同样不可替换；原组件缺失的部分可补齐。成功组件的相同重传幂等，内容冲突返回 409。迁移与运行时使用相同的已有值保护规则；迁移保留早期记录的值并补齐状态和缺失字段，原始记录不变。

YAML 文件存在即保留首次内容；没有组件级字段需要补齐的重复 pending 片段直接成功，不重复脱敏、计算指纹、更新时间或写库；存在缺失的组件级字段时仍执行补齐。未完成组件可增加缺失文件，后续 captured 清除失败状态并展示完整记录。成功组件不可增加另一套文件。

source_try_number 保留为旧生产端兼容字段，不再复制前一次记录或改写来源，因为所有尝试已经共享同一实例快照。当前尝试校验和无效来源尝试拒绝逻辑仍保留。

### 3. 公共读取与 UI

GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/parameters/json_conf 返回身份、版本、sanitized 和 json_conf 组件。

GET 同一前缀的 parameters/operator_yaml 返回身份、版本、sanitized 和 operator_yaml 组件。

两个接口无需 try_number，直接读取实例表，不扫描或选择尝试记录。沿用任务实例读取权限并再次脱敏。未采集返回 null，任务不存在返回 404。原聚合接口保留请求兼容性，但读取同一实例快照。

任务参数 Tab 并行请求两个接口，以四列实例身份作为缓存键并验证两份响应身份；无尝试选择器。直接中文文案，继续提供 JSON/YAML 格式化、高亮、行号、限高滚动和复制。

### 4. 版本与认证

新增 2026-12-11 Execution API 行为版本并按流程生成 Task SDK 模型；新旧版本载荷结构兼容。固定 token 仍只用于原 POST ingestion，任务 Pod 无需 JWT 签名材料。不同参数绑定语义不影响 Dashboard/Progress 的按尝试身份及凭证拒绝测试。

## Deployment and rollback notes

先升级数据库至 e14f9927d321，再发布完整源码构建的 API/UI。原尝试表保持不动。降级不会还原新版本期间新增的实例级记录到旧尝试表；需要回滚应用时应优先保留数据库表，避免丢失新记录。此次不执行生产部署、数据删除或真实业务重算。
