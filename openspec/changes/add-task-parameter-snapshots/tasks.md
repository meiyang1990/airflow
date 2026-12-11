<!-- SPDX-License-Identifier: Apache-2.0 -->

**修订说明：** 1–8 为先前实施记录；2026-12-11 最新口径是运行后采集、任务实例绑定、重试共用，不在触发时保存。当前行为以第 9 节及修订后的设计/规范为准。

## 1. 运行配置采集契约

- [x] 1.1 核对 `airflow_dags` 普通/可恢复提交路径及 Ray driver 的 YAML 加载、引用和覆盖位置，明确 submitted/effective JSON 和 source/effective YAML 的采集点。
- [x] 1.2 定义带版本的组件载荷、完整任务尝试身份、状态、来源、采集时间、规范化指纹，以及字节/结构/文件数限额。
- [x] 1.3 确认历史尝试查询、clear/retry 尝试号和正式历史清理机制，记录跨仓接口及发布顺序。

## 2. 快照存储与生命周期

- [x] 2.1 新增任务参数快照模型与增量建表迁移，加入完整尝试唯一键及索引，遵循现有数据库兼容约定。
- [x] 2.2 实现分组件写入：成功内容不可变、相同重传幂等、JSON 不同内容冲突、YAML 文件存在即成功、并发竞争保护，以及 pending/failed 到 captured 的合法升级。
- [x] 2.3 实现落库前 JSON/YAML/URI 脱敏与内容指纹；确保错误和日志不泄露秘密值，超限不静默截断。
- [x] 2.4 接入任务历史/DagRun 删除清理；验证 clear/retry 与 Ray 指标保留期不会误删旧参数。

## 3. Execution API 与公共读取 API

- [x] 3.1 在既有 POST ray-dashboard ingest 增加可选 typed `parameter_snapshot`，支持仅参数组件上报，兼容旧载荷且不伪造 Ray 数据可用性。
- [x] 3.2 复用固定 token 和当前尝试身份验证，拒绝错误任务、过期尝试、缺失/非法凭证；保持固定 token 仅适用于既有 POST 路径。
- [x] 3.3 新增按完整身份和显式 `try_number` 查询参数的公共端点，沿用任务实例读取授权，区分无快照、部分成功与不存在的任务/尝试。
- [x] 3.4 按仓库生成工作流更新 OpenAPI 和客户端产物，不手改生成文件。

## 4. 运行时生产端集成（airflow_dags）

- [x] 4.1 阅读目标仓库指引，在 `BasePipelineDAG`/`ConfigurableAlgoOperatorDAG` 最终提交前采集本次 submitted/effective JSON，覆盖普通与可恢复提交路径及空配置。
- [x] 4.2 在 Ray driver 实际配置消费点捕获同一份已加载 YAML 与覆盖后的有效结构，记录实际引用文件的顺序、来源和版本；禁止回读 Airflow 同名本地文件作为替代。
- [x] 4.3 通过现有 ingestion client 发送两个组件，传递同一任务尝试身份和部署固定 token，加入有界重试与脱敏错误，保持现有任务成败语义。
- [x] 4.4 如现有加载接口无法提供有效配置，在 `algo_operators` 权威源码仓库评估并实现最小适配；若需大范围跨包重构先取得确认。

## 5. 任务参数 Tab

- [x] 5.1 新增与 Ray Dashboard 平级的 `task_parameters` 路由、页签及中英文文案，独立于 Ray 数据可用性。
- [x] 5.2 实现只读 JSON/YAML 查看、提交值与有效值区分、多 YAML 文件选择，以及尝试号、来源、采集时间、指纹和脱敏提示。
- [x] 5.3 使用完整尝试身份作为缓存键并验证响应身份；切换时移除旧内容，处理加载、无快照、部分成功、无适用 YAML、采集失败和无权限状态。

- [x] 5.4 复用已注册 JSON/YAML 语法的高亮组件，适配格式化、行号、亮暗主题、滚动与复制；兼容字符串 JSON 及无效文本。

## 6. 回归与交付验证

- [x] 6.1 添加数据库/API 测试：映射和重试隔离、并发幂等/冲突、组件补齐、授权、历史读取、脱敏、载荷限额、清理及旧记录空态。
- [x] 6.2 添加生产端测试：字符串/对象/空 JSON、远端重载与 workflow 解析、operator_params/stage 覆盖、实际包与本地 YAML 不同、多文件、提交失败和采集重试。
- [x] 6.3 添加前端测试：与 Ray Dashboard 平级、无 Ray 数据仍可访问、两类参数展示、切换尝试时迟到响应隔离，以及各组件状态。
- [x] 6.4 通过 Breeze 运行 `airflow-core/tests/unit/api_fastapi/execution_api/versions/head/test_task_instances.py::TestRayDashboardIngestion`；保留并运行 `airflow_dags/tests/test_base_pipeline_dag.py` 中固定 token 无 JWT secret、Dashboard/Progress 持久化、凭证拒绝和当前尝试验证用例。明确报告环境阻塞。
- [x] 6.5 通过 Breeze 运行其余相关后端/生产端测试，并按前端仓库流程运行相关 UI 测试；验证迁移在 SQLite/PostgreSQL/MySQL 的适用行为。每次编辑 Python 文件后立即运行 ruff format/check。
- [ ] 6.6 完成一次真实试运行：核对实际消费 JSON/YAML，修改共享配置与算子包后确认旧快照保持一致，再验证重试共用并补齐同一实例快照。
- [x] 6.7 添加用户可见变更 newsfragment 和部署/回滚说明，执行相关静态检查与 OpenSpec 严格校验，记录结果。

## 7. 完整审查问题修复

- [x] 7.1 将 driver 参数上报改为有界异步队列，移除结果处理路径的快照 RPC 和同步 HTTP 重试，并覆盖慢接口和失败重试。
- [x] 7.2 Actor 加载并覆盖 YAML 后立即保存，服务端合并只追加文件片段；覆盖 Actor 丢失、失败状态保留、完成后重复片段及合并总限额。
- [x] 7.3 staged effective 快照应用实际执行的默认值与 runtime execution 覆盖，保留原始 YAML。
- [x] 7.4 非 JSON CLI 参数保留字符串，覆盖纯数字时间戳、长任务标识及显式 JSON 参数。
- [x] 7.5 统一嵌入 JSON/YAML 的验证与脱敏深度，覆盖 28/30 层合法和 31 层拒绝。

## 8. 各 Actor 直接上传与服务端快速去重

- [x] 8.1 移除专用协调 Actor 和相关调用/测试，恢复各业务 Actor 在执行前直接通过固定 token HTTP 上传；重建实例仍可独立上传。
- [x] 8.2 按任务尝试及文件来源、路径和 scope 保留首次保存的 YAML；后续已存在文件直接成功，不比较内容、不重复脱敏或计算指纹、不更新时间和写库；保留首次写入事务保护、失败重试和状态结束处理。
- [x] 8.3 覆盖接口重复成功、不比较内容、跳过处理和写库、首次回滚后接续、Actor 直接上传与重建、不同文件/尝试隔离；通过 Breeze 运行相关回归并更新记录。

## 9. 实例级绑定与运行后采集修复

- [x] 9.1 按用户澄清保留运行时采集，不修改触发流程或执行配置。
- [x] 9.2 新增无 try_number 的实例表及保留旧表的增量迁移。
- [x] 9.3 修改存储与 GET，重试共用实例记录，保留已保存参数并允许 pending/failed 补齐。
- [x] 9.4 保留两个独立 GET 与直接中文 Tab，移除尝试选择器及缓存依赖。
- [x] 9.5 验证迁移、模型、公共 API、Execution API 新旧版本和固定 token 回归。
- [x] 9.6 完成生成产物、静态检查、前端回归及验证记录。

## 10. 已保存组件字段的覆盖防护

- [x] 10.1 保护未填写 submitted_present 的已知 submitted 值，以及两类组件的 effective；保留缺失字段的补齐能力和 YAML 文件快速去重。
- [x] 10.2 历史迁移保留已知 submitted（含空值集合和 false/0），并验证原始尝试记录不变。
- [x] 10.3 完成模型、迁移、HTTP 新旧版本和固定 token 回归及静态检查，更新验证记录。
