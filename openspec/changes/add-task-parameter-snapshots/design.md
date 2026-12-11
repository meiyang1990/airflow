<!-- SPDX-License-Identifier: Apache-2.0 -->

## Context

现有任务详情通过 `TaskInstance.tsx`、`router.tsx` 和 `useRayDashboardTabs.ts` 提供按 `try_number` 选择的 Ray Dashboard。`DagTriggerConfig` 是 DAG 级可变共享配置，不是运行快照。

相邻 `airflow_dags` 的 `BasePipelineDAG._parse_json_conf()` 处理字符串、对象和包装字段；提交路径还涉及远端 DAG YAML 重载、workflow 占位符及业务覆盖。`ConfigurableAlgoOperatorDAG` 把 `operator_config_path` 和 `operator_params` 传给 Ray 运行时。本地打印的 YAML 不一定等于 Ray 发布包实际加载的 YAML。

实现必须让 worker/driver 经 Execution API 上报，API Server 持久化；Scheduler 不加载算子代码。设计阶段只在本仓生成提案，后续实施需协调 `airflow_dags` 的生产端适配。

## Goals / Non-Goals

**Goals:**

- 在任务详情提供同级“任务参数”Tab，展示本次 JSON 与实际引用的 YAML。
- 以任务尝试为单位固定参数内容，支持历史尝试、动态映射和重跑。
- 区分提交值、有效 JSON、YAML 原文、覆盖后配置和采集状态。
- 即使 Ray 数据尚未产生或任务提前失败，也能显示已采集的 JSON。

**Non-Goals:**

- 在线编辑、重新发布配置、参数比较和修改重跑行为。
- 扫描 `configs/` 全目录或上传与本任务无关的 YAML。
- 回填没有可信运行时记录的历史参数，或采集逐条输入动态展开的参数。
- 修改 Dashboard 指标计算、Progress 行为或固定 token 认证契约。

## Decisions

### 1. 独立的参数快照存储，按尝试关联

新增 `TaskParameterSnapshot`（名称可在实施时遵循项目命名规范），存储 `snapshot_id/schema_version`、任务身份、`try_number`、采集时间、组件状态、脱敏后内容及指纹。唯一键为 `(dag_id, run_id, task_id, map_index, try_number)`，保留任务实例 UUID 供 API 验证，但 UUID 不能代替 `try_number`。

记录包含 `dag_json` 与 `operator_yaml` 两个组件。JSON 提交阶段先保存，YAML 运行时再补齐。成功 JSON 组件收到不同内容返回冲突；YAML 按文件身份保留首次保存内容，后续 Actor 上报直接成功、不做内容比较。并发首次写入通过唯一约束、行锁和事务保证。失败或待采集状态可以升级为成功，不得覆盖已成功内容。指纹用于标识规范化、脱敏后的展示内容，不包含变化的重传时间。

不复用可被刷新覆盖的 Dashboard section snapshot 或共享触发配置。参数记录不依赖 Dashboard 指标是否已产生；普通 Dashboard/Progress 上报也不得改写参数。

### 2. 从实际消费点冻结内容

- `dag_json.submitted`：来自本次 DagRun 的配置输入，区分未提供、显式 `{}`、字符串和对象；不把 `dag_run.conf` 包装层直接等同于业务 JSON。
- `dag_json.effective`：在运行默认配置、远端重载、workflow 解析和业务覆盖完成、最终提交参数生成后，保存本次实际用于执行的有效 JSON 配置；标注来源与解析阶段。
- `operator_yaml.files[]`：由 Ray 运行时在实际读取配置处取得文件相对路径、发布包来源/版本（若可得）、脱敏后的 YAML 文本、覆盖后的有效结构、采集时间和指纹。直接复用执行所用的同一份读取/解析结果，避免为展示再读一次文件。
- 链式或 staged 配置只记录本次实际加载的入口与引用文件；对入口保持标识及顺序，路径相同但来源不同不能静默合并。有效配置在 JSON `operator_params` 和已有 stage 覆盖完成后捕获；不为展示引入新的覆盖规则。
- 未适用算子 YAML 的任务标记 `not_applicable`；读取失败、超限或 driver 尚未启动用独立状态说明原因，不能用 Airflow 本地同名 YAML 冒充运行时内容。

选择此方案是因为只存路径、包 URI 或当前仓库文件均无法保证历史一致性。对单条输入的动态参数展开不做全量采样，页面明确其为运行配置快照。

### 3. 扩展既有 ingestion 载荷，保持认证范围

在现有 `POST /execution/task-instances/{task_instance_id}/ray-dashboard/ingest` 增加可选的、有类型的 `parameter_snapshot` 载荷，支持仅参数组件上报。利用现有固定 token 配置和任务身份注入；不得要求 task pod 拥有 `api_auth.jwt_secret` 或签名密钥，不为新 GET 或其他路径开放固定 token。

API 验证 task UUID、DagRun、task_id、map_index 与当前 `try_number` 一致；过期尝试、错误身份和非法载荷不得落库。写入后可通过公共读取 API 查询历史尝试；旧尝试的迟到写入仍拒绝。保持旧 ingestion 载荷兼容，参数上报不伪造 Ray metric/section availability。

生产端在提交前尽早上报 JSON，在配置加载后立即上报 YAML；通过有界重试提高可靠性。快照上报失败记录脱敏错误，不改变现有业务执行成败语义；UI 明确未采集，不能声称已完整保存。

### 4. 授权读取与 UI

新增建议路径：

`GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/parameters?try_number=N`

沿用任务实例读取授权，显式查询尝试号。存在任务但无快照时返回带 `missing` 状态的空结果，不读取当前默认值；不存在的任务/尝试按现有任务历史查询规范返回 404。响应包含身份与组件状态供 UI 校验。

在现有任务页签栏增加 `task_parameters` 路由及“任务参数 / Task Parameters”标签，与 Ray Dashboard 平级，独立于 `hasRayDashboardData`。页面固定展示 DAG JSON 与算子 YAML 两块，只读、格式化、可展开长内容；多文件支持按来源和路径选择。显示尝试号、采集时间、来源、指纹及脱敏标识。切换任务/运行/映射索引/尝试时使用完整身份作为缓存键，清除旧数据并显示加载状态；分别处理无快照、部分成功、无适用 YAML、加载失败及无权限。

### 5. 安全、限额与生命周期

沿用敏感数据掩码工具，同时覆盖 JSON 结构、YAML 文本和错误信息；在传输/落库前脱敏，API 再防御性过滤。凭证、ingestion token、签名密钥和带凭证的 URI 不进入快照或日志。脱敏后不承诺逐字节还原秘密值；指纹指向持久化展示内容。

采用安全 YAML 解析，不在 API Server 上加载任意 YAML 对象或访问客户端提供的文件路径/URI。建议初始限额为每组件 1 MiB、最多 20 个实际引用 YAML 文件，同时验证序列化总字节数、结构深度和文件数；超限显式标记，不能静默截断为成功。

快照随所属 DagRun/任务历史的正式清理删除；任务 clear/retry 创建新的尝试记录，不能删除或覆盖旧快照。独立于高频 Ray 指标保留期，避免指标清理意外丢失参数证据。

## Risks / Trade-offs

- [JSON 与 YAML 采集分处提交端与 driver] → 使用同一任务尝试身份分组件合并，显示部分状态；测试可恢复提交路径与普通提交路径。
- [发布包更新、worker 与 Ray 文件不同] → 只接收实际运行时读取结果；保存来源，禁止 API/UI 实时回读。
- [采集失败会留下空缺] → 尽早采集、有界重试及明确失败状态；不会以最新配置填补。
- [历史数据体积增长] → 有界载荷、按需读取和任务历史生命周期清理。
- [清理后重跑复用任务 UUID] → 唯一键包含尝试号，验证新旧尝试隔离。

## Migration Plan

1. 先实现增量建表迁移和兼容旧载荷的 API，验证 SQLite/PostgreSQL/MySQL 的唯一约束、事务与清理行为。
2. 再在 `airflow_dags` 实际消费点接入 JSON/YAML 采集；如需算子加载接口适配，限定为最小范围并遵守对应仓库指引。
3. 按 OpenAPI 生成流程更新客户端，发布 Tab、路由和文案；使用一次真实试运行验证 JSON、YAML 与执行值一致。
4. 旧任务显示无快照，不做推测回填。回滚时先停生产端新字段上报并关闭入口，保留新增表的数据；任何删除数据的降级迁移另行确认。

## Open Questions

无阻塞提案的问题。实施时核对 driver 的入口/引用 YAML 加载位置、现有有效配置导出接口和历史尝试查询行为；若需大范围跨包重构，应先收敛方案并取得确认。上述文件数和字节限额为提案默认值，可根据实际配置体积调整并配套测试。

## Implementation refinements

- 实际定位：`airflow_dags/business/pipeline_driver/algo_operator_driver.py::load_staged_pipeline_stage_configs` 加载 staged 入口；`rayplatform/algo_operator_actor.py::_load_operator_chain_spec` 读取 chain YAML，`_load_export_params_for_operator_config` 还可能读取 companion export YAML，随后 `_apply_operator_param_overrides` 应用覆盖。采集复用这些消费点的读取结果，无需改动 `algo_operators`。
- JSON 的 effective 明确保存最终提交的 entrypoint 和解析后的 runtime arguments，用于反映默认值、workflow 及日期宏处理后的执行输入；不再从当前可变配置推导有效值。
- YAML 在各 Actor 实际加载并完成覆盖后、开始业务执行前，直接使用固定 token HTTP 上传单文件片段；不创建专用协调 Actor，也不依赖 Actor 返回业务结果。driver 只接收小型采集状态，不再拉取 YAML 或在结果处理路径同步重试 HTTP。driver 自身采集的 staged 入口和最终状态使用单后台线程、有界合并队列上报，退出时最多等待 5 秒。
- 用户保证所有 Actor 接收相同 YAML，因此服务端按完整任务尝试及文件来源、路径和 scope 判断是否已保存，不比较 YAML 内容或指纹。对已存在文件的 Actor pending 上报，直接返回已有快照，跳过重复脱敏、指纹计算、合并、更新时间和写库；保留第一次成功保存的内容。新文件仍可补齐并检查总限额，driver 的最终 captured/failed 状态照常处理。JSON 组件继续遵循既有不可变和冲突校验契约。
- 首次写入沿用任务实例和快照行锁及事务保护；首次事务失败或回滚后不存在成功记录，下一 Actor 可以继续写入。Actor 失败或重建后独立上传，若先前已保存则直接成功，已保存内容继续留在数据库。单 Actor 内只缓存已成功上传的文件身份，失败仍允许再次尝试。HTTP 重试有界，不新增 Ray 资源或认证方式。
- 运行期间 YAML 组件为 pending；服务端按来源、路径和 scope 合并各 Actor 的文件片段，同一文件不可替换，合并后仍执行总文件数和字节限额。结束后转 captured/failed，迟到的重复片段不回退最终状态；JSON 仍为首次成功写入即冻结。
- staged 入口的 effective 配置使用与执行相同的默认值、YAML 和 runtime stage execution 覆盖顺序。最终 CLI 参数只有显式 `*-json` 参数解析为 JSON，时间戳和纯数字标识等其他参数保留字符串。
- 嵌入的 JSON/YAML 文档独立计算最大 30 层深度，验证与脱敏使用一致起点；超限在请求验证阶段拒绝，避免合法文档在存储时变成 500。
- 存储采用完整任务尝试复合主键，schema version 为载荷/响应版本，不额外引入未使用的 snapshot UUID。
- 可恢复提交接管旧 RayJob 时，从 `Execution.plan(record)` 的冻结 entrypoint 捕获 effective JSON；通过同一 ingestion 路径携带 `source_try_number`，仅关联同一任务身份下的更早 YAML 快照，保留原始采集时间并标记来源。原快照未完成则转为明确的采集不完整状态，不重新读取当前 YAML；原尝试不存在可信快照时仍显示缺失。

- 参数代码查看器复用现有 PrismLight 的 JSON/YAML 语法与亮暗主题。JSON 对象和有效 JSON 字符串以两空格缩进；YAML 原文保留展示文本，算子 effective 对象序列化为 YAML。提供行号、限高滚动、长行换行和复制，不修改快照内容。

## Deployment and rollback notes

先升级 Airflow 数据库至 `d734b51f901a`，再发布包含新 API/UI 的完整 Airflow 源码构建，最后发布 `airflow_dags` 的采集代码。保持现有部署固定 token 配置；不向 task pod 添加 JWT secret。旧生产端载荷仍兼容；新字段需要支持 2026-12-10 Execution API 的服务端。

回滚优先恢复生产端和 UI 入口，保留参数表以保全历史。部署镜像必须从对应完整源码构建，不使用局部覆盖镜像。本次开发不执行生产部署、数据删除或真实业务重算。
