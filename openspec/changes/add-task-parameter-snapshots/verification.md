<!-- SPDX-License-Identifier: Apache-2.0 -->

# 任务参数快照验证记录

## 2026-12-11 已保存字段覆盖防护补充

修复两个有效载荷边界：submitted_present 未填写时，已有非 null submitted 值仍不可被重试替换；JSON 与 YAML 组件级 effective 均只能在缺失时补齐。pending/failed 的已知 submitted 在补齐时取得正向存在标记，已完成组件则保留原标记以保证重复上传幂等。YAML 文件快速去重在存在待补齐组件字段时继续执行字段合并，不吞掉新字段。

历史迁移按相同已知值规则保留首次 submitted/effective；新增完整 upgrade 回归覆盖空对象、空列表、false、0、空字符串和明确提供的 null，并逐条检查原始尝试数据未修改。

本轮经 Breeze Python 3.11 / SQLite 验证：136 项后端测试通过（模型、公共 GET、新旧 Execution API、固定 token 和 24 项完整迁移测试）；airflow_dags 固定 token 生产端 3 项通过；mypy 检查 2 个源文件无错误；变更 Python 的 ruff 格式及检查通过。此轮未改动前端或 API 载荷结构，无需重新生成客户端；未执行生产部署及 PostgreSQL/MySQL 回归。第 10 节三项修复工作已完成。

## 2026-12-11 实例绑定修复（当前行为）

按用户最终澄清，参数在任务运行后采集保存，不在触发时保存；不改变业务执行输入。新表 task_instance_parameter_snapshot 仅以 dag_id/run_id/task_id/map_index 绑定，所有尝试共用。运行时上报仍校验当前尝试及既有固定 token。

两个独立 GET 直接查询实例记录，不再按尝试挑选最早非空组件。未完成的 JSON/YAML 可跨重试补齐，已有 submitted/effective JSON 和 YAML 文件保持不变。增量迁移 e14f9927d321 合并旧记录并保留原始尝试表。降级不会将升级后新增的实例记录回写旧表，因此应用回滚应保留数据库中的新表。

| 本轮检查 | 结果 |
| --- | --- |
| 模型、公共参数 GET、TestRayDashboardIngestion、新旧 Execution API 版本、迁移 | 86 passed（Breeze Python 3.11 / SQLite） |
| airflow_dags 固定 token 回归（未修改生产端源码） | 3 passed，199 deselected（Breeze） |
| 任务参数 Tab | 13 passed |
| 模型和参数 datamodel 的 mypy | 2 source files，无错误 |
| TypeScript、ESLint、变更 Python 的 ruff | 通过 |
| OpenAPI、UI 客户端、Task SDK 模型 | 按生成流程更新 |
| OpenSpec 严格校验 | 通过 |

新增回归覆盖运行前无快照、重试共享单条记录、JSON 冲突拒绝、pending/failed 跨重试补齐且保留旧文件、授权与脱敏、过期尝试拒绝，以及历史迁移/降级保留原尝试数据。测试副本已移除。

本轮没有执行生产部署、真实业务重算或 PostgreSQL/MySQL 回归。原任务 6.6 的真实试运行仍未执行；第 9 节本次六项修复工作已完成。

以下为此前按尝试保存实现的历史验证记录，当前行为以上述修订为准。

## 实现范围

- Airflow Core：复合尝试主键快照表、增量迁移 `d734b51f901a`、分组件不可变/幂等写入、敏感值过滤、载荷限额、历史清理，以及带任务授权的读取 API。
- 固定 token ingestion：增加可选参数载荷与同一任务早期尝试的恢复来源，保持既有 POST 范围、当前尝试校验和 Dashboard/Progress 契约。
- airflow_dags：从最终提交参数捕获 JSON；从 Actor 实际加载/覆盖的 chain YAML、companion export YAML 及 driver 实际加载的 staged 入口捕获 YAML；运行中累积，结束时冻结，超限以有界失败组件上报。
- UI：与 Ray Dashboard 平级的任务参数 Tab，展示提交值、有效配置、多文件 YAML、采集状态与历史尝试，缓存按完整身份隔离。
- 已按生成流程更新 Core OpenAPI、UI 客户端及 Task SDK 模型。仅使用外部 driver 上报，不新增 Task SDK IPC 消息。

## 已完成验证

所有 Python 测试及脚本均经 Breeze 的 Python 3.11 环境执行。

| 检查 | 结果 |
| --- | --- |
| Core 快照模型 + `TestRayDashboardIngestion` + 公共读取端点 | 35 passed |
| PostgreSQL 16 快照模型、映射/重试与清理 | 8 passed |
| MySQL 8.0 快照模型、映射/重试与清理 | 8 passed |
| airflow_dags 参数采集、ingestion client、BasePipelineDAG、staged loader、RayJob recovery | 487 passed，另有 88 subtests passed |
| 实际 Actor YAML 加载、覆盖并修改文件后保留原快照 | 1 passed |
| 算子 driver 完整测试文件 | 195 passed，另有 15 subtests passed |
| 新 Tab 与原 Ray Dashboard 前端回归 | 19 passed |
| 新模型与参数 datamodel 的 mypy | 2 source files，无错误 |
| 前端 TypeScript 与变更源码 ESLint | 通过 |
| Python ruff format/check | 变更文件通过 |
| 独立临时 SQLite 数据库初始化/迁移 | 成功，版本 stamp 至 d734b51f901a |
| OpenSpec 严格校验 | 通过 |

生产端测试通过将测试工作副本放在 `dev/` 内执行；driver 测试额外挂载了算子源码的测试副本以提供其原有依赖。测试副本与临时数据库在验证后移除，业务源码只修改权威仓库。

## 既有失败与环境处理

Actor 完整套件有 3 项原有日志断言失败：`test_hydrate_lakehouse_heavy_fields_downloads_artifact_in_actor`、`test_prepare_source_for_staged_grouped_artifacts_extracts_each_member`、`test_prepare_staged_upstream_input_downloads_and_extracts_standard_zip`。它们要求 INFO 日志，而源码已使用 DEBUG。使用 Git HEAD 未修改的 Actor 源码复跑相同 3 项，仍全部失败；未删除、跳过或弱化原用例。

首次 Breeze 启动的 Docker socket 配置与镜像检查有阻塞，改用现有 Colima context 后解决。SDK 模型生成最初缺少 datamodel-code-generator，已在 Breeze 临时环境安装项目固定版本 0.33.0 后成功生成。上述环境处理不引入项目依赖变更。

## 尚未执行

未部署到生产，也未触发真实业务 RayJob 重算。任务 6.6 保留未勾选，待按 design.md 发布顺序部署后，执行一次真实运行并修改共享配置/算子发布包、重试，核对页面快照与实际执行的一致性。本地测试已覆盖文件变化、历史读取与重试隔离，不替代部署后的真实链路验收。

## JSON/YAML 展示适配补充

复用项目现有 JSON/YAML 语法高亮与主题；新增格式化、行号、限高滚动、长行换行和复制。有效算子配置按 YAML 序列化展示，字符串 JSON 支持解析缩进，无效文本仍可查看。快照存储与上报契约保持一致。

补充验证：任务参数页 9 项测试通过（包括实际高亮样式、JSON 字符串及 YAML 展示），TypeScript 和变更文件 ESLint 通过。

## 完整审查后的五项修复

1. driver 结果处理不再调用快照 RPC 或同步重试 HTTP；上报使用单后台线程与有界合并队列，退出等待最多 5 秒。用阻塞 HTTP 的事件控制测试验证调用能立即返回，并覆盖异步失败。
2. Actor 在实际加载、覆盖 YAML 后且业务执行前保存文件；服务端按文件身份合并，Actor 丢失或 driver 失败后保留已有内容。补充了迟到重复片段不回退失败状态、完成后拒绝新增文件和合并后总文件数限制的回归。YAML 文件的内容冲突校验已按后续要求取消，现行为首次保存后直接成功。
3. staged effective 快照使用执行时相同的默认配置及 stage execution 覆盖。回归验证原文 num_cpus=1、实际 effective num_cpus=4，且不修改源文件或执行输入。
4. 只解析显式 `*-json` 参数，时间戳、长数字任务 ID 及其他 CLI 参数保留字符串；补充相应类型回归。
5. 嵌入 JSON/YAML 的验证与脱敏独立计算文档深度，覆盖 28/30 层合法和 31 层拒绝，避免因外层信封造成存储 500。

本轮修复验证（均经 Breeze）：核心模型、固定 token ingestion 与公共读取 44 passed；PostgreSQL 16 模型 15 passed；MySQL 8.0 模型 15 passed；生产端相关套件 490 passed、88 subtests passed；Actor 定向回归 2 passed；driver 完整测试文件 196 passed、15 subtests passed。生产端测试使用与权威仓库一致的源码副本，未改动或弱化原有 3 项 Actor 日志失败用例。

另补充 HTTP 层嵌入文档边界回归 6 passed：JSON/YAML 的 28/30 层返回 201，31 层返回 422。新模型与参数 datamodel 的 mypy 检查通过（2 source files）。变更 Python 的 ruff、两个仓库的 diff 检查和 OpenSpec 严格校验通过；临时测试副本已移出工作区。

固定 token 的 POST 范围、当前尝试校验与无 JWT secret 的契约保持一致。此次未改变 API 字段或数据库结构，无需新增生成产物或迁移。未部署，真实 RayJob 验收仍保留为任务 6.6。

## 各 Actor 直接上传与接口快速返回

按用户确认的“所有 Actor 的 YAML 内容相同”契约，已移除专用协调 Actor、共享句柄、去重任务及其专属测试。各业务 Actor 在配置加载完成后、业务执行前直接通过固定 token HTTP 上传单文件；重建实例同样独立上传，不占用额外 Ray Actor。

服务端按完整任务尝试和文件来源、路径、scope 检查是否已经保存。Actor 的 pending 上报命中既有文件后，直接返回已有结果，不做 YAML 内容或指纹比较，不重复脱敏、合并、更新时间或写库。首次事务失败/回滚后没有成功记录，下一 Actor 仍可保存；首次保存后的 Actor 退出不删除数据库快照。新增文件、不同尝试、driver 最终状态及 JSON 不可变校验继续独立处理。

本轮 Breeze 回归：核心模型、`TestRayDashboardIngestion` 及公共读取共 56 passed；生产端参数采集、ingestion client、BasePipelineDAG、staged loader、RayJob recovery 共 490 passed、88 subtests passed；Actor 实际加载、执行前上传及重建后直接再次上传 3 passed；driver 完整套件 196 passed、15 subtests passed。

新增模型回归覆盖 pending/captured/failed 三种既有状态；通过 mock 明确断言重复调用不触发脱敏、指纹计算、flush，且原始时间和内容不变。接口回归验证多次 HTTP 返回相同成功结果，即使请求内容/指纹不同也不做冲突校验或覆盖。另验证首次写入回滚后下一 Actor 可以保存。固定 token 无 JWT secret、Dashboard/Progress 和当前尝试校验用例保持并通过。

PostgreSQL 16 与 MySQL 8.0 的模型测试分别 19 passed；模型及参数 datamodel 的 mypy 无错误（2 source files）。变更 Python 的 ruff、两个仓库的 diff 检查和 OpenSpec 严格校验通过。临时测试副本已移出工作区。未部署，任务 6.6 仍待真实业务验收。
