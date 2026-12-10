<!-- SPDX-License-Identifier: Apache-2.0 -->

# 任务参数快照验证记录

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
