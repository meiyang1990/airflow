/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/* eslint-disable i18next/no-literal-string -- Task parameter text is intentionally Chinese. */
import { Box, Flex, Heading, Spinner, Text, VStack } from "@chakra-ui/react";
import { useQuery } from "@tanstack/react-query";
import axios from "axios";
import { useParams } from "react-router-dom";
import { stringify } from "yaml";

import { useTaskInstanceServiceGetMappedTaskInstance } from "openapi/queries";
import { OpenAPI } from "openapi/requests/core/OpenAPI";
import type { TaskJsonConfResponse, TaskOperatorYamlResponse } from "openapi/requests/types.gen";
import { ClipboardIconButton, ClipboardRoot } from "src/components/ui";
import { useColorMode } from "src/context/colorMode";
import { isStatePending, useAutoRefresh } from "src/utils";
import { oneDark, oneLight, SyntaxHighlighter } from "src/utils/syntaxHighlighter";

import { formatEffectiveYaml } from "./formatEffectiveYaml";

const collectionStates = {
  captured: "已采集",
  failed: "采集不完整或失败",
  not_applicable: "不适用",
  pending: "采集中（尚不完整）",
};

const formatConfiguration = (value: unknown, language: "json" | "yaml") => {
  if (value === undefined) {
    return "";
  }

  if (language === "yaml") {
    return typeof value === "string" ? value : stringify(value);
  }
  if (typeof value === "string") {
    try {
      return JSON.stringify(JSON.parse(value), undefined, 2);
    } catch {
      return value;
    }
  }

  return JSON.stringify(value, undefined, 2);
};

const ConfigurationText = ({
  language,
  value,
}: {
  readonly language: "json" | "yaml";
  readonly value: unknown;
}) => {
  const { colorMode } = useColorMode();
  const content = formatConfiguration(value, language);

  return (
    <Box borderRadius="md" borderWidth="1px" minW={0} mt={2} overflow="hidden">
      <Flex align="center" bg="bg.muted" justify="space-between" px={3} py={1}>
        <Text fontSize="xs" fontWeight="semibold">
          {language.toUpperCase()}
        </Text>
        <ClipboardRoot value={content}>
          <ClipboardIconButton />
        </ClipboardRoot>
      </Flex>
      <Box maxH="32rem" overflow="auto">
        <SyntaxHighlighter
          codeTagProps={{
            className: `language-${language}`,
            style: { overflowWrap: "anywhere", whiteSpace: "pre-wrap" },
          }}
          customStyle={{ fontSize: "0.8125rem", margin: 0 }}
          language={language}
          showLineNumbers
          style={colorMode === "dark" ? oneDark : oneLight}
          wrapLongLines
        >
          {content}
        </SyntaxHighlighter>
      </Box>
    </Box>
  );
};

export const TaskParameters = () => {
  const { dagId = "", mapIndex = "-1", runId = "", taskId = "" } = useParams();
  const parsedMapIndex = Number(mapIndex);
  const refetchInterval = useAutoRefresh({ dagId });
  const { data: taskInstance } = useTaskInstanceServiceGetMappedTaskInstance(
    { dagId, dagRunId: runId, mapIndex: parsedMapIndex, taskId },
    undefined,
    { enabled: Number.isInteger(parsedMapIndex) },
  );
  const query = useQuery({
    enabled: Number.isInteger(parsedMapIndex),
    queryFn: async () => {
      const base = `${OpenAPI.BASE}/api/v2/dags/${encodeURIComponent(dagId)}/dagRuns/${encodeURIComponent(runId)}/taskInstances/${encodeURIComponent(taskId)}/${parsedMapIndex}/parameters`;
      const [jsonConf, operatorYaml] = await Promise.all([
        axios.get<TaskJsonConfResponse>(`${base}/json_conf`),
        axios.get<TaskOperatorYamlResponse>(`${base}/operator_yaml`),
      ]);

      for (const { data } of [jsonConf, operatorYaml]) {
        if (
          data.dag_id !== dagId ||
          data.run_id !== runId ||
          data.task_id !== taskId ||
          data.map_index !== parsedMapIndex
        ) {
          throw new Error("Parameter snapshot identity mismatch");
        }
      }

      return { dag_json: jsonConf.data.json_conf, operator_yaml: operatorYaml.data.operator_yaml };
    },
    queryKey: ["task-parameters", dagId, runId, taskId, parsedMapIndex],
    refetchInterval: isStatePending(taskInstance?.state) ? refetchInterval : false,
  });

  return (
    <VStack align="stretch" gap={4} p={3}>
      <Heading size="md">任务参数</Heading>
      <Text>
        任务运行后采集的只读参数快照，所有重试共用，敏感值已脱敏。不包含针对单条输入动态展开的参数。
      </Text>
      {query.isPending ? (
        <Spinner />
      ) : query.isError ? (
        <Text role="alert">无法加载参数，请检查访问权限。</Text>
      ) : (
        <>
          {(["dag_json", "operator_yaml"] as const).map((key) => {
            const component = query.data[key] ?? undefined;

            return (
              <Box as="details" borderWidth="1px" key={key} p={3}>
                <Box as="summary" cursor="pointer" fontWeight="semibold">
                  {key === "dag_json" ? "DAG JSON 参数" : "算子 YAML 参数"}
                </Box>
                {component === undefined ? (
                  <Text>该任务实例尚未采集参数快照。</Text>
                ) : (
                  <>
                    <Text>
                      {
                        collectionStates[
                          key === "operator_yaml" &&
                          component.status === "pending" &&
                          (component.files?.length ?? 0) > 0
                            ? "captured"
                            : component.status
                        ]
                      }
                    </Text>
                    <Text fontSize="sm">
                      {component.source} · {component.collected_at}
                    </Text>
                    <Text fontSize="xs" wordBreak="break-all">
                      {component.fingerprint}
                    </Text>
                    {component.error !== undefined && component.error !== null && component.error !== "" ? (
                      <Text role="alert">{component.error}</Text>
                    ) : undefined}
                    {key === "dag_json" ? (
                      <>
                        <Heading mt={3} size="xs">
                          提交的 json_conf
                        </Heading>
                        {component.submitted_present === true ? (
                          <ConfigurationText language="json" value={component.submitted} />
                        ) : (
                          <Text>未提供</Text>
                        )}
                      </>
                    ) : (
                      (component.files ?? []).map((file) => (
                        <details key={JSON.stringify([file.source, file.path, file.scope])}>
                          <summary>
                            {file.path} {file.scope}
                          </summary>
                          <Text>{file.source}</Text>
                          {file.effective_yaml !== undefined && file.effective_yaml !== null ? (
                            <>
                              <Heading mt={3} size="xs">
                                最终生效 YAML（已应用 json_conf 覆盖，已脱敏）
                              </Heading>
                              <ConfigurationText
                                language="yaml"
                                value={formatEffectiveYaml(file.source_yaml, file.effective_yaml)}
                              />
                            </>
                          ) : undefined}
                          <Heading mt={3} size="xs">
                            原始 YAML（已脱敏）
                          </Heading>
                          <ConfigurationText language="yaml" value={file.source_yaml} />
                        </details>
                      ))
                    )}
                  </>
                )}
              </Box>
            );
          })}
        </>
      )}
    </VStack>
  );
};
