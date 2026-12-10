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
import { Box, Flex, Heading, Spinner, Text, VStack } from "@chakra-ui/react";
import { useQuery } from "@tanstack/react-query";
import axios from "axios";
import { useTranslation } from "react-i18next";
import { useParams, useSearchParams } from "react-router-dom";
import { stringify } from "yaml";

import { useTaskInstanceServiceGetMappedTaskInstance } from "openapi/queries";
import { OpenAPI } from "openapi/requests/core/OpenAPI";
import type { TaskParametersResponse as Snapshot } from "openapi/requests/types.gen";
import { TaskTrySelect } from "src/components/TaskTrySelect";
import { ClipboardIconButton, ClipboardRoot } from "src/components/ui";
import { SearchParamsKeys } from "src/constants/searchParams";
import { useColorMode } from "src/context/colorMode";
import { isStatePending, useAutoRefresh } from "src/utils";
import { oneDark, oneLight, SyntaxHighlighter } from "src/utils/syntaxHighlighter";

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
  const { t: translate } = useTranslation("dag");
  const { dagId = "", mapIndex = "-1", runId = "", taskId = "" } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const parsedMapIndex = Number(mapIndex);
  const refetchInterval = useAutoRefresh({ dagId });
  const { data: taskInstance } = useTaskInstanceServiceGetMappedTaskInstance(
    { dagId, dagRunId: runId, mapIndex: parsedMapIndex, taskId },
    undefined,
    { enabled: Number.isInteger(parsedMapIndex) },
  );
  const selected = searchParams.get(SearchParamsKeys.TRY_NUMBER);
  const tryNumber = selected === null ? taskInstance?.try_number : Number(selected);
  const validAttempt = tryNumber !== undefined && Number.isInteger(tryNumber) && tryNumber > 0;
  const query = useQuery({
    enabled: validAttempt && Number.isInteger(parsedMapIndex),
    queryFn: async () => {
      const response = await axios.get<Snapshot>(
        `${OpenAPI.BASE}/api/v2/dags/${encodeURIComponent(dagId)}/dagRuns/${encodeURIComponent(runId)}/taskInstances/${encodeURIComponent(taskId)}/${parsedMapIndex}/parameters`,
        { params: { try_number: tryNumber } },
      );
      const result = response.data;

      if (
        result.dag_id !== dagId ||
        result.run_id !== runId ||
        result.task_id !== taskId ||
        result.map_index !== parsedMapIndex ||
        result.try_number !== tryNumber
      ) {
        throw new Error("Parameter snapshot identity mismatch");
      }

      return result;
    },
    queryKey: ["task-parameters", dagId, runId, taskId, parsedMapIndex, tryNumber],
    refetchInterval: isStatePending(taskInstance?.state) ? refetchInterval : false,
  });
  const onSelectTryNumber = (value: number) => {
    const next = new URLSearchParams(searchParams);

    next.set(SearchParamsKeys.TRY_NUMBER, String(value));
    setSearchParams(next);
  };

  return (
    <VStack align="stretch" gap={4} p={3}>
      <Heading size="md">{translate("taskParameters.title")}</Heading>
      {taskInstance === undefined ? undefined : (
        <TaskTrySelect
          onSelectTryNumber={onSelectTryNumber}
          selectedTryNumber={tryNumber}
          taskInstance={taskInstance}
        />
      )}
      <Text>{translate("taskParameters.sanitized")}</Text>
      {validAttempt ? (
        query.isPending ? (
          <Spinner />
        ) : query.isError ? (
          <Text role="alert">{translate("taskParameters.loadError")}</Text>
        ) : (
          <>
            {(["dag_json", "operator_yaml"] as const).map((key) => {
              const component = query.data[key] ?? undefined;

              return (
                <Box borderWidth="1px" key={key} p={3}>
                  <Heading mb={2} size="sm">
                    {translate(`taskParameters.${key}`)}
                  </Heading>
                  {component === undefined ? (
                    <Text>{translate("taskParameters.missing")}</Text>
                  ) : (
                    <>
                      <Text>{translate(`taskParameters.states.${component.status}`)}</Text>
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
                            {translate("taskParameters.submitted")}
                          </Heading>
                          {component.submitted_present === true ? (
                            <ConfigurationText language="json" value={component.submitted} />
                          ) : (
                            <Text>{translate("taskParameters.notProvided")}</Text>
                          )}
                          <Heading mt={3} size="xs">
                            {translate("taskParameters.effective")}
                          </Heading>
                          <ConfigurationText language="json" value={component.effective} />
                        </>
                      ) : (
                        (component.files ?? []).map((file) => (
                          <details key={JSON.stringify([file.source, file.path, file.scope])}>
                            <summary>
                              {file.path} {file.scope}
                            </summary>
                            <Text>{file.source}</Text>
                            <Heading mt={3} size="xs">
                              {translate("taskParameters.sourceYaml")}
                            </Heading>
                            <ConfigurationText language="yaml" value={file.source_yaml} />
                            <Heading mt={3} size="xs">
                              {translate("taskParameters.effective")}
                            </Heading>
                            <ConfigurationText language="yaml" value={file.effective} />
                          </details>
                        ))
                      )}
                    </>
                  )}
                </Box>
              );
            })}
          </>
        )
      ) : (
        <Text>{translate("taskParameters.missing")}</Text>
      )}
    </VStack>
  );
};
