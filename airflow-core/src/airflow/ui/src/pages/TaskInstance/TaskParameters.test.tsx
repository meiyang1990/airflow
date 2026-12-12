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
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import "@testing-library/jest-dom";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import axios from "axios";
import { type PropsWithChildren, useMemo } from "react";
import { useParams, useSearchParams } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import * as queries from "openapi/queries";
import { Wrapper } from "src/utils/Wrapper";

import { TaskParameters } from "./TaskParameters";

vi.mock("src/utils", async () => {
  const actual = await vi.importActual("src/utils");

  return { ...actual, useAutoRefresh: () => false };
});
vi.mock("axios");
vi.mock("openapi/queries");
vi.mock("react-router-dom", async () => {
  const actual = await vi.importActual("react-router-dom");

  return { ...actual, useParams: vi.fn(), useSearchParams: vi.fn() };
});
vi.mock("src/components/TaskTrySelect", () => ({ TaskTrySelect: () => undefined }));

const identity = { dag_id: "dag", map_index: -1, run_id: "run", task_id: "task" };
const component = {
  collected_at: "2026-12-10T00:00:00Z",
  effective: { input: "historical-input" },
  files: [],
  fingerprint: "fingerprint",
  source: "submission",
  status: "captured",
  submitted: { input: "submitted-input" },
  submitted_present: true,
};

const TestWrapper = ({ children }: PropsWithChildren) => {
  const client = useMemo(
    () => new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } }),
    [],
  );

  return (
    <Wrapper>
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    </Wrapper>
  );
};

const mockSnapshot = (data: { dag_json: unknown; operator_yaml: unknown }) => {
  vi.mocked(axios.get).mockImplementation((url) =>
    Promise.resolve({
      data: {
        ...identity,
        ...(url.endsWith("/json_conf")
          ? { json_conf: data.dag_json }
          : { operator_yaml: data.operator_yaml }),
      },
    }),
  );
};

describe("TaskParameters", () => {
  afterEach(cleanup);
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(queries.useConfigServiceGetConfigs).mockReturnValue({
      data: { configs: [] },
    } as unknown as ReturnType<typeof queries.useConfigServiceGetConfigs>);
    vi.mocked(useParams).mockReturnValue({ dagId: "dag", mapIndex: "-1", runId: "run", taskId: "task" });
    vi.mocked(useSearchParams).mockReturnValue([new URLSearchParams(), vi.fn()]);
    vi.mocked(queries.useTaskInstanceServiceGetMappedTaskInstance).mockReturnValue({
      data: { try_number: 1 },
    } as unknown as ReturnType<typeof queries.useTaskInstanceServiceGetMappedTaskInstance>);
    mockSnapshot({ dag_json: component, operator_yaml: null });
  });

  it("shows only submitted JSON without requiring Ray data", async () => {
    render(<TaskParameters />, { wrapper: TestWrapper });
    expect(await screen.findByText(/submitted-input/u)).toBeInTheDocument();
    expect(screen.queryByText(/historical-input/u)).not.toBeInTheDocument();
    expect(screen.getByText(/submitted-input/u)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "任务参数" })).toBeInTheDocument();
    expect(screen.queryByText("运行时有效配置")).not.toBeInTheDocument();
    expect(axios.get).toHaveBeenCalledWith(expect.stringContaining("/task/-1/parameters/json_conf"));
    expect(axios.get).toHaveBeenCalledWith(expect.stringContaining("/task/-1/parameters/operator_yaml"));
  });

  it("formats and highlights submitted string JSON", async () => {
    mockSnapshot({
      dag_json: { ...component, submitted: '{"input":"serialized-input","enabled":true}' },
      operator_yaml: null,
    });
    const { container } = render(<TaskParameters />, { wrapper: TestWrapper });

    await screen.findByText(/serialized-input/u);
    const blocks = container.querySelectorAll("code.language-json");

    expect(blocks).toHaveLength(1);
    expect(blocks[0]).toHaveTextContent('"enabled": true');
    expect(blocks[0]?.querySelector("span[style*=color]")).toBeInTheDocument();
    expect(container.querySelector("textarea")).not.toBeInTheDocument();
  });

  it("keeps invalid JSON text visible without breaking the page", async () => {
    mockSnapshot({ dag_json: { ...component, submitted: "invalid-json-input" }, operator_yaml: null });
    render(<TaskParameters />, { wrapper: TestWrapper });
    expect(await screen.findByText(/invalid-json-input/u)).toBeInTheDocument();
  });

  it("shows a missing state instead of current configuration", async () => {
    mockSnapshot({ dag_json: null, operator_yaml: null });
    render(<TaskParameters />, { wrapper: TestWrapper });
    expect(await screen.findAllByText("该任务实例尚未采集参数快照。")).toHaveLength(2);
    expect(screen.queryByText(/historical-input/u)).not.toBeInTheDocument();
  });

  it("keeps legacy YAML source when no final YAML was captured", async () => {
    mockSnapshot({
      dag_json: null,
      operator_yaml: {
        ...component,
        files: [
          {
            effective: { count: 4 },
            path: "configs/actual.yaml",
            scope: "0",
            source: "runtime_package",
            source_yaml: "count: 2",
          },
        ],
      },
    });
    const { container } = render(<TaskParameters />, { wrapper: TestWrapper });

    expect(await screen.findByText(/configs\/actual.yaml/u)).toBeInTheDocument();
    const blocks = container.querySelectorAll("code.language-yaml");

    expect(blocks).toHaveLength(1);
    expect(blocks[0]).toHaveTextContent("count: 2");
    expect(container).not.toHaveTextContent("count: 4");
    expect(screen.queryByText("运行时有效配置")).not.toBeInTheDocument();
    expect(blocks[0]?.querySelector("span[style*=color]")).toBeInTheDocument();
  });

  it("shows captured effective YAML with json_conf overrides alongside its source", async () => {
    mockSnapshot({
      dag_json: null,
      operator_yaml: {
        ...component,
        files: [
          {
            effective_yaml: `resolved_path: /tmp/runtime
stages:
- resolved_operator_chain: /tmp/chain
  execution: {pending_window: 0, actor: {num_gpus: 0.0, memory: ''}, num_actors: 800}
- repartition: {enabled: false, keys: [id, group], source: upstream}
  execution: {num_actors: 4}`,
            path: "configs/actual.yaml",
            scope: "",
            source: "runtime_package",
            source_yaml: `version: 1
stages:
- execution: {num_actors: 1200, actor: {num_gpus: 1}}
- repartition: {enabled: true, keys: [task_id]}`,
          },
        ],
      },
    });
    const { container } = render(<TaskParameters />, { wrapper: TestWrapper });

    expect(await screen.findByText("最终生效 YAML（已应用 json_conf 覆盖，已脱敏）")).toBeInTheDocument();
    const blocks = container.querySelectorAll("code.language-yaml");

    expect(blocks).toHaveLength(2);
    expect(blocks[0]).toHaveTextContent("version: 1");
    expect(blocks[0]).toHaveTextContent("num_actors: 800, actor: { num_gpus: 0 }");
    expect(blocks[0]).toHaveTextContent("enabled: false, keys: [ id, group ]");
    expect(blocks[0]).not.toHaveTextContent(/resolved_|pending_window|memory|source:|num_actors: 4/u);
    expect(blocks[1]).toHaveTextContent("num_actors: 1200");
  });

  it("starts both parameter sections collapsed and lets users toggle them independently", async () => {
    const { container } = render(<TaskParameters />, { wrapper: TestWrapper });
    const jsonSummary = await screen.findByText("DAG JSON 参数");
    const yamlSummary = screen.getByText("算子 YAML 参数");
    const jsonSection = jsonSummary.closest("details");
    const yamlSection = yamlSummary.closest("details");

    expect(jsonSection).not.toHaveAttribute("open");
    expect(yamlSection).not.toHaveAttribute("open");
    expect(container.querySelectorAll("details[open]")).toHaveLength(0);
    fireEvent.click(jsonSummary);
    expect(jsonSection).toHaveAttribute("open");
    expect(yamlSection).not.toHaveAttribute("open");
    fireEvent.click(yamlSummary);
    expect(yamlSection).toHaveAttribute("open");
    fireEvent.click(jsonSummary);
    expect(jsonSection).not.toHaveAttribute("open");
    expect(yamlSection).toHaveAttribute("open");
  });

  it.each([
    ["pending", "已采集"],
    ["failed", "采集不完整或失败"],
  ])("shows %s YAML with a complete actor upload correctly", async (status, label) => {
    mockSnapshot({
      dag_json: null,
      operator_yaml: {
        ...component,
        files: [
          {
            effective: { count: 2 },
            path: "actor.yaml",
            scope: "actor-1",
            source: "runtime_package",
            source_yaml: "count: 2",
          },
        ],
        status,
      },
    });
    render(<TaskParameters />, { wrapper: TestWrapper });
    expect(await screen.findByText(label)).toBeInTheDocument();
    expect(screen.queryByText("采集中（尚不完整）")).not.toBeInTheDocument();
  });

  it.each([
    ["pending", "采集中（尚不完整）"],
    ["captured", "已采集"],
    ["failed", "采集不完整或失败"],
    ["not_applicable", "不适用"],
  ])("shows the %s collection state", async (status, label) => {
    mockSnapshot({ dag_json: null, operator_yaml: { ...component, status } });
    render(<TaskParameters />, { wrapper: TestWrapper });
    expect(await screen.findByText(label)).toBeInTheDocument();
  });

  it("keeps the same parameters when the attempt changes", async () => {
    const view = render(<TaskParameters />, { wrapper: TestWrapper });

    await screen.findByText(/submitted-input/u);
    expect(axios.get).toHaveBeenCalledTimes(2);
    vi.mocked(useSearchParams).mockReturnValue([new URLSearchParams({ try_number: "2" }), vi.fn()]);
    vi.mocked(queries.useTaskInstanceServiceGetMappedTaskInstance).mockReturnValue({
      data: { try_number: 2 },
    } as unknown as ReturnType<typeof queries.useTaskInstanceServiceGetMappedTaskInstance>);
    view.rerender(<TaskParameters />);
    expect(screen.getByText(/submitted-input/u)).toBeInTheDocument();
    expect(axios.get).toHaveBeenCalledTimes(2);
    expect(useSearchParams).not.toHaveBeenCalled();
  });

  it("shows no snapshot before runtime capture without requiring an attempt number", async () => {
    mockSnapshot({ dag_json: null, operator_yaml: null });
    vi.mocked(queries.useTaskInstanceServiceGetMappedTaskInstance).mockReturnValue({
      data: { try_number: 0 },
    } as unknown as ReturnType<typeof queries.useTaskInstanceServiceGetMappedTaskInstance>);
    render(<TaskParameters />, { wrapper: TestWrapper });
    expect(await screen.findAllByText("该任务实例尚未采集参数快照。")).toHaveLength(2);
    expect(axios.get).toHaveBeenCalledTimes(2);
  });

  it("shows a Chinese error when a component request fails", async () => {
    vi.mocked(axios.get).mockRejectedValue(new Error("Forbidden"));
    render(<TaskParameters />, { wrapper: TestWrapper });
    expect(await screen.findByRole("alert")).toHaveTextContent("无法加载参数，请检查访问权限。");
  });

  it("rejects snapshots belonging to another task instance", async () => {
    vi.mocked(axios.get).mockResolvedValue({
      data: { ...identity, json_conf: component, task_id: "other-task" },
    });
    render(<TaskParameters />, { wrapper: TestWrapper });
    expect(await screen.findByRole("alert")).toHaveTextContent("无法加载参数，请检查访问权限。");
    expect(screen.queryByText(/historical-input/u)).not.toBeInTheDocument();
  });
});
