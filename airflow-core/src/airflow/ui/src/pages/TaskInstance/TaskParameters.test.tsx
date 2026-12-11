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
import "@testing-library/jest-dom";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import axios from "axios";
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

const identity = { dag_id: "dag", map_index: -1, run_id: "run", task_id: "task", try_number: 1 };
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
    vi.mocked(axios.get).mockResolvedValue({
      data: { ...identity, dag_json: component, operator_yaml: null },
    });
  });

  it("shows submitted and effective JSON without requiring Ray data", async () => {
    render(<TaskParameters />, { wrapper: Wrapper });
    expect(await screen.findByText(/historical-input/u)).toBeInTheDocument();
    expect(screen.getByText(/submitted-input/u)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "任务参数" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "运行时有效配置" })).toBeInTheDocument();
    expect(axios.get).toHaveBeenCalledWith(expect.stringContaining("/task/-1/parameters"), {
      params: { try_number: 1 },
    });
  });

  it("formats string JSON and highlights both JSON sections", async () => {
    vi.mocked(axios.get).mockResolvedValue({
      data: {
        ...identity,
        dag_json: { ...component, submitted: '{"input":"serialized-input","enabled":true}' },
        operator_yaml: null,
      },
    });
    const { container } = render(<TaskParameters />, { wrapper: Wrapper });

    await screen.findByText(/serialized-input/u);
    const blocks = container.querySelectorAll("code.language-json");

    expect(blocks).toHaveLength(2);
    expect(blocks[0]).toHaveTextContent('"enabled": true');
    expect(blocks[0]?.querySelector("span[style*=color]")).toBeInTheDocument();
    expect(blocks[1]?.querySelector("span[style*=color]")).toBeInTheDocument();
    expect(container.querySelector("textarea")).not.toBeInTheDocument();
  });

  it("keeps invalid JSON text visible without breaking the page", async () => {
    vi.mocked(axios.get).mockResolvedValue({
      data: { ...identity, dag_json: { ...component, submitted: "invalid-json-input" }, operator_yaml: null },
    });
    render(<TaskParameters />, { wrapper: Wrapper });
    expect(await screen.findByText(/invalid-json-input/u)).toBeInTheDocument();
  });

  it("shows a missing state instead of current configuration", async () => {
    vi.mocked(axios.get).mockResolvedValue({ data: { ...identity, dag_json: null, operator_yaml: null } });
    render(<TaskParameters />, { wrapper: Wrapper });
    expect(await screen.findAllByText("本次尝试未采集参数快照。")).toHaveLength(2);
    expect(screen.queryByText(/historical-input/u)).not.toBeInTheDocument();
  });

  it("shows YAML source and effective overrides", async () => {
    vi.mocked(axios.get).mockResolvedValue({
      data: {
        ...identity,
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
      },
    });
    const { container } = render(<TaskParameters />, { wrapper: Wrapper });

    expect(await screen.findByText(/configs\/actual.yaml/u)).toBeInTheDocument();
    const blocks = container.querySelectorAll("code.language-yaml");

    expect(blocks).toHaveLength(2);
    expect(blocks[0]).toHaveTextContent("count: 2");
    expect(blocks[1]).toHaveTextContent("count: 4");
    expect(blocks[0]?.querySelector("span[style*=color]")).toBeInTheDocument();
    expect(blocks[1]?.querySelector("span[style*=color]")).toBeInTheDocument();
  });

  it.each([
    ["pending", "采集中（尚不完整）"],
    ["captured", "已采集"],
    ["failed", "采集不完整或失败"],
    ["not_applicable", "不适用"],
  ])("shows the %s collection state", async (status, label) => {
    vi.mocked(axios.get).mockResolvedValue({
      data: { ...identity, dag_json: null, operator_yaml: { ...component, status } },
    });
    render(<TaskParameters />, { wrapper: Wrapper });
    expect(await screen.findByText(label)).toBeInTheDocument();
  });

  it("does not render a previous attempt response after switching", async () => {
    let deliver: ((result: unknown) => void) | undefined;

    vi.mocked(axios.get).mockReturnValueOnce(
      new Promise((resolve) => {
        deliver = resolve;
      }),
    );
    const view = render(<TaskParameters />, { wrapper: Wrapper });

    await waitFor(() => expect(axios.get).toHaveBeenCalledTimes(1));
    vi.mocked(useSearchParams).mockReturnValue([new URLSearchParams({ try_number: "2" }), vi.fn()]);
    vi.mocked(axios.get).mockResolvedValue({
      data: { ...identity, dag_json: null, operator_yaml: null, try_number: 2 },
    });
    view.rerender(<TaskParameters />);
    await screen.findAllByText("本次尝试未采集参数快照。");
    expect(deliver).toBeTypeOf("function");
    deliver?.({ data: { ...identity, dag_json: component, operator_yaml: null } });
    await waitFor(() => expect(screen.queryByText(/historical-input/u)).not.toBeInTheDocument());
  });
});
