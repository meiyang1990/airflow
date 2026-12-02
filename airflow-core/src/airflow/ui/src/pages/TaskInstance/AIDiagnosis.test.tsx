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

/* eslint-disable max-lines */
import "@testing-library/jest-dom";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import axios from "axios";
import { useParams, useSearchParams } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";

import * as queries from "openapi/queries";
import { Wrapper } from "src/utils/Wrapper";

import { AIDiagnosis } from "./AIDiagnosis";

vi.mock("axios");
vi.mock("openapi/queries");
vi.mock("react-i18next", () => ({
  useTranslation: () => ({
    // The translation library exposes this property as t.
    // eslint-disable-next-line id-length
    t: (key: string, options?: { count?: number; message?: string }) => {
      const translations: Record<string, string> = {
        "aiDiagnosis.cached": "已缓存",
        "aiDiagnosis.columns.category": "类型",
        "aiDiagnosis.columns.confidence": "置信度",
        "aiDiagnosis.columns.evidence": "日志证据",
        "aiDiagnosis.columns.finding": "诊断结论",
        "aiDiagnosis.columns.suggestion": "修复建议",
        "aiDiagnosis.completedRayOnly": "仅已完成且具有 Ray 数据的任务实例支持 AI 分析。",
        "aiDiagnosis.emptyDescription": "点击 AI 诊断，根据失败日志生成原因分析。",
        "aiDiagnosis.error": `失败原因分析失败：${options?.message}`,
        "aiDiagnosis.loading": "正在分析任务日志...",
        "aiDiagnosis.logLines": `原始日志 ${options?.count} 行`,
        "aiDiagnosis.regenerate": "重新诊断",
        "aiDiagnosis.resourceAnalysis.advisory": "配置建议仅供参考，不会自动执行。",
        "aiDiagnosis.resourceAnalysis.columns.allocationConcern": "分配问题",
        "aiDiagnosis.resourceAnalysis.columns.dataQuality": "数据质量",
        "aiDiagnosis.resourceAnalysis.columns.evidence": "证据",
        "aiDiagnosis.resourceAnalysis.columns.observation": "使用情况",
        "aiDiagnosis.resourceAnalysis.columns.recommendation": "配置建议",
        "aiDiagnosis.resourceAnalysis.columns.resource": "资源",
        "aiDiagnosis.resourceAnalysis.columns.worker": "Worker",
        "aiDiagnosis.resourceAnalysis.error": `资源分析失败：${options?.message}`,
        "aiDiagnosis.resourceAnalysis.insufficientData": "Ray 资源证据不足，无法给出容量建议。",
        "aiDiagnosis.resourceAnalysis.loading": "正在分析资源使用率和配置合理性…",
        "aiDiagnosis.resourceAnalysis.summary": "Ray 集群资源使用情况分析",
        "aiDiagnosis.resourceAnalysis.unavailable": "此任务尝试没有可用的 Ray Dashboard 数据。",
        "aiDiagnosis.run": "AI诊断",
        "aiDiagnosis.summary": "诊断摘要",
        "aiDiagnosis.title": "AI诊断",
      };

      return translations[key] ?? key;
    },
  }),
}));
vi.mock("react-router-dom", async () => {
  const actual = await vi.importActual("react-router-dom");

  return {
    ...actual,
    useParams: vi.fn(),
    useSearchParams: vi.fn(),
  };
});

const diagnosis = {
  cached: false,
  items: [
    {
      category: "root cause",
      confidence: "high",
      evidence: "Connection timed out",
      finding: "Database timeout",
      suggestion: "Inspect the connection.",
    },
  ],
  log_line_count: 423,
  summary: "The task failed while connecting to the database.",
};

const resourceAnalysis = {
  cached: false,
  items: [
    {
      allocation_concern: "Memory is constrained",
      confidence: "medium",
      data_quality: "complete",
      evidence_ids: ["e-2"],
      observation: "Worker memory is 90% used",
      recommendation: "Increase worker memory allocation.",
      resource: "memory",
      scope: "worker-1",
    },
  ],
  summary: "Worker memory pressure was observed.",
};

const baseUrl = "/api/v2/dags/test-dag/dagRuns/test-run/taskInstances/test-task/-1";
const mockRequests = () => {
  vi.mocked(axios.get).mockImplementation((url) => {
    if (url.endsWith("/latest")) {
      return Promise.reject({ response: { status: 404 } });
    }

    return Promise.resolve({ data: url.endsWith("/aiResourceAnalysis") ? resourceAnalysis : diagnosis });
  });
};

const setTaskState = (state: string) => {
  vi.mocked(queries.useTaskInstanceServiceGetMappedTaskInstance).mockReturnValue({
    data: {
      dag_id: "test-dag",
      dag_run_id: "test-run",
      map_index: -1,
      state,
      task_id: "test-task",
      try_number: 2,
    },
  } as unknown as ReturnType<typeof queries.useTaskInstanceServiceGetMappedTaskInstance>);
};

describe("AIDiagnosis", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    vi.mocked(axios.isAxiosError).mockReturnValue(true);
    mockRequests();
    vi.mocked(useParams).mockReturnValue({
      dagId: "test-dag",
      mapIndex: "-1",
      runId: "test-run",
      taskId: "test-task",
    });
    vi.mocked(useSearchParams).mockReturnValue([
      new URLSearchParams({ try_number: "2" }),
      vi.fn(),
    ] as unknown as ReturnType<typeof useSearchParams>);
    vi.mocked(queries.useTaskInstanceServiceGetMappedTaskInstance).mockReturnValue({
      data: {
        dag_id: "test-dag",
        dag_run_id: "test-run",
        map_index: -1,
        state: "failed",
        task_id: "test-task",
        try_number: 2,
      },
    } as unknown as ReturnType<typeof queries.useTaskInstanceServiceGetMappedTaskInstance>);
    vi.mocked(queries.useTaskInstanceServiceGetMappedTaskInstanceTries).mockReturnValue({
      data: { task_instances: [] },
    } as unknown as ReturnType<typeof queries.useTaskInstanceServiceGetMappedTaskInstanceTries>);
    vi.mocked(queries.useConfigServiceGetConfigs).mockReturnValue({
      data: { auto_refresh_interval: 0 },
    } as unknown as ReturnType<typeof queries.useConfigServiceGetConfigs>);
    vi.mocked(queries.useDagServiceGetDagDetails).mockReturnValue({
      data: { is_paused: false },
    } as unknown as ReturnType<typeof queries.useDagServiceGetDagDetails>);
    vi.mocked(queries.useDagRunServiceGetDagRuns).mockReturnValue({
      data: { dag_runs: [] },
    } as unknown as ReturnType<typeof queries.useDagRunServiceGetDagRuns>);
  });

  it("requests failed-task resource analysis and failure diagnosis through separate endpoints", async () => {
    render(<AIDiagnosis />, { wrapper: Wrapper });
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));

    expect(await screen.findByText(diagnosis.summary)).toBeInTheDocument();
    expect(await screen.findByText(resourceAnalysis.summary)).toBeInTheDocument();
    expect(screen.getByText("Database timeout")).toBeInTheDocument();
    expect(screen.getByText("Increase worker memory allocation.")).toBeInTheDocument();
    expect(axios.get).toHaveBeenCalledWith(`${baseUrl}/aiDiagnosis`, {
      params: { force_refresh: true, try_number: 2 },
    });
    expect(axios.get).toHaveBeenCalledWith(`${baseUrl}/aiResourceAnalysis`, { params: { try_number: 2 } });
  });

  it("renders the failure diagnosis while the independent resource request is still pending", async () => {
    let resolveResource!: (value: { data: typeof resourceAnalysis }) => void;
    const pendingResource = new Promise<{ data: typeof resourceAnalysis }>((resolve) => {
      resolveResource = resolve;
    });

    vi.mocked(axios.get).mockImplementation((url) => {
      if (url.endsWith("/latest")) {
        return Promise.reject({ response: { status: 404 } });
      }

      return url.endsWith("/aiResourceAnalysis") ? pendingResource : Promise.resolve({ data: diagnosis });
    });
    render(<AIDiagnosis />, { wrapper: Wrapper });
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));

    expect(await screen.findByText(diagnosis.summary)).toBeInTheDocument();
    expect(screen.getByText("正在分析资源使用率和配置合理性…")).toBeInTheDocument();
    expect(screen.queryByText(resourceAnalysis.summary)).not.toBeInTheDocument();
    resolveResource({ data: resourceAnalysis });
    expect(await screen.findByText(resourceAnalysis.summary)).toBeInTheDocument();
  });

  it("only requests resource analysis for successful tasks", async () => {
    setTaskState("success");
    render(<AIDiagnosis />, { wrapper: Wrapper });
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));

    expect(await screen.findByText(resourceAnalysis.summary)).toBeInTheDocument();
    expect(screen.queryByText("诊断摘要")).not.toBeInTheDocument();
    expect(axios.get).toHaveBeenCalledExactlyOnceWith(`${baseUrl}/aiResourceAnalysis`, {
      params: { try_number: 2 },
    });
  });

  it("keeps the failure diagnosis when resource analysis fails and retries only resources", async () => {
    vi.mocked(axios.get).mockImplementation((url) => {
      if (url.endsWith("/latest")) {
        return Promise.reject({ response: { status: 404 } });
      }
      if (url.endsWith("/aiResourceAnalysis")) {
        return Promise.reject(new Error("Ray payload was malformed"));
      }

      return Promise.resolve({ data: diagnosis });
    });
    render(<AIDiagnosis />, { wrapper: Wrapper });
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));

    expect(await screen.findByText(diagnosis.summary)).toBeInTheDocument();
    expect(await screen.findByText(/Ray payload was malformed/u)).toBeInTheDocument();
    await waitFor(() => expect(screen.getByRole("button", { name: /AI诊断/u })).toBeEnabled());
    vi.mocked(axios.get).mockClear();
    mockRequests();
    fireEvent.click(screen.getByRole("button", { name: /AI诊断/u }));
    expect(await screen.findByText(resourceAnalysis.summary)).toBeInTheDocument();
    expect(axios.get).toHaveBeenCalledExactlyOnceWith(`${baseUrl}/aiResourceAnalysis`, {
      params: { try_number: 2 },
    });
  });

  it("keeps resource analysis when failure diagnosis fails", async () => {
    vi.mocked(axios.get).mockImplementation((url) => {
      if (url.endsWith("/latest")) {
        return Promise.reject({ response: { status: 404 } });
      }
      if (url.endsWith("/aiDiagnosis")) {
        return Promise.reject(new Error("Log service unavailable"));
      }

      return Promise.resolve({ data: resourceAnalysis });
    });
    render(<AIDiagnosis />, { wrapper: Wrapper });
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));
    expect(await screen.findByText(resourceAnalysis.summary)).toBeInTheDocument();
    expect(await screen.findByText(/Log service unavailable/u)).toBeInTheDocument();
  });

  it("loads failure history without blocking a separate resource analysis", async () => {
    vi.mocked(axios.get).mockImplementation((url) =>
      Promise.resolve({
        data: url.endsWith("/latest") ? { ...diagnosis, cached: true } : resourceAnalysis,
      }),
    );
    render(<AIDiagnosis />, { wrapper: Wrapper });
    expect(await screen.findByText(diagnosis.summary)).toBeInTheDocument();
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));
    expect(await screen.findByText(resourceAnalysis.summary)).toBeInTheDocument();
    expect(axios.get).not.toHaveBeenCalledWith(`${baseUrl}/aiDiagnosis`, expect.anything());
  });

  it("can regenerate a cached failure diagnosis", async () => {
    mockRequests();
    render(<AIDiagnosis />, { wrapper: Wrapper });
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));
    expect(await screen.findByText(diagnosis.summary)).toBeInTheDocument();
    vi.mocked(axios.get).mockClear();
    fireEvent.click(screen.getByRole("button", { name: "重新诊断" }));
    await waitFor(() =>
      expect(axios.get).toHaveBeenCalledExactlyOnceWith(`${baseUrl}/aiDiagnosis`, {
        params: { force_refresh: true, try_number: 2 },
      }),
    );
  });

  it("shows absent Ray data as information while retaining failure diagnosis", async () => {
    vi.mocked(axios.get).mockImplementation((url) => {
      if (url.endsWith("/aiResourceAnalysis")) {
        return Promise.reject({
          response: {
            data: { detail: "Ray Dashboard data is not available for this task instance" },
            status: 404,
          },
        });
      }
      if (url.endsWith("/latest")) {
        return Promise.reject({ response: { status: 404 } });
      }

      return Promise.resolve({ data: diagnosis });
    });
    render(<AIDiagnosis />, { wrapper: Wrapper });
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));
    expect(await screen.findByText("此任务尝试没有可用的 Ray Dashboard 数据。")).toBeInTheDocument();
    expect(await screen.findByText(diagnosis.summary)).toBeInTheDocument();
    expect(screen.queryByText(/资源分析失败/u)).not.toBeInTheDocument();
  });

  it("preserves category ordering and cache indicators for existing failure history", async () => {
    vi.mocked(axios.get).mockResolvedValue({
      data: {
        ...diagnosis,
        cached: true,
        items: [
          {
            category: "风险",
            confidence: "中",
            evidence: "May retry repeatedly",
            finding: "可能持续失败",
            suggestion: "确认上游数据。",
          },
          {
            category: "根因",
            confidence: "高",
            evidence: "Missing field",
            finding: "字段缺失",
            suggestion: "补齐字段。",
          },
          {
            category: "证据",
            confidence: "高",
            evidence: "Validation error",
            finding: "校验失败",
            suggestion: "检查输入。",
          },
        ],
      },
    });
    render(<AIDiagnosis />, { wrapper: Wrapper });
    expect(await screen.findByText("字段缺失")).toBeInTheDocument();
    expect(screen.getByText("已缓存")).toBeInTheDocument();
    expect(screen.getAllByRole("row").map((row) => row.textContent)).toEqual([
      "类型诊断结论日志证据修复建议置信度",
      "直接原因校验失败Validation error检查输入。高",
      "核心原因字段缺失Missing field补齐字段。高",
      "风险点可能持续失败May retry repeatedly确认上游数据。中",
    ]);
  });

  it("renders cached insufficient resource data without a failure diagnosis for successful tasks", async () => {
    setTaskState("success");
    vi.mocked(axios.get).mockResolvedValue({
      data: { cached: true, items: [], summary: "Only one worker sample was retained." },
    });
    render(<AIDiagnosis />, { wrapper: Wrapper });
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));
    expect(await screen.findByText("Only one worker sample was retained.")).toBeInTheDocument();
    expect(screen.getByText("已缓存")).toBeInTheDocument();
    expect(screen.getByText("Ray 资源证据不足，无法给出容量建议。")).toBeInTheDocument();
    expect(screen.queryByText("诊断摘要")).not.toBeInTheDocument();
  });

  it("keeps resource requests scoped to the selected attempt", async () => {
    const { rerender } = render(<AIDiagnosis />, { wrapper: Wrapper });

    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));
    expect(await screen.findByText(resourceAnalysis.summary)).toBeInTheDocument();
    vi.mocked(useSearchParams).mockReturnValue([new URLSearchParams({ try_number: "1" }), vi.fn()]);
    rerender(<AIDiagnosis />);
    fireEvent.click(await screen.findByRole("button", { name: /AI诊断/u }));
    await waitFor(() =>
      expect(axios.get).toHaveBeenCalledWith(`${baseUrl}/aiResourceAnalysis`, { params: { try_number: 1 } }),
    );
  });

  it("disables analysis for nonterminal tasks", async () => {
    setTaskState("running");
    render(<AIDiagnosis />, { wrapper: Wrapper });
    expect(await screen.findByRole("button", { name: /AI诊断/u })).toBeDisabled();
    expect(axios.get).not.toHaveBeenCalled();
  });
});
