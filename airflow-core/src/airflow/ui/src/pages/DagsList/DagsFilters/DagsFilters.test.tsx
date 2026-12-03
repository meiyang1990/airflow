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
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { describe, it, expect, vi } from "vitest";

import { useDags } from "src/queries/useDags";
import { AppWrapper } from "src/utils/AppWrapper";

vi.mock("src/queries/useDags", async (importOriginal) => {
  const actual = await importOriginal<{ useDags: typeof useDags }>();

  return { ...actual, useDags: vi.fn(actual.useDags) };
});

const mockConfig: Record<string, unknown> = {
  auto_refresh_interval: 3,
  default_wrap: false,
  enable_swagger_ui: true,
  fallback_page_limit: 15,
  hide_paused_dags_by_default: true,
  instance_name: "Airflow",
  multi_team: false,
  page_size: 15,
  require_confirmation_dag_change: false,
  test_connection: "Disabled",
};

vi.mock("src/queries/useConfig", () => ({
  useConfig: (key: string) => mockConfig[key],
}));

describe("Triggered by me filter", () => {
  it("replaces paused controls and includes paused dags by default", async () => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("paused_dag")).toBeInTheDocument());
    expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "filters.triggeredByMe.mine" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "filters.paused.active" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "filters.paused.paused" })).not.toBeInTheDocument();
  });

  it("switches to my runs, resets pagination, and preserves other filters", async () => {
    render(<AppWrapper initialEntries={["/dags?offset=15&last_dag_run_state=success&favorite=true"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    fireEvent.click(screen.getByRole("button", { name: "filters.triggeredByMe.mine" }));

    await waitFor(() =>
      expect(vi.mocked(useDags).mock.lastCall?.[0]).toMatchObject({
        isFavorite: true,
        lastDagRunState: "success",
        offset: 0,
        triggeredByMe: true,
      }),
    );

    fireEvent.click(screen.getByRole("button", { name: "filters.triggeredByMe.all" }));
    await waitFor(() =>
      expect(vi.mocked(useDags).mock.lastCall?.[0]).toMatchObject({
        isFavorite: true,
        lastDagRunState: "success",
        offset: 0,
        triggeredByMe: false,
      }),
    );
  });

  it("restores my runs and the explicit pause filter from the URL", async () => {
    render(<AppWrapper initialEntries={["/dags?triggered_by_me=true&paused=false"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    expect(screen.queryByText("paused_dag")).not.toBeInTheDocument();
    expect(vi.mocked(useDags).mock.lastCall?.[0]).toMatchObject({ paused: false, triggeredByMe: true });
  });

  it("keeps the dashboard active DAG filter when switching to my runs", async () => {
    render(<AppWrapper initialEntries={["/dags?paused=false"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    expect(screen.queryByText("paused_dag")).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "filters.triggeredByMe.mine" }));
    await waitFor(() =>
      expect(vi.mocked(useDags).mock.lastCall?.[0]).toMatchObject({ paused: false, triggeredByMe: true }),
    );
    expect(screen.queryByText("paused_dag")).not.toBeInTheDocument();
  });

  it.each([
    { active: false, paused: true, value: "true" },
    { active: true, paused: undefined, value: "all" },
    { active: true, paused: undefined, value: "invalid" },
  ])("handles the explicit paused=$value parameter", async ({ active, paused, value }) => {
    render(<AppWrapper initialEntries={[`/dags?paused=${value}`]} />);

    await waitFor(() => expect(screen.getByText("paused_dag")).toBeInTheDocument());
    expect(Boolean(screen.queryByText("tutorial_taskflow_api_success"))).toBe(active);
    expect(vi.mocked(useDags).mock.lastCall?.[0]).toMatchObject({ paused });
  });
});
