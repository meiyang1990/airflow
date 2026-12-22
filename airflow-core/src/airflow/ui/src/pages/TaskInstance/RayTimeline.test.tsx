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
import { fireEvent, render, screen } from "@testing-library/react";
import { useImperativeHandle, type Ref } from "react";
import type { ChartProps } from "react-chartjs-2";
import { describe, expect, it, vi } from "vitest";

import { Wrapper } from "src/utils/Wrapper";

import { RayTimeline } from "./RayTimeline";
import { sampleExtrema, seriesPoints, isoMicros, timeMicros } from "./rayTimelineUtils";

vi.mock("react-chartjs-2", () => ({
  Line: ({
    data,
    onDoubleClick,
    onPointerDown,
    onPointerUp,
    options,
    ref,
  }: { readonly ref: Ref<unknown> } & ChartProps<"line">) => {
    useImperativeHandle(ref, () => ({
      chartArea: { bottom: 200, left: 0, right: 1000, top: 0 },
      scales: { x: { getValueForPixel: (pixel: number) => pixel } },
    }));

    return (
      <canvas
        aria-label="Timeline"
        data-axis={options?.scales?.x?.type}
        data-testid="timeline"
        data-values={JSON.stringify(data.datasets[0]?.data)}
        onDoubleClick={onDoubleClick}
        onPointerDown={onPointerDown}
        onPointerUp={onPointerUp}
      />
    );
  },
}));

const canvas = () => screen.getByTestId("timeline");

const drag = (from: number, to: number) => {
  const element = canvas();

  element.setPointerCapture = vi.fn();
  const send = (type: string, x: number) => {
    const event = new MouseEvent(type, { bubbles: true, button: 0, clientX: x });

    Object.defineProperties(event, { offsetX: { value: x }, offsetY: { value: 40 } });
    fireEvent(element, event);
  };

  send("pointerdown", from);
  send("pointerup", to);
};

describe("RayTimeline", () => {
  it("requests real time boundaries between retained points and resets remotely", () => {
    const onRange = vi.fn();
    const points = [0, 100, 999].map((x, index) => ({ x, y: [1, 20, 5][index] ?? 0 }));

    render(<RayTimeline data={{ datasets: [{ data: points }] }} zoom={{ onRange }} />, { wrapper: Wrapper });
    drag(850, 200);
    expect(onRange).toHaveBeenCalledWith({
      end_date: isoMicros(850),
      start_date: isoMicros(200),
    });
    fireEvent.doubleClick(canvas());
    expect(onRange).toHaveBeenLastCalledWith(undefined);
  });

  it("orders UTC timestamps at microsecond precision and only breaks marked gaps", () => {
    const base = "2026-09-18T09:00:00";
    const start = timeMicros(`${base}Z`);
    const samples = seriesPoints([
      { sampled_at: `${base}.000002Z`, value: 3 },
      { sampled_at: `${base}Z`, value: 1 },
      { sampled_at: `${base}.000001Z`, value: 2 },
      { break_before: true, sampled_at: "2026-09-18T10:00:00Z", value: 4 },
    ]);

    expect(samples.map((point) => point.y)).toEqual([1, 2, 3, Number.NaN, 4]);
    expect(samples.slice(0, 3).map((point) => point.x)).toEqual([start, start + 1, start + 2]);
    expect(isoMicros(start + 2)).toBe(`${base}.000002Z`);
    render(<RayTimeline data={{ datasets: [{ data: samples }] }} />, { wrapper: Wrapper });
    expect(canvas().dataset.axis).toBe("linear");
    expect(canvas().dataset.values).toBe(JSON.stringify(samples));
  });
  it("retains extrema in time order, endpoints and gaps without changing samples", () => {
    const values = [4, 9, 5, 1, 6, Number.NaN, Number.NaN, 3, 2, 10, 7, 5];

    Object.freeze(values);
    expect(sampleExtrema(values, 6)).toEqual([0, 1, 3, 4, 5, 7, 8, 9, 11].map((x) => ({ x, y: values[x] })));
    expect(sampleExtrema([], 6)).toEqual([]);
    expect(sampleExtrema([2], 6)).toEqual([{ x: 0, y: 2 }]);
  });
  it("zooms into original samples in either direction and resets on double-click", () => {
    const values = Array.from({ length: 1000 }, (_, index) => index);
    const points = values.map((x) => ({ x, y: x }));

    render(<RayTimeline data={{ datasets: [{ data: points }] }} />, { wrapper: Wrapper });
    const displayed = () => JSON.parse(canvas().dataset.values ?? "[]") as Array<unknown>;
    const initial = displayed();

    expect(initial.length).toBeLessThan(values.length);
    drag(10, 12);
    expect(displayed()).toEqual(initial);
    drag(70, 20);
    expect(displayed()).toEqual(points.slice(20, 71));
    // The mock scale maps pointer positions to absolute time coordinates.
    drag(21, 29);
    expect(displayed()).toEqual(points.slice(21, 30));
    fireEvent.doubleClick(canvas());
    expect(displayed()).toEqual(initial);
  });
});
