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
import { Box } from "@chakra-ui/react";
import type { Chart, ChartData, ChartOptions } from "chart.js";
import { useRef, useState } from "react";
import { Line } from "react-chartjs-2";

import { formatUtcPlus8, sampleExtrema, isoMicros, type Point } from "./rayTimelineUtils";

const CHART_COLORS = {
  border: "#d7dce5",
  muted: "#6b7280",
};

export type TimelineZoom = {
  active?: boolean;
  message?: string;
  onRange: (range: { end_date: string; start_date: string } | undefined) => void;
};
type TimelineData = ChartData<"line", Array<Point>>;

export const RayTimeline = ({
  data,
  nodes,
  showLegend = false,
  zoom,
}: {
  readonly data: TimelineData;
  readonly nodes?: { max: number; stepSize: number };
  readonly showLegend?: boolean;
  readonly zoom?: TimelineZoom;
}) => {
  const chart = useRef<Chart<"line"> | null>(null);
  const selection = useRef<HTMLDivElement>(null);
  const origin = useRef<number | undefined>(undefined);
  const [width, setWidth] = useState(1000);
  const [range, setRange] = useState<[number, number]>();
  const times = data.datasets.flatMap((dataset) => dataset.data.map((point) => point.x));
  const [first, last] = range ?? (times.length > 0 ? [Math.min(...times), Math.max(...times)] : [0, 0]);
  const multiDay =
    formatUtcPlus8(isoMicros(first)).slice(0, 10) !== formatUtcPlus8(isoMicros(last)).slice(0, 10);
  const seconds = last - first < 600_000_000;
  const formatTime = (micros: number) => {
    const iso = isoMicros(micros);
    const time = formatUtcPlus8(iso);

    return last - first < 10_000_000 ? time.replace(" UTC", `${iso.slice(19, 26)} UTC`) : time;
  };
  const visible: ChartData<"line"> = {
    datasets: data.datasets.map((dataset) => {
      const points = dataset.data.filter(({ x }) => x >= first && x <= last);
      const values = points.map((point) => point.y);
      const plotted =
        points.length > width / 2
          ? sampleExtrema(values, Math.ceil((points.length * 4) / width)).map(({ x, y }) => ({
              x: points[x]?.x ?? first,
              y,
            }))
          : points;
      const radii = plotted.map((_, index) =>
        !Number.isFinite(plotted[index - 1]?.y) && !Number.isFinite(plotted[index + 1]?.y) ? 2 : 0,
      );

      return {
        ...dataset,
        borderWidth: 1.25,
        data: plotted,
        pointHoverRadius: 4,
        pointRadius: points.length <= width / 10 ? 2 : radii,
        spanGaps: false,
        tension: 0,
      };
    }),
  };
  const options: ChartOptions<"line"> = {
    animation: false,
    maintainAspectRatio: false,
    onResize: (_, size) => {
      if (size.width > 0) {
        setWidth(size.width);
      }
    },
    parsing: false,
    plugins: {
      legend: {
        display: showLegend,
        labels: { boxHeight: 3, boxWidth: 18, color: CHART_COLORS.muted, font: { size: 12 } },
        position: "bottom",
      },
      tooltip: {
        axis: "x",
        callbacks: {
          ...(nodes
            ? {
                label: (item) =>
                  `${item.dataset.label ?? ""}: ${item.parsed.y?.toLocaleString() ?? "-"} nodes`,
              }
            : {}),
          title: (items) => formatTime(items[0]?.parsed.x ?? 0),
        },
        intersect: false,
        mode: "nearest",
      },
    },
    scales: {
      x: {
        grid: { color: CHART_COLORS.border },
        max: last === first ? last + 500_000 : last,
        min: last === first ? first - 500_000 : first,
        ticks: {
          callback: (value) =>
            formatTime(Number(value)).slice(
              multiDay ? 5 : 11,
              last - first < 10_000_000 ? 26 : seconds ? 19 : 16,
            ),
          color: CHART_COLORS.muted,
          maxRotation: 0,
          maxTicksLimit: Math.max(2, Math.floor(width / (multiDay || last - first < 10_000_000 ? 135 : 85))),
          sampleSize: 10,
        },
        type: "linear",
      },
      y: {
        beginAtZero: true,
        grid: { color: CHART_COLORS.border },
        max: nodes?.max,
        ticks: {
          color: CHART_COLORS.muted,
          ...(nodes
            ? { callback: (value) => `${value.toLocaleString()} nodes`, stepSize: nodes.stepSize }
            : {}),
        },
      },
    },
  };
  const cancel = () => {
    origin.current = undefined;
    if (selection.current) {
      selection.current.hidden = true;
    }
  };

  return (
    <Box h="100%" position="relative">
      {zoom?.message === undefined ? undefined : (
        <Box aria-live="polite" bg="bg" position="absolute" right={2} top={0} zIndex={1}>
          {zoom.message}
        </Box>
      )}
      <Line
        aria-label="UTC+8 · 拖动框选放大，双击恢复全部时间"
        data={visible}
        onDoubleClick={() => {
          setRange(undefined);
          zoom?.onRange(undefined);
        }}
        onLostPointerCapture={cancel}
        onPointerDown={(event) => {
          const area = chart.current?.chartArea;
          const { offsetX, offsetY } = event.nativeEvent;

          if (
            !area ||
            event.button !== 0 ||
            offsetX < area.left ||
            offsetX > area.right ||
            offsetY < area.top ||
            offsetY > area.bottom
          ) {
            return;
          }
          event.currentTarget.setPointerCapture(event.pointerId);
          origin.current = offsetX;
        }}
        onPointerMove={(event) => {
          const area = chart.current?.chartArea;
          const box = selection.current;

          if (origin.current === undefined || !area || !box) {
            return;
          }
          const x = Math.max(area.left, Math.min(event.nativeEvent.offsetX, area.right));

          box.hidden = false;
          Object.assign(box.style, {
            height: `${area.height}px`,
            left: `${Math.min(origin.current, x)}px`,
            top: `${area.top}px`,
            width: `${Math.abs(origin.current - x)}px`,
          });
        }}
        onPointerUp={(event) => {
          const from = origin.current;
          const to = event.nativeEvent.offsetX;
          const scale = chart.current?.scales.x;

          cancel();
          if (from === undefined || !scale || Math.abs(to - from) < 5) {
            return;
          }
          const left = Math.max(first, Math.floor(scale.getValueForPixel(Math.min(from, to)) ?? first));
          const right = Math.min(last, Math.ceil(scale.getValueForPixel(Math.max(from, to)) ?? last));

          if (right > left) {
            if (zoom === undefined) {
              setRange([left, right]);
            } else {
              zoom.onRange({ end_date: isoMicros(right), start_date: isoMicros(left) });
            }
          }
        }}
        options={options}
        ref={chart}
        style={{ cursor: "crosshair", touchAction: "pan-y" }}
      />
      <div
        hidden
        ref={selection}
        style={{ background: "#2563eb30", pointerEvents: "none", position: "absolute" }}
      />
    </Box>
  );
};
