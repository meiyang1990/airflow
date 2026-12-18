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
import { Box, Button, Code, Flex, Heading, Link, SimpleGrid, Spinner, Table, Text } from "@chakra-ui/react";
import { useQuery } from "@tanstack/react-query";
import axios from "axios";
import {
  CategoryScale,
  Chart as ChartJS,
  Filler,
  Legend,
  LinearScale,
  LineElement,
  PointElement,
  Tooltip,
  type ChartData,
  type ChartOptions,
} from "chart.js";
import type { ChangeEvent, ReactNode } from "react";
import { useMemo, useState } from "react";
import { Line } from "react-chartjs-2";
import { FiArrowRight, FiExternalLink, FiRefreshCw } from "react-icons/fi";
import { useParams, useSearchParams } from "react-router-dom";

import { useTaskInstanceServiceGetMappedTaskInstance } from "openapi/queries";
import { OpenAPI } from "openapi/requests/core/OpenAPI";
import { SearchParamsKeys } from "src/constants/searchParams";
import {
  getRayDashboardAvailability,
  type RayDashboardAvailability,
  rayDashboardAvailabilityQueryKey,
} from "src/hooks/useRayDashboardTabs";

/* eslint-disable i18next/no-literal-string, max-lines */
ChartJS.register(CategoryScale, LinearScale, PointElement, LineElement, Filler, Tooltip, Legend);

type Snapshot = {
  collected_at: string;
  id: string;
  payload?: unknown;
  section: string;
  source_error?: string | null;
  source_status?: string | null;
};

type MetricSample = {
  actor_name?: string | null;
  id: string;
  labels?: Record<string, unknown> | null;
  metric_name: string;
  metric_unit?: string | null;
  name?: string | null;
  pod_ip?: string | null;
  sampled_at: string;
  state?: string | null;
  value: number;
};

type ActorAliveTimelinePoint = {
  sampled_at: string;
  value: number;
};

type ActorAliveTimeline = {
  bucket_seconds: number;
  points: Array<ActorAliveTimelinePoint>;
};

type RaySection =
  | "actors"
  | "cluster"
  | "events"
  | "jobs"
  | "logs"
  | "metrics"
  | "objects"
  | "overview"
  | "placement_groups"
  | "progress"
  | "ray_data"
  | "tasks";

type JsonRecord = Record<string, unknown>;

const SECTION_ORDER: Array<RaySection> = [
  "overview",
  "jobs",
  "cluster",
  "actors",
  "tasks",
  "placement_groups",
  "objects",
  "metrics",
  "logs",
  "events",
  "progress",
  "ray_data",
];

const TABLE_KEYS = [
  "records",
  "jobs",
  "tasks",
  "actors",
  "nodes",
  "workers",
  "placement_groups",
  "objects",
  "logs",
  "events",
  "applications",
  "deployments",
  "replicas",
  "datasets",
  "operators",
  "data",
  "results",
  "rows",
];

const STATE_KEYS = ["state", "status", "job_status", "actor_state", "task_status"];
const TASK_STATE_KEYS = ["state", "status", "task_status", "scheduling_state"];
const CPU_METRIC_PATTERN = /(?:^|_)(?:cpu|cpus)(?:_|$)|cpu_utilization/u;
const MEMORY_METRIC_PATTERN = /(?:memory|mem)(?:_|$)/u;
const OBJECT_STORE_METRIC_PATTERN = /object_store|object_spill/u;
const MEMORY_VALUE_KEY_PATTERN = /(?:memory|mem|rss|uss|object_store|object_spill)/iu;
const BYTE_UNITS = new Set(["b", "byte", "bytes"]);
const MB_UNITS = new Set(["mb", "mib"]);
const GB_UNITS = new Set(["gb", "gib"]);
const BYTES_PER_MB = 1024 * 1024;
const BYTES_PER_GB = 1024 * BYTES_PER_MB;
const TASK_METRIC_PATTERN = /(?:^|_)tasks?(?:_|$)/u;
const THROUGHPUT_METRIC_PATTERN = /throughput|completed_per|tasks_per/u;
const DISK_METRIC_PATTERN = /(?:^|_)(?:disk|disks?)(?:_|$)/u;
const RAY_NODE_CPU_UTILIZATION_METRIC_NAME = "ray_node_cpu_utilization";
const RAY_NODE_DISK_USAGE_METRIC_NAME = "ray_node_disk_usage";
const RAY_NODE_MEM_USED_METRIC_NAME = "ray_node_mem_used";
const RAY_CLUSTER_ACTIVE_NODES_METRIC_NAME = "ray_cluster_active_nodes";
const RAY_CLUSTER_PENDING_NODES_METRIC_NAME = "ray_cluster_pending_nodes";
const POD_TIMELINE_NODE_TYPES = ["head", "worker"];
const POD_TIMELINE_METRICS = [
  { label: "cpu使用率", metricName: RAY_NODE_CPU_UTILIZATION_METRIC_NAME, value: "cpu" },
  { label: "memory使用", metricName: RAY_NODE_MEM_USED_METRIC_NAME, value: "memory" },
  { label: "磁盘使用", metricName: RAY_NODE_DISK_USAGE_METRIC_NAME, value: "disk" },
];
const ACTOR_STATE_OPTIONS = [
  "ALIVE_RUNNING_TASKS",
  "ALIVE_IDLE",
  "PENDING_CREATION",
  "ALIVE",
  "DEAD",
] as const;
const ACTOR_TIMELINE_BUCKET_SECONDS = 10;
const RAY_ACTORS_METRIC_NAME = "ray_actors";
const ALGO_OPERATOR_ACTOR_NAME = "AlgoOperatorActor";
const RAY_COLORS = {
  amber: "#f59e0b",
  bg: "light-dark(#edf1f5, #111827)",
  blue: "#3286f4",
  border: "light-dark(#dfe5ec, #374151)",
  green: "#4caf50",
  muted: "light-dark(#657384, #a9b2c3)",
  panel: "light-dark(#ffffff, #1f2937)",
  panelSoft: "light-dark(#f6f8fa, #243044)",
  red: "#ef4444",
  shell: "light-dark(#ffffff, #172033)",
  text: "light-dark(#1f2937, #f3f4f6)",
};
const CHART_COLORS = {
  border: "#d7dce5",
  muted: "#6b7280",
};
const UTC_PLUS_8_TIME_ZONE = "Asia/Shanghai";
const TIME_LIKE_FIELD_PATTERN =
  /(?:^|_)(?:time|timestamp|date|created|updated|started|ended|sampled|collected)(?:_|$)/u;
const NODE_RESOURCE_PREFIX = "node:";

const PANEL_BORDER = { borderColor: RAY_COLORS.border, borderStyle: "solid", borderWidth: 1 };
const MANUAL_REFRESH_QUERY_OPTIONS = {
  refetchInterval: false,
  refetchOnReconnect: false,
  refetchOnWindowFocus: false,
} as const;

const SECTION_LABELS: Record<RaySection, string> = {
  actors: "Actors",
  cluster: "Cluster",
  events: "Events",
  jobs: "Jobs",
  logs: "Logs",
  metrics: "Metrics",
  objects: "Objects",
  overview: "Overview",
  placement_groups: "Placement Groups",
  progress: "Progress",
  ray_data: "Ray Data",
  tasks: "Tasks",
};

const PRIMARY_NAV_SECTIONS: Array<RaySection> = [
  "overview",
  "jobs",
  "progress",
  "cluster",
  "actors",
  "tasks",
  "metrics",
  "logs",
];

const RayLogo = () => (
  <Box h="28px" position="relative" w="28px">
    {[
      { left: "2px", top: "10px" },
      { left: "12px", top: "2px" },
      { left: "20px", top: "14px" },
      { left: "10px", top: "20px" },
    ].map((position) => (
      <Box
        bg={RAY_COLORS.blue}
        borderRadius="50%"
        h="7px"
        key={`${position.left}-${position.top}`}
        left={position.left}
        position="absolute"
        top={position.top}
        w="7px"
        zIndex={1}
      />
    ))}
    <Box
      bg={RAY_COLORS.blue}
      h="2px"
      left="8px"
      position="absolute"
      top="9px"
      transform="rotate(-38deg)"
      w="9px"
    />
    <Box
      bg={RAY_COLORS.blue}
      h="2px"
      left="17px"
      position="absolute"
      top="12px"
      transform="rotate(56deg)"
      w="9px"
    />
    <Box
      bg={RAY_COLORS.blue}
      h="2px"
      left="13px"
      position="absolute"
      top="20px"
      transform="rotate(-27deg)"
      w="10px"
    />
  </Box>
);

const isRecord = (value: unknown): value is JsonRecord =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const renderJson = (value: unknown) => JSON.stringify(value, undefined, 2);

const formatUtcPlus8 = (datetime: string): string => {
  const date = new Date(datetime);

  if (isNaN(date.getTime())) {
    return datetime;
  }

  const parts = new Intl.DateTimeFormat("en-CA", {
    day: "2-digit",
    hour: "2-digit",
    hour12: false,
    minute: "2-digit",
    month: "2-digit",
    second: "2-digit",
    timeZone: UTC_PLUS_8_TIME_ZONE,
    year: "numeric",
  }).formatToParts(date);
  const partsByType = Object.fromEntries(parts.map((part) => [part.type, part.value]));

  return `${partsByType.year}-${partsByType.month}-${partsByType.day} ${partsByType.hour}:${partsByType.minute}:${partsByType.second} UTC+8`;
};

const formatUtcPlus8Time = (datetime: string): string => {
  const date = new Date(datetime);

  if (isNaN(date.getTime())) {
    return datetime;
  }

  return new Intl.DateTimeFormat("en-CA", {
    hour: "2-digit",
    hour12: false,
    minute: "2-digit",
    timeZone: UTC_PLUS_8_TIME_ZONE,
  }).format(date);
};

const formatValue = (value: unknown): string => {
  if (value === undefined || value === null || value === "") {
    return "-";
  }

  if (typeof value === "number") {
    return Number.isInteger(value)
      ? value.toLocaleString()
      : value.toLocaleString(undefined, { maximumFractionDigits: 3 });
  }

  if (typeof value === "boolean") {
    return value ? "true" : "false";
  }

  if (typeof value === "string") {
    return value;
  }

  return renderJson(value);
};

const getProgressPayload = (payload: unknown): JsonRecord => (isRecord(payload) ? payload : {});

const formatProgressEta = (seconds: unknown): string => {
  if (typeof seconds !== "number" || !Number.isFinite(seconds) || seconds < 0) {
    return "正在建立预估";
  }
  const minutes = Math.ceil(seconds / 60);

  return minutes < 60 ? `约 ${minutes} 分钟` : `约 ${Math.floor(minutes / 60)} 小时 ${minutes % 60} 分钟`;
};

const formatProgressHeartbeat = (timestamp: unknown): string => {
  if (typeof timestamp !== "number" || !Number.isFinite(timestamp) || timestamp <= 0) {
    return "尚未收到工作进度心跳";
  }

  return `${new Date(timestamp * 1000).toLocaleString("zh-CN", {
    hour12: false,
    timeZone: UTC_PLUS_8_TIME_ZONE,
  })} 北京时间`;
};

const formatEstimatedCompletion = (timestamp: unknown): string => {
  if (typeof timestamp !== "number" || !Number.isFinite(timestamp) || timestamp <= 0) {
    return "暂不能预测";
  }

  return `${new Date(timestamp * 1000).toLocaleString("zh-CN", {
    hour12: false,
    timeZone: UTC_PLUS_8_TIME_ZONE,
  })} 北京时间`;
};

const formatProgressElapsed = (startedAt: unknown): string => {
  if (typeof startedAt !== "number" || !Number.isFinite(startedAt) || startedAt <= 0) {
    return "—";
  }
  const elapsedSeconds = Math.max(0, Math.floor(Date.now() / 1000 - startedAt));
  const minutes = Math.floor(elapsedSeconds / 60);

  return minutes === 0 ? `${elapsedSeconds} seconds` : `${minutes} minutes ${elapsedSeconds % 60} seconds`;
};

const isFailedStatus = (status?: string | null) => {
  const normalizedStatus = status?.toLowerCase() ?? "";

  return (
    normalizedStatus.includes("fail") ||
    normalizedStatus.includes("error") ||
    normalizedStatus.includes("dead")
  );
};

const getProgressState = (payload: JsonRecord): { color: string; label: string } => {
  if (payload.is_stalled === true || payload.phase === "stalled") {
    return { color: "red.600", label: "进度心跳已停滞；任务状态未被此提示改变" };
  }
  if (payload.phase === "completed") {
    return { color: "green.600", label: "本波任务已完成，等待任务最终状态同步" };
  }
  if (Object.keys(payload).length === 0) {
    return { color: "gray.600", label: "正在初始化，尚无可计量的处理进度" };
  }
  if (payload.total_known === false) {
    return { color: "blue.600", label: "正在读取输入，尚未确定总量" };
  }
  if (payload.eta_seconds === null || payload.eta_seconds === undefined) {
    return { color: "orange.600", label: "正在建立 ETA 样本；不会在初始化阶段给出估算" };
  }

  return { color: "blue.600", label: "处理进度与 ETA 来自最近观测窗口" };
};

const formatDecimal = (value: number) =>
  Number.isInteger(value)
    ? value.toLocaleString()
    : value.toLocaleString(undefined, { maximumFractionDigits: 2 });

const getStageSummaries = (payload: JsonRecord): Array<JsonRecord> =>
  (Array.isArray(payload.stage_summaries) ? payload.stage_summaries : [])
    .filter(isRecord)
    .filter(
      (stage) =>
        typeof stage.stage_position === "number" &&
        Number.isInteger(stage.stage_position) &&
        stage.stage_position > 0 &&
        typeof stage.stage_name === "string" &&
        stage.stage_name.trim().length > 0,
    )
    .sort((left, right) => Number(left.stage_position) - Number(right.stage_position));

const getStageProgressPercent = (stage: JsonRecord): number | undefined => {
  const processedUnits = stage.processed_units;
  const totalUnits = stage.total_units;

  if (
    stage.total_known === false ||
    typeof processedUnits !== "number" ||
    !Number.isFinite(processedUnits) ||
    processedUnits < 0 ||
    typeof totalUnits !== "number" ||
    !Number.isFinite(totalUnits) ||
    totalUnits <= 0
  ) {
    return undefined;
  }

  return Math.max(0, Math.min(100, (processedUnits / totalUnits) * 100));
};

const formatStageProgressPercent = (stage: JsonRecord): string => {
  const percent = getStageProgressPercent(stage);

  return percent === undefined ? "—" : `${formatDecimal(percent)}%`;
};

const formatProgressCounts = (data: JsonRecord): string => {
  const processed = formatValue(data.processed_units);
  const total = formatValue(data.total_units);
  const unit = formatValue(data.unit_type);

  return data.total_known === false
    ? `${processed} processed · ${total} ${unit} discovered`
    : `${processed} / ${total} ${unit}`;
};

const formatStageLabel = (stage: JsonRecord): string =>
  `Stage ${formatValue(stage.stage_position)}: ${formatValue(stage.stage_name)}`;

const normalizeUnit = (unit?: string | null) => unit?.trim().toLowerCase();

const formatMetricValue = (value: number, unit?: string | null) =>
  `${formatValue(value)}${unit === undefined || unit === null ? "" : ` ${unit}`}`;

const getMemoryBytes = (value: number, unit?: string | null) => {
  const normalizedUnit = normalizeUnit(unit);

  if (normalizedUnit === undefined || BYTE_UNITS.has(normalizedUnit)) {
    return value;
  }

  if (MB_UNITS.has(normalizedUnit)) {
    return value * BYTES_PER_MB;
  }

  if (GB_UNITS.has(normalizedUnit)) {
    return value * BYTES_PER_GB;
  }

  return undefined;
};

const formatMemoryValue = (value: number, unit?: string | null) => {
  const bytes = getMemoryBytes(value, unit);

  if (bytes === undefined) {
    return formatMetricValue(value, unit);
  }

  if (Math.abs(bytes) >= BYTES_PER_GB) {
    return `${formatDecimal(bytes / BYTES_PER_GB)} GB`;
  }

  return `${formatDecimal(bytes / BYTES_PER_MB)} MB`;
};

const getGigabytesValue = (value: number, unit?: string | null) => {
  const bytes = getMemoryBytes(value, unit);
  const gigabytes = bytes === undefined ? value : bytes / BYTES_PER_GB;

  return Math.round(gigabytes * 100) / 100;
};

const toGigabyteMetricSample = (sample: MetricSample): MetricSample => ({
  ...sample,
  metric_unit: "GB",
  value: getGigabytesValue(sample.value, sample.metric_unit),
});

const isMemoryValueKey = (key: string) => MEMORY_VALUE_KEY_PATTERN.test(key.toLowerCase());

const isMemoryMetricSample = (sample: MetricSample) =>
  isMemoryValueKey(sample.metric_name) && normalizeUnit(sample.metric_unit) !== "%";

const getMetricComparableValue = (sample: MetricSample) =>
  isMemoryMetricSample(sample)
    ? (getMemoryBytes(sample.value, sample.metric_unit) ?? sample.value)
    : sample.value;

const getMemoryChartUnit = (samples: Array<MetricSample>, metricName: string) => {
  const memoryBytes = samples
    .filter((sample) => sample.metric_name === metricName && isMemoryMetricSample(sample))
    .map((sample) => Math.abs(getMemoryBytes(sample.value, sample.metric_unit) ?? sample.value));
  const maxBytes = Math.max(...memoryBytes);

  return maxBytes >= BYTES_PER_GB ? "GB" : "MB";
};

const getMetricChartValue = (sample: MetricSample | undefined, chartUnit: string | undefined) => {
  if (sample === undefined) {
    return Number.NaN;
  }

  if (!isMemoryMetricSample(sample) || chartUnit === undefined) {
    return sample.value;
  }

  const bytes = getMemoryBytes(sample.value, sample.metric_unit);

  if (bytes === undefined) {
    return sample.value;
  }

  return chartUnit === "GB" ? bytes / BYTES_PER_GB : bytes / BYTES_PER_MB;
};

const formatTableValue = (key: string, value: unknown): string =>
  typeof value === "string" && TIME_LIKE_FIELD_PATTERN.test(key)
    ? formatUtcPlus8(value)
    : typeof value === "number" && isMemoryValueKey(key)
      ? formatMemoryValue(value)
      : formatValue(value);

const formatJsonValueForDisplay = (value: unknown, key = ""): unknown => {
  if (typeof value === "string") {
    return TIME_LIKE_FIELD_PATTERN.test(key) ? formatUtcPlus8(value) : value;
  }

  if (typeof value === "number" && isMemoryValueKey(key)) {
    return formatMemoryValue(value);
  }

  if (Array.isArray(value)) {
    return value.map((item) => formatJsonValueForDisplay(item));
  }

  if (isRecord(value)) {
    return Object.fromEntries(
      Object.entries(value).map(([entryKey, entryValue]) => [
        entryKey,
        formatJsonValueForDisplay(entryValue, entryKey),
      ]),
    );
  }

  return value;
};

const getSectionLabel = (section: string) =>
  section in SECTION_LABELS ? SECTION_LABELS[section as RaySection] : section;

const normalizeStatus = (value?: string | null) =>
  value === undefined || value === null || value === "" ? "-" : value.replaceAll("_", " ").toUpperCase();

const normalizeState = (value: unknown): string | undefined =>
  typeof value === "string" && value !== "" ? value.toLowerCase() : undefined;

const getStateFromRow = (row: JsonRecord, keys: Array<string>) =>
  keys.map((key) => normalizeState(row[key])).find((value) => value !== undefined);

const countRowsByState = (rows: Array<JsonRecord>, keys: Array<string>, patterns: Array<RegExp>) =>
  rows.filter((row) => {
    const state = getStateFromRow(row, keys);

    return state !== undefined && patterns.some((pattern) => pattern.test(state));
  }).length;

const getValueByPath = (row: JsonRecord, key: string) =>
  key.split(".").reduce<unknown>((value, pathPart) => (isRecord(value) ? value[pathPart] : undefined), row);

const getNumericField = (row: JsonRecord, keys: Array<string>) =>
  keys.map((key) => getValueByPath(row, key)).find((value): value is number => typeof value === "number");

const getClusterResourceTotals = (rows: Array<JsonRecord>) => {
  const resourceRow = rows.find((row) => row.id === "cluster_resources");

  return {
    cpu: resourceRow === undefined ? undefined : getNumericField(resourceRow, ["CPU", "cpu"]),
    memory: resourceRow === undefined ? undefined : getNumericField(resourceRow, ["memory", "Memory"]),
    objectStoreMemory:
      resourceRow === undefined
        ? undefined
        : getNumericField(resourceRow, ["object_store_memory", "objectStoreMemory"]),
  };
};

const getClusterAvailableResources = (rows: Array<JsonRecord>) => {
  const resourceRow = rows.find((row) => row.id === "available_resources");

  return {
    cpu: resourceRow === undefined ? undefined : getNumericField(resourceRow, ["CPU", "cpu"]),
    memory: resourceRow === undefined ? undefined : getNumericField(resourceRow, ["memory", "Memory"]),
    objectStoreMemory:
      resourceRow === undefined
        ? undefined
        : getNumericField(resourceRow, ["object_store_memory", "objectStoreMemory"]),
  };
};

const formatResourceUsage = (used: number | undefined, total: number | undefined, unit?: "memory") => {
  if (used === undefined || total === undefined) {
    return "-";
  }

  if (unit === "memory") {
    return `${formatMemoryValue(used)} / ${formatMemoryValue(total)}`;
  }

  return `${formatDecimal(used)} / ${formatDecimal(total)}`;
};

const getResourceUsed = (total: number | undefined, available: number | undefined) =>
  total === undefined || available === undefined ? undefined : Math.max(total - available, 0);

const getMetricSamplesByPattern = (samples: Array<MetricSample>, pattern: RegExp) =>
  samples.filter((sample) => pattern.test(sample.metric_name.toLowerCase()));

const getLatestMetricSample = (samples: Array<MetricSample>, pattern: RegExp) =>
  getMetricSamplesByPattern(samples, pattern).sort((left, right) =>
    right.sampled_at.localeCompare(left.sampled_at),
  )[0];

const getPeakMetricSample = (samples: Array<MetricSample>, pattern: RegExp) =>
  getMetricSamplesByPattern(samples, pattern).sort(
    (left, right) => getMetricComparableValue(right) - getMetricComparableValue(left),
  )[0];

const formatMetricSample = (sample: MetricSample | undefined) =>
  sample === undefined
    ? "-"
    : isMemoryMetricSample(sample)
      ? formatMemoryValue(sample.value, sample.metric_unit)
      : formatMetricValue(sample.value, sample.metric_unit);

const getMetricLabel = (sample: MetricSample, keys: Array<string>) => {
  const { labels } = sample;

  if (labels === undefined || labels === null) {
    return undefined;
  }

  return keys
    .map((key) => labels[key])
    .find((value): value is number | string => typeof value === "string" || typeof value === "number")
    ?.toString();
};

const getMetricPodIp = (sample: MetricSample) =>
  sample.pod_ip ?? getMetricLabel(sample, ["pod_ip", "podIP", "pod", "instance", "node", "NodeID"]);

const getLatestNodeCountSample = (
  samples: Array<MetricSample>,
  metricName: typeof RAY_CLUSTER_ACTIVE_NODES_METRIC_NAME | typeof RAY_CLUSTER_PENDING_NODES_METRIC_NAME,
  nodeName: "worker",
) =>
  samples
    .filter((sample) => sample.metric_name === metricName && sample.name === nodeName)
    .sort((left, right) => right.sampled_at.localeCompare(left.sampled_at))[0];

const getNodeCountSamples = (
  samples: Array<MetricSample>,
  metricName: typeof RAY_CLUSTER_ACTIVE_NODES_METRIC_NAME | typeof RAY_CLUSTER_PENDING_NODES_METRIC_NAME,
  nodeName: "worker",
) =>
  samples
    .filter((sample) => sample.metric_name === metricName && sample.name === nodeName)
    .sort((left, right) => left.sampled_at.localeCompare(right.sampled_at));

const getRowsFromPayload = (payload: unknown): Array<JsonRecord> => {
  if (Array.isArray(payload)) {
    return payload.filter(isRecord);
  }

  if (!isRecord(payload)) {
    return [];
  }

  for (const key of TABLE_KEYS) {
    const value = payload[key];

    if (Array.isArray(value)) {
      return value.filter(isRecord);
    }
  }

  return [];
};

const getPeakRowsFromSnapshots = (snapshots: Array<Snapshot>, section: RaySection) =>
  snapshots
    .filter((snapshot) => snapshot.section === section)
    .map((snapshot) => getRowsFromPayload(snapshot.payload))
    .sort((left, right) => right.length - left.length)[0] ?? [];

const getPeakActorAliveCount = (timeline?: ActorAliveTimeline) =>
  Math.max(0, ...(timeline?.points ?? []).map((point) => point.value));

const getLatestActorAliveCount = (timeline?: ActorAliveTimeline) => timeline?.points.at(-1)?.value ?? 0;

const getMetricSampleBucket = (sample: MetricSample, bucketSeconds: number) => {
  const timestamp = Date.parse(sample.sampled_at);

  if (Number.isNaN(timestamp)) {
    return sample.sampled_at;
  }

  return new Date(Math.floor(timestamp / (bucketSeconds * 1000)) * bucketSeconds * 1000).toISOString();
};

const getBucketedPodMetricSamples = (
  samples: Array<MetricSample>,
  bucketSeconds: number,
): Array<MetricSample> => {
  const latestSampleByBucketAndPod = samples.reduce<Map<string, MetricSample>>((result, sample) => {
    const podIp = getMetricPodIp(sample);

    if (podIp === undefined) {
      return result;
    }

    const bucket = getMetricSampleBucket(sample, bucketSeconds);
    const key = `${bucket}:${podIp}`;
    const currentSample = result.get(key);

    if (
      currentSample === undefined ||
      sample.sampled_at.localeCompare(currentSample.sampled_at) > 0 ||
      (sample.sampled_at === currentSample.sampled_at && sample.id.localeCompare(currentSample.id) > 0)
    ) {
      result.set(key, { ...sample, sampled_at: bucket });
    }

    return result;
  }, new Map<string, MetricSample>());

  return [...latestSampleByBucketAndPod.values()].sort((left, right) =>
    left.sampled_at.localeCompare(right.sampled_at),
  );
};

const getJobRows = (dashboard: RayDashboardAvailability["dashboard"], payload: unknown) => {
  const rows = getRowsFromPayload(payload);

  if (rows.length > 0) {
    return rows;
  }

  return [
    {
      dashboard_url: dashboard.dashboard_url,
      entrypoint: dashboard.collector_metadata?.entrypoint,
      job_id: dashboard.ray_job_id,
      namespace: dashboard.ray_namespace,
      status: dashboard.status,
      submission_id: dashboard.ray_submission_id,
      updated_at: dashboard.updated_at,
    },
  ];
};

const countStates = (rows: Array<JsonRecord>) =>
  rows.reduce<Record<string, number>>((counts, row) => {
    const state = STATE_KEYS.map((key) => row[key]).find((value) => typeof value === "string");
    const stateKey = typeof state === "string" && state !== "" ? state : "unknown";

    return { ...counts, [stateKey]: (counts[stateKey] ?? 0) + 1 };
  }, {});

const getTableColumns = (rows: Array<JsonRecord>) => {
  const columns = new Set<string>();

  rows.slice(0, 20).forEach((row) => {
    Object.keys(row)
      .filter((key) => !isRecord(row[key]) && !Array.isArray(row[key]))
      .slice(0, 8)
      .forEach((key) => columns.add(key));
  });

  return [...columns].slice(0, 8);
};

const isNodeResourceKey = (key: string) => key.startsWith(NODE_RESOURCE_PREFIX);

const getNodeAddressFromResourceKey = (key: string) => key.slice(NODE_RESOURCE_PREFIX.length);

const getClusterResourceRows = (rows: Array<JsonRecord>) =>
  rows.map((row) => Object.fromEntries(Object.entries(row).filter(([key]) => !isNodeResourceKey(key))));

const getClusterNodeRows = (rows: Array<JsonRecord>) => {
  const nodesByAddress = rows.reduce<Map<string, JsonRecord>>((nodes, row) => {
    Object.entries(row)
      .filter(([key]) => isNodeResourceKey(key))
      .forEach(([key, value]) => {
        const address = getNodeAddressFromResourceKey(key);
        const existingNode = nodes.get(address);

        const formattedValue = formatValue(value);

        nodes.set(address, {
          ip: address,
          resources:
            existingNode?.resources === undefined || existingNode.resources === "-"
              ? formattedValue
              : existingNode.resources,
        });
      });

    return nodes;
  }, new Map<string, JsonRecord>());

  return [...nodesByAddress.values()].sort((left, right) =>
    formatValue(left.ip).localeCompare(formatValue(right.ip)),
  );
};

const SummaryCard = ({
  label,
  meta,
  value,
}: {
  readonly label: string;
  readonly meta?: ReactNode;
  readonly value: ReactNode;
}) => (
  <Box {...PANEL_BORDER} bg={RAY_COLORS.panel} minH="72px" p={2.5}>
    <Text color={RAY_COLORS.muted} fontSize="11px" fontWeight="700" mb={1.5} textTransform="uppercase">
      {label}
    </Text>
    <Text color={RAY_COLORS.text} fontSize="18px" fontWeight="750" lineClamp={2} lineHeight="1.2">
      {value}
    </Text>
    {meta === undefined ? undefined : (
      <Text color={RAY_COLORS.muted} fontSize="11px" mt={1}>
        {meta}
      </Text>
    )}
  </Box>
);

const SectionFrame = ({
  children,
  meta,
  title,
}: {
  readonly children: ReactNode;
  readonly meta?: ReactNode;
  readonly title: string;
}) => (
  <Box {...PANEL_BORDER} bg={RAY_COLORS.panel} p={3}>
    <Flex alignItems="baseline" justifyContent="space-between" mb={2.5} wrap="wrap">
      <Text color={RAY_COLORS.text} fontSize="14px" fontWeight="750">
        {title}
      </Text>
      {meta === undefined ? undefined : (
        <Text color={RAY_COLORS.muted} fontSize="11px">
          {meta}
        </Text>
      )}
    </Flex>
    {children}
  </Box>
);

const StateBreakdown = ({ states }: { readonly states: Record<string, number> }) => (
  <Flex direction="column" gap={2.5}>
    {Object.entries(states).map(([state, count]) => {
      const maxCount = Math.max(...Object.values(states));
      const width = maxCount === 0 ? 0 : Math.max((count / maxCount) * 100, 8);
      const normalizedState = state.toLowerCase();
      const color =
        normalizedState.includes("finish") ||
        normalizedState.includes("success") ||
        normalizedState.includes("alive")
          ? RAY_COLORS.green
          : normalizedState.includes("pending") || normalizedState.includes("retry")
            ? RAY_COLORS.amber
            : normalizedState.includes("fail") ||
                normalizedState.includes("error") ||
                normalizedState.includes("dead")
              ? RAY_COLORS.red
              : RAY_COLORS.blue;

      return (
        <Box
          alignItems="center"
          display="grid"
          gap={2}
          gridTemplateColumns="82px minmax(0, 1fr) 40px"
          key={state}
        >
          <Text color={RAY_COLORS.muted} fontSize="12px" lineHeight="1">
            {state}
          </Text>
          <Box bg={RAY_COLORS.panelSoft} h="8px" overflow="hidden">
            <Box bg={color} h="100%" w={`${width}%`} />
          </Box>
          <Text color={RAY_COLORS.muted} fontSize="12px" lineHeight="1" textAlign="right">
            {count}
          </Text>
        </Box>
      );
    })}
  </Flex>
);

const getStatusColor = (status?: string | null): "amber" | "green" | "muted" | "red" => {
  const normalizedStatus = status?.toLowerCase() ?? "";

  if (
    normalizedStatus.includes("ok") ||
    normalizedStatus.includes("healthy") ||
    normalizedStatus.includes("run")
  ) {
    return "green";
  }

  if (
    normalizedStatus.includes("warn") ||
    normalizedStatus.includes("pending") ||
    normalizedStatus.includes("retry")
  ) {
    return "amber";
  }

  if (
    normalizedStatus.includes("fail") ||
    normalizedStatus.includes("error") ||
    normalizedStatus.includes("dead")
  ) {
    return "red";
  }

  return "muted";
};

const StatusText = ({ value }: { readonly value?: string | null }) => {
  const colorByStatus = {
    amber: RAY_COLORS.amber,
    green: RAY_COLORS.green,
    muted: RAY_COLORS.muted,
    red: RAY_COLORS.red,
  };
  const statusColor = getStatusColor(value);

  return (
    <Text as="span" color={colorByStatus[statusColor]} fontWeight="750">
      {normalizeStatus(value)}
    </Text>
  );
};

const RayBadge = ({
  children,
  kind = "muted",
}: {
  readonly children: ReactNode;
  readonly kind?: "blue" | "green" | "muted";
}) => {
  const palette = {
    blue: {
      bg: "light-dark(#e8f0ff, #13284f)",
      border: "light-dark(#bcd2ff, #315fa8)",
      color: "light-dark(#174ea6, #bfdbfe)",
    },
    green: {
      bg: "light-dark(#e9f8ef, #143322)",
      border: "light-dark(#a8dfbc, #1f6f3e)",
      color: "light-dark(#116329, #86efac)",
    },
    muted: {
      bg: RAY_COLORS.panelSoft,
      border: RAY_COLORS.border,
      color: RAY_COLORS.muted,
    },
  }[kind];

  return (
    <Box
      bg={palette.bg}
      borderColor={palette.border}
      borderStyle="solid"
      borderWidth={1}
      color={palette.color}
      fontSize="11px"
      fontWeight="700"
      lineHeight="1"
      px={1.5}
      py={1.5}
      whiteSpace="nowrap"
    >
      {children}
    </Box>
  );
};

const RayTable = ({ children }: { readonly children: ReactNode }) => (
  <Box overflowX="auto">
    <Table.Root
      css={{
        "& td": {
          borderBottomColor: RAY_COLORS.border,
          color: RAY_COLORS.text,
          fontSize: "12px",
          padding: "9px 8px",
          whiteSpace: "nowrap",
        },
        "& th": {
          borderBottomColor: RAY_COLORS.border,
          color: RAY_COLORS.muted,
          fontSize: "12px",
          fontWeight: "750",
          padding: "9px 8px",
          whiteSpace: "nowrap",
        },
      }}
      size="sm"
    >
      {children}
    </Table.Root>
  </Box>
);

const KeyValueList = ({ rows }: { readonly rows: Array<[string, ReactNode]> }) => (
  <Flex direction="column" gap={0}>
    {rows.map(([label, value]) => (
      <Box
        borderBottomColor={RAY_COLORS.border}
        borderBottomStyle="solid"
        borderBottomWidth={1}
        display="grid"
        gap={2}
        gridTemplateColumns="120px minmax(0, 1fr)"
        key={label}
        py={2}
      >
        <Text color={RAY_COLORS.muted} fontSize="12px" fontWeight="700">
          {label}
        </Text>
        <Text color={RAY_COLORS.text} fontSize="12px" minW={0} overflowWrap="anywhere">
          {value}
        </Text>
      </Box>
    ))}
  </Flex>
);

const GenericSectionTable = ({
  emptyText,
  rows,
}: {
  readonly emptyText: string;
  readonly rows: Array<JsonRecord>;
}) => {
  const columns = getTableColumns(rows);

  if (rows.length === 0 || columns.length === 0) {
    return <Text color={RAY_COLORS.muted}>{emptyText}</Text>;
  }

  return (
    <RayTable>
      <Table.Header>
        <Table.Row>
          {columns.map((column) => (
            <Table.ColumnHeader key={column}>{column}</Table.ColumnHeader>
          ))}
        </Table.Row>
      </Table.Header>
      <Table.Body>
        {rows.slice(0, 10).map((row, index) => (
          // eslint-disable-next-line react/no-array-index-key
          <Table.Row key={index}>
            {columns.map((column) => (
              <Table.Cell
                key={column}
                maxW="280px"
                overflow="hidden"
                textOverflow="ellipsis"
                whiteSpace="nowrap"
              >
                {formatTableValue(column, row[column])}
              </Table.Cell>
            ))}
          </Table.Row>
        ))}
      </Table.Body>
    </RayTable>
  );
};

const getMetricChartSeriesKey = (sample: MetricSample, groupByPodIp: boolean) =>
  groupByPodIp ? getMetricPodIp(sample) : sample.metric_name;

const MetricChart = ({
  groupByPodIp = false,
  maxSeries = 4,
  samples,
}: {
  readonly groupByPodIp?: boolean;
  readonly maxSeries?: number;
  readonly samples: Array<MetricSample>;
}) => {
  const seriesKeys = [
    ...new Set(
      samples
        .map((sample) => getMetricChartSeriesKey(sample, groupByPodIp))
        .filter((value): value is string => value !== undefined),
    ),
  ].slice(0, maxSeries);
  const labels = [...new Set(samples.map((sample) => sample.sampled_at))].sort();
  const colors = ["#2563eb", "#16a34a", "#d97706", "#7c3aed"];
  const chartUnitsBySeriesKey = Object.fromEntries(
    seriesKeys.map((seriesKey) => [
      seriesKey,
      samples.some(
        (sample) =>
          getMetricChartSeriesKey(sample, groupByPodIp) === seriesKey && isMemoryMetricSample(sample),
      )
        ? getMemoryChartUnit(
            samples.filter((sample) => getMetricChartSeriesKey(sample, groupByPodIp) === seriesKey),
            samples.find((sample) => getMetricChartSeriesKey(sample, groupByPodIp) === seriesKey)
              ?.metric_name ?? "",
          )
        : undefined,
    ]),
  );
  const data: ChartData<"line"> = {
    datasets: seriesKeys.map((seriesKey, index) => ({
      backgroundColor: `${colors[index] ?? colors[0]}22`,
      borderColor: colors[index] ?? colors[0],
      data: labels.map((label) =>
        getMetricChartValue(
          samples.find(
            (sample) =>
              getMetricChartSeriesKey(sample, groupByPodIp) === seriesKey && sample.sampled_at === label,
          ),
          chartUnitsBySeriesKey[seriesKey],
        ),
      ),
      fill: false,
      label:
        chartUnitsBySeriesKey[seriesKey] === undefined
          ? seriesKey
          : `${seriesKey} (${chartUnitsBySeriesKey[seriesKey]})`,
      pointRadius: 2,
      tension: 0.25,
    })),
    labels,
  };
  const options: ChartOptions<"line"> = {
    maintainAspectRatio: false,
    plugins: {
      legend: {
        display: true,
        labels: {
          boxHeight: 3,
          boxWidth: 18,
          color: CHART_COLORS.muted,
          font: {
            size: 12,
          },
        },
        position: "bottom",
      },
      tooltip: {
        callbacks: {
          title: (items) => formatUtcPlus8(String(labels[items[0]?.dataIndex ?? 0] ?? "")),
        },
        intersect: false,
        mode: "index",
      },
    },
    responsive: true,
    scales: {
      x: {
        grid: {
          color: CHART_COLORS.border,
        },
        ticks: {
          callback: (value) => formatUtcPlus8(String(labels[Number(value)] ?? value)),
          color: CHART_COLORS.muted,
          maxRotation: 0,
        },
      },
      y: {
        beginAtZero: true,
        grid: {
          color: CHART_COLORS.border,
        },
        ticks: {
          color: CHART_COLORS.muted,
        },
      },
    },
  };

  return (
    <Box {...PANEL_BORDER} h="226px" p={2} w="100%">
      <Line data={data} options={options} />
    </Box>
  );
};

const getPodMetricSamples = (samples: Array<MetricSample>, metric: string) => {
  if (metric === "cpu") {
    return samples
      .filter((sample) => sample.metric_name === RAY_NODE_CPU_UTILIZATION_METRIC_NAME)
      .map((sample) => ({
        ...sample,
        metric_unit: "%",
      }));
  }

  if (metric === "memory") {
    return samples
      .filter((sample) => sample.metric_name === RAY_NODE_MEM_USED_METRIC_NAME)
      .map(toGigabyteMetricSample);
  }

  if (metric === "disk") {
    return samples
      .filter((sample) => sample.metric_name === RAY_NODE_DISK_USAGE_METRIC_NAME)
      .map(toGigabyteMetricSample);
  }

  return getMetricSamplesByPattern(samples, DISK_METRIC_PATTERN);
};

const getPodTimelineMetricName = (metric: string) =>
  POD_TIMELINE_METRICS.find((option) => option.value === metric)?.metricName ??
  RAY_NODE_CPU_UTILIZATION_METRIC_NAME;

const getTopPodIpsByPeakValue = (samples: Array<MetricSample>, limit: number) => {
  const peakValueByPodIp = samples.reduce<Map<string, number>>((result, sample) => {
    const podIp = getMetricPodIp(sample);

    if (podIp !== undefined) {
      result.set(podIp, Math.max(result.get(podIp) ?? Number.NEGATIVE_INFINITY, sample.value));
    }

    return result;
  }, new Map<string, number>());

  return [...peakValueByPodIp.entries()]
    .sort((left, right) => right[1] - left[1])
    .slice(0, limit)
    .map(([podIp]) => podIp);
};

const OverviewSelect = ({
  children,
  label,
  onChange,
  value,
}: {
  readonly children: ReactNode;
  readonly label: string;
  readonly onChange: (value: string) => void;
  readonly value: string;
}) => (
  <Box as="label" display="grid" gap={1.5} minW={0}>
    <Text color={RAY_COLORS.muted} fontSize="12px" fontWeight="650">
      {label}
    </Text>
    <select
      onChange={(event: ChangeEvent<HTMLSelectElement>) => onChange(event.currentTarget.value)}
      style={{
        background: RAY_COLORS.panelSoft,
        border: `1px solid ${RAY_COLORS.border}`,
        color: RAY_COLORS.text,
        font: "inherit",
        fontSize: "13px",
        height: "34px",
        minWidth: 0,
        padding: "0 10px",
        width: "100%",
      }}
      value={value}
    >
      {children}
    </select>
  </Box>
);

const ActorAliveTimeline = ({
  actorAliveTimeline,
  isFetching,
}: {
  readonly actorAliveTimeline?: ActorAliveTimeline;
  readonly isFetching: boolean;
}) => {
  const points = actorAliveTimeline?.points ?? [];
  const labels = points.map((point) => point.sampled_at);
  const data: ChartData<"line"> = {
    datasets: [
      {
        backgroundColor: `${RAY_COLORS.blue}22`,
        borderColor: RAY_COLORS.blue,
        data: points.map((point) => point.value),
        fill: true,
        label: "Alive actors",
        pointRadius: 2,
        tension: 0.25,
      },
    ],
    labels,
  };
  const options: ChartOptions<"line"> = {
    maintainAspectRatio: false,
    plugins: {
      legend: {
        display: false,
      },
      tooltip: {
        callbacks: {
          title: (items) => formatUtcPlus8(labels[items[0]?.dataIndex ?? 0] ?? ""),
        },
        intersect: false,
        mode: "index",
      },
    },
    responsive: true,
    scales: {
      x: {
        grid: {
          color: CHART_COLORS.border,
        },
        ticks: {
          callback: (value) => formatUtcPlus8Time(labels[Number(value)] ?? String(value)),
          color: CHART_COLORS.muted,
          maxRotation: 0,
        },
      },
      y: {
        beginAtZero: true,
        grid: {
          color: CHART_COLORS.border,
        },
        ticks: {
          color: CHART_COLORS.muted,
        },
      },
    },
  };

  return (
    <SectionFrame
      meta={
        isFetching
          ? "loading"
          : `${formatValue(points.length)} buckets / ${formatValue(actorAliveTimeline?.bucket_seconds ?? 10)}s`
      }
      title="Alive actors over time"
    >
      {points.length === 0 ? (
        <Box {...PANEL_BORDER} h="260px" p={3}>
          <Text color={RAY_COLORS.muted}>暂无匹配的 Alive actor timeline data。</Text>
        </Box>
      ) : (
        <Box {...PANEL_BORDER} h="320px" p="12px 14px 28px 54px" position="relative">
          <Text color={RAY_COLORS.muted} fontSize="12px" left="12px" position="absolute" top="12px">
            actors
          </Text>
          <Text bottom="6px" color={RAY_COLORS.muted} fontSize="12px" position="absolute" right="14px">
            time
          </Text>
          <Line data={data} options={options} />
        </Box>
      )}
    </SectionFrame>
  );
};

const ActorStateTimeline = ({
  dagId,
  enabled,
  mapIndex,
  refreshToken,
  runId,
  taskId,
  tryNumber,
}: {
  readonly dagId: string;
  readonly enabled: boolean;
  readonly mapIndex: number;
  readonly refreshToken: number;
  readonly runId: string;
  readonly taskId: string;
  readonly tryNumber: number;
}) => {
  const [selectedState, setSelectedState] = useState<(typeof ACTOR_STATE_OPTIONS)[number]>(
    ACTOR_STATE_OPTIONS[0],
  );
  const { data: actorMetricSamples, isFetching } = useQuery({
    enabled,
    queryFn: () =>
      axios
        .get<{ samples: Array<MetricSample>; total_entries: number }>(
          `${OpenAPI.BASE}/api/v2/dags/${encodeURIComponent(dagId)}/dagRuns/${encodeURIComponent(
            runId,
          )}/taskInstances/${encodeURIComponent(taskId)}/${mapIndex}/rayDashboard/metrics`,
          {
            params: {
              actor_name: ALGO_OPERATOR_ACTOR_NAME,
              limit: 5000,
              metric_name: RAY_ACTORS_METRIC_NAME,
              state: selectedState,
              try_number: tryNumber,
            },
          },
        )
        .then((response) => response.data),
    queryKey: [
      "ray-dashboard-actor-state-metrics",
      dagId,
      runId,
      taskId,
      mapIndex,
      tryNumber,
      selectedState,
      refreshToken,
    ],
    ...MANUAL_REFRESH_QUERY_OPTIONS,
  });
  const bucketedSamples = useMemo(
    () => getBucketedPodMetricSamples(actorMetricSamples?.samples ?? [], ACTOR_TIMELINE_BUCKET_SECONDS),
    [actorMetricSamples?.samples],
  );

  return (
    <SectionFrame
      meta={
        isFetching
          ? "loading"
          : `${formatValue(bucketedSamples.length)} buckets / ${formatValue(ACTOR_TIMELINE_BUCKET_SECONDS)}s`
      }
      title="Actors by state over time"
    >
      <SimpleGrid columns={{ base: 1, md: 3 }} gap={3} mb={3}>
        <OverviewSelect
          label="actor状态"
          onChange={(value) => setSelectedState(value as typeof selectedState)}
          value={selectedState}
        >
          {ACTOR_STATE_OPTIONS.map((state) => (
            <option key={state} value={state}>
              {state}
            </option>
          ))}
        </OverviewSelect>
      </SimpleGrid>
      {bucketedSamples.length === 0 ? (
        <Box {...PANEL_BORDER} h="260px" p={3}>
          <Text color={RAY_COLORS.muted}>暂无匹配的 Actor metric samples。</Text>
        </Box>
      ) : (
        <Box {...PANEL_BORDER} h="320px" p="12px 14px 28px 54px" position="relative">
          <Text color={RAY_COLORS.muted} fontSize="12px" left="12px" position="absolute" top="12px">
            value
          </Text>
          <Text bottom="6px" color={RAY_COLORS.muted} fontSize="12px" position="absolute" right="14px">
            time
          </Text>
          <MetricChart groupByPodIp maxSeries={50} samples={bucketedSamples} />
        </Box>
      )}
    </SectionFrame>
  );
};

const OverviewSectionTitle = ({ children }: { readonly children: ReactNode }) => (
  <Flex alignItems="center" color="#2f343b" fontSize="15px" fontWeight="700" gap={2.5} mb={2} ml={1.5}>
    <Box
      borderBottomColor="#2f343b"
      borderBottomStyle="solid"
      borderBottomWidth={2}
      borderRightColor="#2f343b"
      borderRightStyle="solid"
      borderRightWidth={2}
      h="7px"
      transform="rotate(45deg)"
      w="7px"
    />
    {children}
  </Flex>
);

const OverviewPodMetricTimeline = ({
  dagId,
  enabled,
  mapIndex,
  refreshToken,
  runId,
  taskId,
  tryNumber,
}: {
  readonly dagId: string;
  readonly enabled: boolean;
  readonly mapIndex: number;
  readonly refreshToken: number;
  readonly runId: string;
  readonly taskId: string;
  readonly tryNumber: number;
}) => {
  const [selectedNodeType, setSelectedNodeType] = useState(POD_TIMELINE_NODE_TYPES[0] ?? "");
  const [selectedMetric, setSelectedMetric] = useState("cpu");
  const [selectedPodIp, setSelectedPodIp] = useState("all");
  const selectedMetricName = getPodTimelineMetricName(selectedMetric);
  const { data: podMetricSamples } = useQuery({
    enabled,
    queryFn: () =>
      axios
        .get<{ samples: Array<MetricSample>; total_entries: number }>(
          `${OpenAPI.BASE}/api/v2/dags/${encodeURIComponent(dagId)}/dagRuns/${encodeURIComponent(
            runId,
          )}/taskInstances/${encodeURIComponent(taskId)}/${mapIndex}/rayDashboard/metrics`,
          {
            params: {
              limit: 5000,
              metric_name: selectedMetricName,
              node_type: selectedNodeType,
              try_number: tryNumber,
            },
          },
        )
        .then((response) => response.data),
    queryKey: [
      "ray-dashboard-overview-pod-metrics",
      dagId,
      runId,
      taskId,
      mapIndex,
      tryNumber,
      selectedNodeType,
      selectedMetricName,
      refreshToken,
    ],
    ...MANUAL_REFRESH_QUERY_OPTIONS,
  });
  const metricSamples = useMemo(
    () => getPodMetricSamples(podMetricSamples?.samples ?? [], selectedMetric),
    [podMetricSamples?.samples, selectedMetric],
  );
  const podIps = useMemo(
    () => [
      ...new Set(metricSamples.map(getMetricPodIp).filter((value): value is string => value !== undefined)),
    ],
    [metricSamples],
  );
  const effectivePodIp = selectedPodIp === "all" || podIps.includes(selectedPodIp) ? selectedPodIp : "all";
  const timelineSamples = useMemo(() => {
    if (effectivePodIp !== "all") {
      return metricSamples.filter((sample) => getMetricPodIp(sample) === effectivePodIp);
    }

    const topPodIps = new Set(getTopPodIpsByPeakValue(metricSamples, 50));

    return metricSamples.filter((sample) => {
      const podIp = getMetricPodIp(sample);

      return podIp !== undefined && topPodIps.has(podIp);
    });
  }, [effectivePodIp, metricSamples]);

  return (
    <Box aria-label="Pod metric timeline">
      <OverviewSectionTitle>Pod metric timeline</OverviewSectionTitle>
      <Box {...PANEL_BORDER} bg={RAY_COLORS.panel} p={3}>
        <SimpleGrid columns={{ base: 1, md: 3 }} gap={3} mb={3}>
          <OverviewSelect label="Node type" onChange={setSelectedNodeType} value={selectedNodeType}>
            {POD_TIMELINE_NODE_TYPES.map((nodeType) => (
              <option key={nodeType} value={nodeType}>
                {nodeType}
              </option>
            ))}
          </OverviewSelect>
          <OverviewSelect label="Metric" onChange={setSelectedMetric} value={selectedMetric}>
            {POD_TIMELINE_METRICS.map((metric) => (
              <option key={metric.value} value={metric.value}>
                {metric.label}
              </option>
            ))}
          </OverviewSelect>
          <OverviewSelect label="pod_ip" onChange={setSelectedPodIp} value={effectivePodIp}>
            <option value="all">all</option>
            {podIps.map((podIp) => (
              <option key={podIp} value={podIp}>
                {podIp}
              </option>
            ))}
          </OverviewSelect>
        </SimpleGrid>
        {timelineSamples.length === 0 ? (
          <Box {...PANEL_BORDER} h="260px" p={3}>
            <Text color={RAY_COLORS.muted}>暂无匹配的 Pod metric samples。</Text>
          </Box>
        ) : (
          <Box {...PANEL_BORDER} h="260px" p="12px 14px 28px 54px" position="relative">
            <Text color={RAY_COLORS.muted} fontSize="12px" left="12px" position="absolute" top="12px">
              {timelineSamples[0]?.metric_unit ?? ""}
            </Text>
            <Text bottom="6px" color={RAY_COLORS.muted} fontSize="12px" position="absolute" right="14px">
              time
            </Text>
            <MetricChart groupByPodIp maxSeries={50} samples={timelineSamples} />
          </Box>
        )}
      </Box>
    </Box>
  );
};

const OverviewCard = ({
  children,
  hasInfo = false,
  title,
}: {
  readonly children: ReactNode;
  readonly hasInfo?: boolean;
  readonly title: string;
}) => (
  <Box
    _after={
      hasInfo
        ? {
            color: "#7b8794",
            content: '"i"',
            fontSize: "12px",
            fontWeight: "700",
            left: "6px",
            lineHeight: "1",
            position: "absolute",
            top: "5px",
          }
        : undefined
    }
    _before={
      hasInfo
        ? {
            borderColor: "#dce5ee transparent transparent #dce5ee",
            borderStyle: "solid",
            borderWidth: "18px",
            content: '""',
            height: 0,
            left: 0,
            position: "absolute",
            top: 0,
            width: 0,
          }
        : undefined
    }
    bg="#ffffff"
    borderColor="#cfd8e3"
    borderRadius="6px"
    borderStyle="solid"
    borderWidth={1}
    color="#2f343b"
    minH="326px"
    p="16px 20px"
    position="relative"
  >
    <Text
      color="#2f343b"
      fontSize="15px"
      fontWeight="700"
      lineHeight="1.25"
      mb={4}
      textAlign={hasInfo ? "center" : "start"}
    >
      {title}
    </Text>
    {children}
  </Box>
);

const OverviewLink = ({
  children,
  onClick,
}: {
  readonly children: ReactNode;
  readonly onClick: () => void;
}) => (
  <Button
    bottom="16px"
    color="#1a73e8"
    fontSize="16px"
    fontWeight="500"
    gap={2}
    h="auto"
    left="20px"
    minW={0}
    onClick={onClick}
    p={0}
    position="absolute"
    variant="plain"
  >
    {children}
    <FiArrowRight size={22} />
  </Button>
);

const OverviewLegend = ({
  rows,
}: {
  readonly rows: Array<{ color: string; label: string; value: string }>;
}) => (
  <Flex direction="column" gap="7px" mt="22px">
    {rows.map((row) => (
      <Box
        alignItems="center"
        color="#374151"
        display="grid"
        fontSize="12px"
        gridTemplateColumns="1fr auto"
        key={row.label}
      >
        <Flex alignItems="center" gap={2} minW={0}>
          <Box bg={row.color} flexShrink={0} h="3px" w="14px" />
          <Text lineClamp={1}>{row.label}</Text>
        </Flex>
        <Text>{row.value}</Text>
      </Box>
    ))}
  </Flex>
);

const NodeCountOverviewChart = ({
  activeSamples,
  pendingSamples,
}: {
  readonly activeSamples: Array<MetricSample>;
  readonly pendingSamples: Array<MetricSample>;
}) => {
  const labels = [
    ...new Set([...activeSamples, ...pendingSamples].map((sample) => sample.sampled_at)),
  ].sort();
  const maxNodeCount = Math.max(
    0,
    ...activeSamples.map((sample) => sample.value),
    ...pendingSamples.map((sample) => sample.value),
  );
  const tickStepSize = Math.max(1, Math.ceil(maxNodeCount / 4));
  const yMax = Math.max(1, Math.ceil(maxNodeCount / tickStepSize) * tickStepSize);
  const data: ChartData<"line"> = {
    datasets: [
      {
        backgroundColor: "#4b8fe233",
        borderColor: "#4b8fe2",
        data: labels.map(
          (label) => activeSamples.find((sample) => sample.sampled_at === label)?.value ?? Number.NaN,
        ),
        fill: true,
        label: "active-worker",
        pointRadius: 2,
        tension: 0.25,
      },
      {
        backgroundColor: "#e87d3233",
        borderColor: "#e87d32",
        data: labels.map(
          (label) => pendingSamples.find((sample) => sample.sampled_at === label)?.value ?? Number.NaN,
        ),
        fill: false,
        label: "pending-worker",
        pointRadius: 2,
        tension: 0.25,
      },
    ],
    labels,
  };
  const options: ChartOptions<"line"> = {
    maintainAspectRatio: false,
    plugins: {
      legend: {
        display: false,
      },
      tooltip: {
        callbacks: {
          label: (item) => `${item.dataset.label ?? ""}: ${formatValue(item.parsed.y)} nodes`,
          title: (items) => formatUtcPlus8(String(labels[items[0]?.dataIndex ?? 0] ?? "")),
        },
        intersect: false,
        mode: "index",
      },
    },
    responsive: true,
    scales: {
      x: {
        grid: {
          color: CHART_COLORS.border,
        },
        ticks: {
          callback: (value) => formatUtcPlus8Time(String(labels[Number(value)] ?? value)),
          color: CHART_COLORS.muted,
          maxRotation: 0,
        },
      },
      y: {
        beginAtZero: true,
        grid: {
          color: CHART_COLORS.border,
        },
        max: yMax,
        ticks: {
          callback: (value) => `${formatValue(value)} nodes`,
          color: CHART_COLORS.muted,
          stepSize: tickStepSize,
        },
      },
    },
  };

  return (
    <Box h="186px" mt={1}>
      {labels.length === 0 ? (
        <Flex alignItems="center" color={RAY_COLORS.muted} fontSize="13px" h="100%" justifyContent="center">
          No node metrics yet.
        </Flex>
      ) : (
        <Line data={data} options={options} />
      )}
    </Box>
  );
};

const OverviewStatusText = ({ rows }: { readonly rows: Array<[string, ReactNode]> }) => (
  <Text color="#20252c" fontSize="14px" lineHeight="1.35" mt={1}>
    {rows.map(([label, value]) => (
      <Box as="span" display="block" key={label} mb={2}>
        <Box as="strong" display="block" fontWeight="800">
          {label}:
        </Box>
        {value}
      </Box>
    ))}
  </Text>
);

export const RayDashboard = () => {
  const { dagId = "", mapIndex = "-1", runId = "", taskId = "" } = useParams();
  const [searchParams] = useSearchParams();
  const [selectedSection, setSelectedSection] = useState<RaySection>("overview");
  const [podTimelineRefreshToken, setPodTimelineRefreshToken] = useState(0);
  const parsedMapIndex = parseInt(mapIndex, 10);
  const tryNumberParam = searchParams.get(SearchParamsKeys.TRY_NUMBER);

  const { data: taskInstance } = useTaskInstanceServiceGetMappedTaskInstance(
    {
      dagId,
      dagRunId: runId,
      mapIndex: parsedMapIndex,
      taskId,
    },
    undefined,
    {
      enabled: !isNaN(parsedMapIndex),
    },
  );
  const tryNumber = tryNumberParam === null ? taskInstance?.try_number : parseInt(tryNumberParam, 10);

  const {
    data: availability,
    isFetching: isFetchingAvailability,
    isLoading: isLoadingAvailability,
    refetch: refetchAvailability,
  } = useQuery({
    enabled: tryNumber !== undefined,
    queryFn: () =>
      getRayDashboardAvailability({
        dagId,
        mapIndex: parsedMapIndex,
        runId,
        taskId,
        tryNumber: tryNumber ?? 1,
      }).catch((error: unknown) => {
        if (axios.isAxiosError(error) && error.response?.status === 404) {
          return undefined;
        }

        return Promise.reject(error);
      }),
    queryKey: rayDashboardAvailabilityQueryKey({
      dagId,
      mapIndex: parsedMapIndex,
      runId,
      taskId,
      tryNumber,
    }),
    ...MANUAL_REFRESH_QUERY_OPTIONS,
  });

  const {
    data: snapshots,
    isFetching: isFetchingSnapshots,
    refetch: refetchSnapshots,
  } = useQuery({
    enabled: availability !== undefined && tryNumber !== undefined,
    queryFn: async () => {
      const rows: Array<Snapshot> = [];
      const payloadSections =
        selectedSection === "overview"
          ? ["cluster", "tasks", "jobs", "progress"]
          : [...new Set([selectedSection, "cluster", "tasks"])];

      // Keep the original 100-row history window for peak calculations across byte-limited pages.
      while (rows.length < 100) {
        // The next offset depends on how many rows fit the byte budget.
        // eslint-disable-next-line no-await-in-loop
        const { data } = await axios.get<{ snapshots: Array<Snapshot>; total_entries: number }>(
          `${OpenAPI.BASE}/api/v2/dags/${encodeURIComponent(dagId)}/dagRuns/${encodeURIComponent(
            runId,
          )}/taskInstances/${encodeURIComponent(taskId)}/${parsedMapIndex}/rayDashboard/snapshots`,
          {
            params: {
              limit: 100 - rows.length,
              offset: rows.length,
              payload_sections: payloadSections,
              try_number: tryNumber,
            },
            paramsSerializer: { indexes: null },
          },
        );

        rows.push(...data.snapshots);
        if (!data.snapshots.length || rows.length >= data.total_entries) {
          break;
        }
      }

      return { snapshots: rows };
    },
    queryKey: ["ray-dashboard-snapshots", dagId, runId, taskId, parsedMapIndex, tryNumber, selectedSection],
    ...MANUAL_REFRESH_QUERY_OPTIONS,
  });

  const {
    data: metricSamples,
    isFetching: isFetchingMetricSamples,
    refetch: refetchMetricSamples,
  } = useQuery({
    enabled: availability !== undefined && tryNumber !== undefined,
    queryFn: () =>
      axios
        .get<{ samples: Array<MetricSample>; total_entries: number }>(
          `${OpenAPI.BASE}/api/v2/dags/${encodeURIComponent(dagId)}/dagRuns/${encodeURIComponent(
            runId,
          )}/taskInstances/${encodeURIComponent(taskId)}/${parsedMapIndex}/rayDashboard/metrics`,
          {
            params: { limit: 5000, try_number: tryNumber },
          },
        )
        .then((response) => response.data),
    queryKey: ["ray-dashboard-metrics", dagId, runId, taskId, parsedMapIndex, tryNumber],
    ...MANUAL_REFRESH_QUERY_OPTIONS,
  });

  const {
    data: actorAliveTimeline,
    isFetching: isFetchingActorAliveTimeline,
    refetch: refetchActorAliveTimeline,
  } = useQuery({
    enabled: availability !== undefined && tryNumber !== undefined,
    queryFn: () =>
      axios
        .get<ActorAliveTimeline>(
          `${OpenAPI.BASE}/api/v2/dags/${encodeURIComponent(dagId)}/dagRuns/${encodeURIComponent(
            runId,
          )}/taskInstances/${encodeURIComponent(taskId)}/${parsedMapIndex}/rayDashboard/actorAliveTimeline`,
          {
            params: {
              bucket_seconds: 10,
              try_number: tryNumber,
            },
          },
        )
        .then((response) => response.data),
    queryKey: ["ray-dashboard-actor-alive-timeline", dagId, runId, taskId, parsedMapIndex, tryNumber],
    ...MANUAL_REFRESH_QUERY_OPTIONS,
  });

  const latestSnapshots = useMemo(
    () =>
      SECTION_ORDER.map((section) =>
        (snapshots?.snapshots ?? [])
          .filter((snapshot) => snapshot.section === section)
          .sort((left, right) => right.collected_at.localeCompare(left.collected_at))
          .at(0),
      ).filter((snapshot): snapshot is Snapshot => snapshot !== undefined),
    [snapshots?.snapshots],
  );
  const snapshotBySection = useMemo(
    () =>
      Object.fromEntries(latestSnapshots.map((snapshot) => [snapshot.section, snapshot])) as Partial<
        Record<RaySection, Snapshot>
      >,
    [latestSnapshots],
  );

  if (isLoadingAvailability || tryNumber === undefined || (isFetchingSnapshots && snapshots === undefined)) {
    return (
      <Flex alignItems="center" gap={2} p={2}>
        <Spinner size="sm" />
        <Text>正在加载 Ray Dashboard 数据</Text>
      </Flex>
    );
  }

  if (availability?.dashboard === undefined) {
    return (
      <Box p={2}>
        <Heading size="md">暂无 Ray Dashboard 数据</Heading>
        <Text>当前 Task attempt 还没有发布 Ray Dashboard 数据。</Text>
      </Box>
    );
  }

  const { dashboard, sections } = availability;
  const availableSections = SECTION_ORDER.filter((section) => sections.includes(section));
  const activeSection = selectedSection;
  const showSectionSummary = activeSection !== "overview" && activeSection !== "actors";
  const activeSnapshot = snapshotBySection[activeSection];
  const activeRows = getRowsFromPayload(activeSnapshot?.payload);
  const activeStates = countStates(activeRows);
  const clusterRows = getRowsFromPayload(snapshotBySection.cluster?.payload);
  const clusterResourceTotals = getClusterResourceTotals(clusterRows);
  const clusterAvailableResources = getClusterAvailableResources(clusterRows);
  const clusterResourceRows = getClusterResourceRows(clusterRows);
  const clusterNodeRows = getClusterNodeRows(clusterRows);
  const usedCpu = getResourceUsed(clusterResourceTotals.cpu, clusterAvailableResources.cpu);
  const usedMemory = getResourceUsed(clusterResourceTotals.memory, clusterAvailableResources.memory);
  const usedObjectStoreMemory = getResourceUsed(
    clusterResourceTotals.objectStoreMemory,
    clusterAvailableResources.objectStoreMemory,
  );
  const samples = metricSamples?.samples ?? [];
  const metricNames = [...new Set(samples.map((sample) => sample.metric_name))];
  const allSnapshots = snapshots?.snapshots ?? [];
  const taskRows = getRowsFromPayload(snapshotBySection.tasks?.payload);
  const peakTaskRows = getPeakRowsFromSnapshots(allSnapshots, "tasks");
  const jobRows = getJobRows(dashboard, snapshotBySection.jobs?.payload);
  const progressPayload = getProgressPayload(snapshotBySection.progress?.payload);
  const stageSummaries = getStageSummaries(progressPayload).map((stage) =>
    progressPayload.total_known === false && stage.phase !== "completed"
      ? { ...stage, total_known: false }
      : stage,
  );
  const singleStage = stageSummaries.length === 1 ? stageSummaries[0] : undefined;
  const hasMultipleStages = stageSummaries.length > 1;
  const progressActors = Array.isArray(progressPayload.actor_summaries)
    ? progressPayload.actor_summaries.filter(isRecord)
    : [];
  const terminalFailure = isFailedStatus(dashboard.status) || progressPayload.phase === "failed";
  const progressState = terminalFailure
    ? { color: "red.600", label: "Ray 任务已失败；进度已停止在最后一次上报值" }
    : getProgressState(progressPayload);
  const overviewTaskRows = peakTaskRows.length > 0 ? peakTaskRows : taskRows;
  const finishedTasks = countRowsByState(overviewTaskRows, TASK_STATE_KEYS, [/finish/u, /success/u, /done/u]);
  const runningTasks = countRowsByState(overviewTaskRows, TASK_STATE_KEYS, [/run/u]);
  const pendingTasks = countRowsByState(taskRows, TASK_STATE_KEYS, [/pending/u, /waiting/u, /sched/u]);
  const failedTasks = countRowsByState(taskRows, TASK_STATE_KEYS, [/fail/u, /error/u]);
  const peakAliveActors = getPeakActorAliveCount(actorAliveTimeline);
  const latestAliveActors = getLatestActorAliveCount(actorAliveTimeline);
  const cpuSample = getPeakMetricSample(samples, CPU_METRIC_PATTERN);
  const memorySample = getPeakMetricSample(
    samples.filter((sample) => !OBJECT_STORE_METRIC_PATTERN.test(sample.metric_name.toLowerCase())),
    MEMORY_METRIC_PATTERN,
  );
  const objectStoreSample = getLatestMetricSample(samples, OBJECT_STORE_METRIC_PATTERN);
  const taskMetricSample = getLatestMetricSample(samples, TASK_METRIC_PATTERN);
  const throughputSample = getLatestMetricSample(samples, THROUGHPUT_METRIC_PATTERN);
  const activeWorkerNodeSample = getLatestNodeCountSample(
    samples,
    RAY_CLUSTER_ACTIVE_NODES_METRIC_NAME,
    "worker",
  );
  const pendingWorkerNodeSample = getLatestNodeCountSample(
    samples,
    RAY_CLUSTER_PENDING_NODES_METRIC_NAME,
    "worker",
  );
  const activeWorkerNodeCount = activeWorkerNodeSample?.value;
  const pendingWorkerNodeCount = pendingWorkerNodeSample?.value;
  const activeWorkerNodeSamples = getNodeCountSamples(
    samples,
    RAY_CLUSTER_ACTIVE_NODES_METRIC_NAME,
    "worker",
  );
  const pendingWorkerNodeSamples = getNodeCountSamples(
    samples,
    RAY_CLUSTER_PENDING_NODES_METRIC_NAME,
    "worker",
  );
  const activeNodeCount = (activeWorkerNodeCount ?? 0) + (pendingWorkerNodeCount ?? 0);
  const navSections = [
    ...PRIMARY_NAV_SECTIONS,
    ...SECTION_ORDER.filter((section) => !PRIMARY_NAV_SECTIONS.includes(section)),
  ];
  const statusColor = getStatusColor(dashboard.status);
  const collectorStatusColor = getStatusColor(dashboard.collector_status);
  const isRefreshing =
    isFetchingAvailability || isFetchingSnapshots || isFetchingMetricSamples || isFetchingActorAliveTimeline;
  const hasDedicatedSection = [
    "actors",
    "cluster",
    "jobs",
    "metrics",
    "overview",
    "progress",
    "tasks",
  ].includes(activeSection);
  const refreshDashboard = async () => {
    await refetchAvailability();
    setPodTimelineRefreshToken((token) => token + 1);
    await Promise.all([refetchSnapshots(), refetchMetricSamples(), refetchActorAliveTimeline()]);
  };

  return (
    <Box
      {...PANEL_BORDER}
      bg={RAY_COLORS.bg}
      color={RAY_COLORS.text}
      display="grid"
      gridTemplateColumns={{ base: "1fr", lg: "44px minmax(0, 1fr)" }}
      minH="720px"
    >
      <Flex
        alignItems="center"
        bg={RAY_COLORS.shell}
        borderBottomColor={RAY_COLORS.border}
        borderBottomStyle="solid"
        borderBottomWidth={{ base: 1, lg: 0 }}
        borderRightColor={RAY_COLORS.border}
        borderRightStyle="solid"
        borderRightWidth={{ base: 0, lg: 1 }}
        direction={{ base: "row", lg: "column" }}
        gap={4}
        px={{ base: 3, lg: 0 }}
        py={3}
      >
        <RayLogo />
        <Box bg={RAY_COLORS.blue} h={{ base: "2px", lg: "28px" }} w={{ base: "28px", lg: "2px" }} />
        <Box
          borderColor={RAY_COLORS.border}
          borderRadius="50%"
          borderStyle="solid"
          borderWidth={1}
          h="18px"
          w="18px"
        />
      </Flex>

      <Box minW={0}>
        <Flex
          alignItems={{ base: "flex-start", lg: "center" }}
          bg={RAY_COLORS.shell}
          borderBottomColor={RAY_COLORS.border}
          borderBottomStyle="solid"
          borderBottomWidth={1}
          direction={{ base: "column", lg: "row" }}
          gap={2}
          justifyContent="space-between"
          px={4}
          py={2.5}
        >
          <Flex alignItems="baseline" gap={2.5} minW={0}>
            <Text color={RAY_COLORS.text} fontSize="17px" fontWeight="750" whiteSpace="nowrap">
              Ray Dashboard
            </Text>
            <Text color={RAY_COLORS.muted} fontSize="12px" lineClamp={1} minW={0}>
              {formatValue(dashboard.ray_cluster_name ?? dashboard.ray_cluster_id)} /{" "}
              {formatValue(dashboard.ray_namespace)}
            </Text>
          </Flex>
          <Flex alignItems="center" gap={1.5} wrap="wrap">
            <Button
              aria-label="Refresh Ray Dashboard"
              colorPalette="brand"
              h="28px"
              loading={isRefreshing}
              onClick={() => void refreshDashboard()}
              size="xs"
              variant="outline"
            >
              <FiRefreshCw />
              Refresh
            </Button>
            <RayBadge kind={statusColor === "green" ? "green" : "muted"}>
              {normalizeStatus(dashboard.status)}
            </RayBadge>
            <RayBadge kind={collectorStatusColor === "green" ? "blue" : "muted"}>
              COLLECTOR {normalizeStatus(dashboard.collector_status)}
            </RayBadge>
            <RayBadge>TRY {dashboard.try_number}</RayBadge>
            {dashboard.dashboard_url === undefined || dashboard.dashboard_url === null ? undefined : (
              <Button asChild colorPalette="brand" h="28px" size="xs" variant="outline">
                <Link href={dashboard.dashboard_url} rel="noreferrer" target="_blank">
                  <FiExternalLink />
                  Open
                </Link>
              </Button>
            )}
          </Flex>
        </Flex>

        <Flex
          bg={RAY_COLORS.shell}
          borderBottomColor={RAY_COLORS.border}
          borderBottomStyle="solid"
          borderBottomWidth={1}
          gap={0}
          overflowX="auto"
          px={4}
        >
          {navSections.map((section) => {
            const isActive = activeSection === section;
            const sourceStatus = snapshotBySection[section]?.source_status;
            const sectionStatusColor = getStatusColor(sourceStatus);

            return (
              <Button
                bg="transparent"
                borderBottomColor={isActive ? RAY_COLORS.blue : "transparent"}
                borderBottomStyle="solid"
                borderBottomWidth={2}
                borderRadius={0}
                color={isActive ? RAY_COLORS.blue : RAY_COLORS.text}
                flexShrink={0}
                fontSize="13px"
                fontWeight={isActive ? "700" : "600"}
                h="38px"
                key={section}
                onClick={() => setSelectedSection(section)}
                px={3.5}
                variant="ghost"
              >
                {getSectionLabel(section)}
                <Box
                  bg={
                    sourceStatus === undefined
                      ? RAY_COLORS.border
                      : sectionStatusColor === "amber"
                        ? RAY_COLORS.amber
                        : sectionStatusColor === "red"
                          ? RAY_COLORS.red
                          : RAY_COLORS.green
                  }
                  borderRadius="50%"
                  h="6px"
                  w="6px"
                />
              </Button>
            );
          })}
        </Flex>

        <Box as="main" bg={activeSection === "overview" ? "#ffffff" : undefined} p={3}>
          {showSectionSummary ? (
            <>
              <Flex alignItems="center" justifyContent="space-between" mb={3} wrap="wrap">
                <Text color={RAY_COLORS.muted} fontSize="12px">
                  Job {formatValue(dashboard.ray_job_id)} / Task {taskId} / updated{" "}
                  {formatUtcPlus8(dashboard.updated_at)}
                </Text>
              </Flex>

              <SimpleGrid columns={{ base: 1, md: 2, xl: 5 }} gap={2.5} mb={3}>
                <SummaryCard
                  label="Ray job"
                  meta={formatValue(dashboard.ray_namespace)}
                  value={formatValue(dashboard.ray_submission_id ?? dashboard.ray_job_id)}
                />
                <SummaryCard
                  label="CPU TOTAL"
                  meta="cluster resources"
                  value={formatValue(clusterResourceTotals.cpu)}
                />
                <SummaryCard
                  label="MEMORY TOTAL"
                  meta="cluster resources"
                  value={
                    clusterResourceTotals.memory === undefined
                      ? "-"
                      : formatMemoryValue(clusterResourceTotals.memory)
                  }
                />
                <SummaryCard
                  label="Tasks"
                  meta={`${finishedTasks} finished / ${runningTasks} running`}
                  value={formatValue(overviewTaskRows.length)}
                />
                <SummaryCard
                  label="Actors"
                  meta={`${formatValue(latestAliveActors)} alive`}
                  value={formatValue(peakAliveActors)}
                />
              </SimpleGrid>
            </>
          ) : undefined}

          {activeSection === "overview" ? (
            <Flex color="#2f343b" direction="column" gap={6}>
              <OverviewPodMetricTimeline
                dagId={dagId}
                enabled
                mapIndex={parsedMapIndex}
                refreshToken={podTimelineRefreshToken}
                runId={runId}
                taskId={taskId}
                tryNumber={tryNumber}
              />

              <SimpleGrid columns={{ base: 1, xl: 3 }} gap={5}>
                <OverviewCard hasInfo title="Node Count">
                  <Box minH="232px">
                    <NodeCountOverviewChart
                      activeSamples={activeWorkerNodeSamples}
                      pendingSamples={pendingWorkerNodeSamples}
                    />
                    <OverviewLegend
                      rows={[
                        {
                          color: "#4b8fe2",
                          label: "active-worker",
                          value: `${formatValue(activeWorkerNodeCount ?? 0)} nodes`,
                        },
                        {
                          color: "#e87d32",
                          label: "pending-worker",
                          value: `${formatValue(pendingWorkerNodeCount ?? 0)} nodes`,
                        },
                      ]}
                    />
                  </Box>
                </OverviewCard>

                <OverviewCard title="Recent jobs">
                  {jobRows.length === 0 ? (
                    <Text color="#20252c" fontSize="14px" lineHeight="1.35">
                      No jobs yet...
                    </Text>
                  ) : (
                    <Flex direction="column" gap={3}>
                      {jobRows.slice(0, 4).map((row, index) => (
                        <Box
                          borderBottomColor="#dce5ee"
                          borderBottomStyle="solid"
                          borderBottomWidth={index === Math.min(jobRows.length, 4) - 1 ? 0 : 1}
                          key={`${formatValue(row.submission_id ?? row.job_id)}-${formatValue(
                            row.updated_at ?? row.entrypoint ?? row.status,
                          )}`}
                          pb={2}
                        >
                          <Text color="#1a73e8" fontSize="14px" fontWeight="700" lineClamp={1}>
                            {formatValue(row.submission_id ?? row.job_id)}
                          </Text>
                          <Text color="#5f6b78" fontSize="12px" lineClamp={1}>
                            {formatValue(row.entrypoint ?? row.namespace)}
                          </Text>
                          <Text color="#20252c" fontSize="12px" fontWeight="700" mt={1}>
                            {normalizeStatus(formatValue(row.status))}
                          </Text>
                        </Box>
                      ))}
                    </Flex>
                  )}
                  <OverviewLink onClick={() => setSelectedSection("jobs")}>View all jobs</OverviewLink>
                </OverviewCard>

                <OverviewCard title="Task progress">
                  <Text color="#20252c" fontSize="28px" fontWeight="750" lineHeight="1.2">
                    {terminalFailure
                      ? "Failed"
                      : singleStage === undefined
                        ? hasMultipleStages
                          ? "Multiple stages"
                          : "Preparing"
                        : formatStageProgressPercent(singleStage)}
                  </Text>
                  <Text color="#5f6b78" fontSize="12px" mt={2}>
                    {singleStage === undefined
                      ? hasMultipleStages
                        ? `${stageSummaries.length} stages`
                        : "No stage progress reported"
                      : `${formatStageLabel(singleStage)} · ${formatProgressCounts(singleStage)}`}
                  </Text>
                  <OverviewLink onClick={() => setSelectedSection("progress")}>
                    View execution progress
                  </OverviewLink>
                </OverviewCard>
              </SimpleGrid>

              <Box>
                <OverviewSectionTitle>Cluster status and autoscaler</OverviewSectionTitle>
                <SimpleGrid columns={{ base: 1, xl: 2 }} gap={5}>
                  <OverviewCard title="Node Status">
                    <OverviewStatusText
                      rows={[
                        [
                          "Healthy",
                          activeNodeCount === 0 ? "(no healthy nodes)" : `${activeNodeCount} nodes`,
                        ],
                        ["Pending", "(no pending nodes)"],
                        ["Recent failures", "(no failures)"],
                      ]}
                    />
                  </OverviewCard>

                  <OverviewCard title="Resource Status">
                    <OverviewStatusText
                      rows={[
                        [
                          "Usage",
                          <>
                            {formatResourceUsage(usedCpu, clusterResourceTotals.cpu)} CPU
                            <br />
                            {formatResourceUsage(usedMemory, clusterResourceTotals.memory, "memory")} memory
                            <br />
                            {formatResourceUsage(
                              usedObjectStoreMemory,
                              clusterResourceTotals.objectStoreMemory,
                              "memory",
                            )}{" "}
                            object_store_memory
                          </>,
                        ],
                        [
                          "Demands",
                          pendingTasks === 0 ? "(no resource demands)" : `${pendingTasks} pending tasks`,
                        ],
                      ]}
                    />
                  </OverviewCard>
                </SimpleGrid>
              </Box>
            </Flex>
          ) : undefined}

          {activeSection === "jobs" ? (
            <Box
              display="grid"
              gap={3}
              gridTemplateColumns={{ base: "1fr", xl: "minmax(0, 1.38fr) minmax(300px, 0.82fr)" }}
            >
              <SectionFrame meta="Ray Jobs API snapshot" title="Jobs">
                <SimpleGrid columns={{ base: 1, md: 3 }} gap={2.5} mb={4}>
                  <SummaryCard
                    label="Submission ID"
                    meta="Ray Jobs API"
                    value={formatValue(dashboard.ray_submission_id)}
                  />
                  <SummaryCard
                    label="Status"
                    meta="entrypoint state"
                    value={<StatusText value={dashboard.status} />}
                  />
                  <SummaryCard
                    label="Runtime env"
                    meta="collector metadata"
                    value={formatValue(dashboard.collector_metadata?.runtime_env ?? "-")}
                  />
                </SimpleGrid>
                <GenericSectionTable emptyText="暂无 Job records。" rows={jobRows} />
              </SectionFrame>

              <Flex direction="column" gap={3}>
                <SectionFrame meta="from ray status" title="Ray Status">
                  <KeyValueList
                    rows={[
                      ["Cluster", formatValue(dashboard.ray_cluster_name ?? dashboard.ray_cluster_id)],
                      ["Namespace", formatValue(dashboard.ray_namespace)],
                      ["Job ID", formatValue(dashboard.ray_job_id)],
                      ["Updated", formatUtcPlus8(dashboard.updated_at)],
                    ]}
                  />
                </SectionFrame>
                <SectionFrame meta="published snapshots" title="Availability">
                  <StateBreakdown
                    states={{
                      metrics: samples.length,
                      sections: availableSections.length,
                      snapshots: latestSnapshots.length,
                    }}
                  />
                </SectionFrame>
              </Flex>
            </Box>
          ) : undefined}

          {activeSection === "cluster" ? (
            <SectionFrame meta="Latest published snapshot" title="Cluster">
              <SimpleGrid columns={{ base: 1, md: 3 }} gap={2.5} mb={4}>
                <SummaryCard label="Records" value={formatValue(clusterRows.length)} />
                <SummaryCard
                  label="Source Status"
                  value={<StatusText value={snapshotBySection.cluster?.source_status} />}
                />
                <SummaryCard
                  label="Collected At"
                  value={
                    snapshotBySection.cluster?.collected_at === undefined
                      ? "-"
                      : formatUtcPlus8(snapshotBySection.cluster.collected_at)
                  }
                />
              </SimpleGrid>
              {Object.keys(countStates(clusterRows)).length === 0 ? undefined : (
                <Box mb={4}>
                  <Text color={RAY_COLORS.text} fontSize="15px" fontWeight="750" mb={2.5}>
                    State breakdown
                  </Text>
                  <StateBreakdown states={countStates(clusterRows)} />
                </Box>
              )}
              <Flex direction="column" gap={4}>
                <Box>
                  <Text color={RAY_COLORS.text} fontSize="13px" fontWeight="750" mb={2}>
                    Resources
                  </Text>
                  <GenericSectionTable emptyText="暂无 Cluster records。" rows={clusterResourceRows} />
                </Box>
                <Box>
                  <Text color={RAY_COLORS.text} fontSize="13px" fontWeight="750" mb={2}>
                    Nodes
                  </Text>
                  <GenericSectionTable emptyText="暂无 Cluster node records。" rows={clusterNodeRows} />
                </Box>
              </Flex>
              {clusterRows.length === 0 && snapshotBySection.cluster?.payload !== undefined ? (
                <Code display="block" maxH="280px" mt={4} overflow="auto" p={3} whiteSpace="pre-wrap">
                  {renderJson(formatJsonValueForDisplay(snapshotBySection.cluster.payload))}
                </Code>
              ) : undefined}
            </SectionFrame>
          ) : undefined}

          {activeSection === "actors" ? (
            <Flex direction="column" gap={3}>
              <ActorAliveTimeline
                actorAliveTimeline={actorAliveTimeline}
                isFetching={isFetchingActorAliveTimeline}
              />
              <ActorStateTimeline
                dagId={dagId}
                enabled
                mapIndex={parsedMapIndex}
                refreshToken={podTimelineRefreshToken}
                runId={runId}
                taskId={taskId}
                tryNumber={tryNumber}
              />
            </Flex>
          ) : undefined}

          {activeSection === "tasks" ? (
            <Box
              display="grid"
              gap={3}
              gridTemplateColumns={{ base: "1fr", xl: "minmax(0, 1.38fr) minmax(300px, 0.82fr)" }}
            >
              <SectionFrame meta="Latest task and actor-method calls" title="Tasks">
                <SimpleGrid columns={{ base: 1, md: 4 }} gap={2.5} mb={4}>
                  <SummaryCard
                    label="Total tasks"
                    meta="State API snapshot"
                    value={formatValue(taskRows.length)}
                  />
                  <SummaryCard
                    label="Finished"
                    meta="completed task rows"
                    value={formatValue(finishedTasks)}
                  />
                  <SummaryCard label="Running" meta="active task rows" value={formatValue(runningTasks)} />
                  <SummaryCard label="Pending" meta="scheduler wait rows" value={formatValue(pendingTasks)} />
                </SimpleGrid>
                <GenericSectionTable emptyText="暂无 Task records。" rows={taskRows} />
              </SectionFrame>

              <Flex direction="column" gap={3}>
                <SectionFrame meta="task-only" title="Task state breakdown">
                  {Object.keys(countStates(taskRows)).length === 0 ? (
                    <Text color={RAY_COLORS.muted}>暂无 Task 状态分布。</Text>
                  ) : (
                    <StateBreakdown states={countStates(taskRows)} />
                  )}
                </SectionFrame>
                <SectionFrame meta="selected failure context" title="Debug context">
                  <KeyValueList
                    rows={[
                      ["Failed", formatValue(failedTasks)],
                      ["Pending", formatValue(pendingTasks)],
                      ["Object store", formatMetricSample(objectStoreSample)],
                      ["Throughput", formatMetricSample(throughputSample ?? taskMetricSample)],
                    ]}
                  />
                </SectionFrame>
              </Flex>
            </Box>
          ) : undefined}

          {activeSection === "progress" ? (
            <Box
              display="grid"
              gap={3}
              gridTemplateColumns={{ base: "1fr", xl: "minmax(0, 1.3fr) minmax(280px, 0.7fr)" }}
            >
              <SectionFrame meta="Ray driver business progress" title="Execution progress">
                <Text color={progressState.color} fontSize="14px" fontWeight="650">
                  {progressState.label}
                </Text>
                {terminalFailure ? (
                  <Text color={RAY_COLORS.text} fontSize="36px" fontWeight="750">
                    Failed
                  </Text>
                ) : singleStage === undefined ? (
                  <Text color={RAY_COLORS.text} fontSize="24px" fontWeight="750" mt={2}>
                    {hasMultipleStages ? "Stage progress" : "—"}
                  </Text>
                ) : (
                  <>
                    <Text color={RAY_COLORS.muted} fontSize="14px" fontWeight="650" mt={2}>
                      {formatStageLabel(singleStage)}
                    </Text>
                    <Text color={RAY_COLORS.text} fontSize="36px" fontWeight="750">
                      {formatStageProgressPercent(singleStage)}
                    </Text>
                  </>
                )}
                {terminalFailure || singleStage === undefined ? undefined : (
                  <Box bg="gray.200" borderRadius="full" h="10px" mt={3} overflow="hidden">
                    <Box bg={RAY_COLORS.blue} h="100%" w={`${getStageProgressPercent(singleStage) ?? 0}%`} />
                  </Box>
                )}
                {hasMultipleStages ? (
                  <Flex direction="column" gap={3} mt={5}>
                    {stageSummaries.map((stage) => {
                      const stagePercent = getStageProgressPercent(stage);

                      return (
                        <Box
                          borderColor="gray.200"
                          borderRadius="md"
                          borderWidth="1px"
                          key={String(stage.stage_position)}
                          p={3}
                        >
                          <Flex align="center" gap={3} justify="space-between">
                            <Text color={RAY_COLORS.text} fontWeight="700">
                              {formatStageLabel(stage)}
                            </Text>
                            <Text color={RAY_COLORS.text} fontWeight="700">
                              {formatStageProgressPercent(stage)}
                            </Text>
                          </Flex>
                          <Box bg="gray.200" borderRadius="full" h="8px" mt={2} overflow="hidden">
                            <Box bg={RAY_COLORS.blue} h="100%" w={`${stagePercent ?? 0}%`} />
                          </Box>
                          <Text color={RAY_COLORS.muted} fontSize="13px" mt={2}>
                            {formatProgressCounts(stage)} · {formatValue(stage.phase)}
                          </Text>
                        </Box>
                      );
                    })}
                  </Flex>
                ) : undefined}
                <SimpleGrid columns={{ base: 1, md: 3 }} gap={2.5} mt={5}>
                  {terminalFailure ? (
                    <SummaryCard
                      label="Last reported progress"
                      value={singleStage === undefined ? "—" : formatStageProgressPercent(singleStage)}
                    />
                  ) : undefined}
                  <SummaryCard label="Completed" value={formatProgressCounts(progressPayload)} />
                  <SummaryCard label="Failed units" value={formatValue(progressPayload.failed_units)} />
                  <SummaryCard
                    label="Throughput"
                    value={`${formatValue(progressPayload.throughput_per_minute)} / min`}
                  />
                  <SummaryCard
                    label="Estimated remaining"
                    value={
                      terminalFailure || progressPayload.total_known === false
                        ? "—"
                        : formatProgressEta(progressPayload.eta_seconds)
                    }
                  />
                  <SummaryCard
                    label="Estimated completion"
                    value={
                      terminalFailure || progressPayload.total_known === false
                        ? "—"
                        : formatEstimatedCompletion(progressPayload.estimated_completion_at)
                    }
                  />
                </SimpleGrid>
                <Text color={RAY_COLORS.muted} fontSize="13px" mt={4}>
                  Phase: {formatValue(progressPayload.phase)} · Stage:{" "}
                  {formatValue(progressPayload.stage_position)} {formatValue(progressPayload.stage_name)} ·
                  ETA confidence: {formatValue(progressPayload.eta_confidence)}
                </Text>
                <SimpleGrid columns={{ base: 1, md: 3 }} gap={2.5} mt={3}>
                  <SummaryCard
                    label="Initialization"
                    value={Object.keys(progressPayload).length === 0 ? "In progress" : "Complete"}
                  />
                  <SummaryCard
                    label="Processing"
                    value={formatValue(progressPayload.reported_phase ?? progressPayload.phase)}
                  />
                  <SummaryCard
                    label="Finalization"
                    value={
                      terminalFailure
                        ? "Stopped"
                        : progressPayload.phase === "completed"
                          ? "Complete"
                          : "Pending"
                    }
                  />
                </SimpleGrid>
                <Text color={RAY_COLORS.muted} fontSize="13px" mt={3}>
                  Last heartbeat: {formatProgressHeartbeat(progressPayload.last_progress_at)} · Phase elapsed:{" "}
                  {formatProgressElapsed(progressPayload.phase_started_at)}
                </Text>
              </SectionFrame>
              <SectionFrame meta="bounded actor summaries" title="Actor progress">
                <KeyValueList
                  rows={
                    progressActors.length === 0
                      ? [["Status", "No actor progress reported"]]
                      : progressActors
                          .slice(0, 12)
                          .map((actor) => [
                            `Actor ${formatValue(actor.actor_index)}`,
                            `${formatValue(actor.processed_units)} / ${formatValue(actor.total_units)} · ${formatValue(actor.phase)} · failed ${formatValue(actor.failed_units)}`,
                          ])
                  }
                />
              </SectionFrame>
            </Box>
          ) : undefined}

          {activeSection === "metrics" ? (
            <Box
              display="grid"
              gap={3}
              gridTemplateColumns={{ base: "1fr", xl: "minmax(0, 1.38fr) minmax(300px, 0.82fr)" }}
            >
              <SectionFrame meta="Dashboard agent / Prometheus series" title="System metrics">
                <SimpleGrid columns={{ base: 1, md: 4 }} gap={2.5} mb={4}>
                  <SummaryCard
                    label="CPU utilization"
                    meta={cpuSample?.metric_name}
                    value={formatMetricSample(cpuSample)}
                  />
                  <SummaryCard
                    label="Memory used"
                    meta={memorySample?.metric_name}
                    value={formatMetricSample(memorySample)}
                  />
                  <SummaryCard
                    label="Object store"
                    meta={objectStoreSample?.metric_name}
                    value={formatMetricSample(objectStoreSample)}
                  />
                  <SummaryCard
                    label="Task throughput"
                    meta={throughputSample?.metric_name ?? taskMetricSample?.metric_name}
                    value={formatMetricSample(throughputSample ?? taskMetricSample)}
                  />
                </SimpleGrid>
                {samples.length === 0 ? (
                  <Text color={RAY_COLORS.muted}>暂无 Metrics samples。</Text>
                ) : (
                  <MetricChart samples={samples} />
                )}
              </SectionFrame>

              <Flex direction="column" gap={3}>
                <SectionFrame meta="operator signals" title="Metric signals">
                  <KeyValueList
                    rows={[
                      ["Metric names", formatValue(metricNames.length)],
                      ["Samples", formatValue(samples.length)],
                      ["CPU", formatMetricSample(cpuSample)],
                      ["Object store", formatMetricSample(objectStoreSample)],
                    ]}
                  />
                </SectionFrame>
                <SectionFrame meta="labels from samples" title="Labels">
                  <Text color={RAY_COLORS.muted} fontSize="12px" lineHeight="1.55">
                    Ray metric labels such as SessionName, instance, JobId, actor, task, and component are
                    preserved in the samples table for task-scoped filtering.
                  </Text>
                </SectionFrame>
              </Flex>
            </Box>
          ) : undefined}

          {hasDedicatedSection ? undefined : (
            <SectionFrame meta="Latest published snapshot" title={getSectionLabel(activeSection)}>
              <SimpleGrid columns={{ base: 1, md: 3 }} gap={2.5} mb={4}>
                <SummaryCard label="Records" value={formatValue(activeRows.length)} />
                <SummaryCard
                  label="Source Status"
                  value={<StatusText value={activeSnapshot?.source_status} />}
                />
                <SummaryCard
                  label="Collected At"
                  value={
                    activeSnapshot?.collected_at === undefined
                      ? "-"
                      : formatUtcPlus8(activeSnapshot.collected_at)
                  }
                />
              </SimpleGrid>
              {Object.keys(activeStates).length === 0 ? undefined : (
                <Box mb={4}>
                  <Text color={RAY_COLORS.text} fontSize="15px" fontWeight="750" mb={2.5}>
                    State breakdown
                  </Text>
                  <StateBreakdown states={activeStates} />
                </Box>
              )}
              <GenericSectionTable
                emptyText={`暂无 ${getSectionLabel(activeSection)} records。`}
                rows={activeRows}
              />
              {activeRows.length === 0 && activeSnapshot?.payload !== undefined ? (
                <Code display="block" maxH="280px" mt={4} overflow="auto" p={3} whiteSpace="pre-wrap">
                  {renderJson(formatJsonValueForDisplay(activeSnapshot.payload))}
                </Code>
              ) : undefined}
            </SectionFrame>
          )}
        </Box>
      </Box>
    </Box>
  );
};
