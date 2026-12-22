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
export type Point = { x: number; y: number };

const UTC_PLUS_8_TIME_ZONE = "Asia/Shanghai";

export const formatUtcPlus8 = (datetime: string): string => {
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

// Date.parse discards the last three fractional digits. Keep UTC microseconds
// for comparison and for the chart’s linear scale.
export const timeMicros = (iso: string) => {
  const fraction = /\.(?<digits>\d+)/u.exec(iso)?.groups?.digits ?? "";

  return Date.parse(iso) * 1000 + Number(fraction.padEnd(6, "0").slice(3, 6));
};

export const isoMicros = (micros: number) => {
  const whole = Math.round(micros);
  const ms = Math.floor(whole / 1000);

  return new Date(ms).toISOString().replace("Z", `${String(whole - ms * 1000).padStart(3, "0")}Z`);
};

export const seriesPoints = (
  samples: ReadonlyArray<{ break_before?: boolean | null; sampled_at: string; value: number }>,
) => {
  const ordered = [...samples].sort(
    (left, right) => timeMicros(left.sampled_at) - timeMicros(right.sampled_at),
  );

  return ordered.flatMap(({ break_before: gap, sampled_at: at, value }, index) => {
    const x = timeMicros(at);
    const previous = ordered[index - 1];

    return gap === true && previous !== undefined
      ? [
          { x: (timeMicros(previous.sampled_at) + x) / 2, y: Number.NaN },
          { x, y: value },
        ]
      : [{ x, y: value }];
  });
};

// Retain original indices, including explicit breaks between observations.
export const sampleExtrema = (values: Array<number>, bucketSize: number) => {
  const points: Array<Point> = [];
  let min: Point | undefined;
  let max: Point | undefined;

  const flush = () => {
    if (min && max) {
      if (min.x === max.x) {
        points.push(min);
      } else if (min.x < max.x) {
        points.push(min, max);
      } else {
        points.push(max, min);
      }
    }
    min = undefined;
    max = undefined;
  };

  values.forEach((y, x) => {
    if (x % bucketSize === 0) {
      flush();
    }
    if (!Number.isFinite(y)) {
      flush();
      if (x === 0 || Number.isFinite(values[x - 1])) {
        points.push({ x, y: Number.NaN });
      }
    } else if (
      x === 0 ||
      x === values.length - 1 ||
      !Number.isFinite(values[x - 1]) ||
      !Number.isFinite(values[x + 1])
    ) {
      flush();
      points.push({ x, y });
    } else {
      if (!min || y < min.y) {
        min = { x, y };
      }
      if (!max || y >= max.y) {
        max = { x, y };
      }
    }
  });

  return points;
};
