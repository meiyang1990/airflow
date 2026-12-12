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
import { describe, expect, it } from "vitest";
import { parse } from "yaml";

import { formatEffectiveYaml } from "./formatEffectiveYaml";

describe("formatEffectiveYaml", () => {
  it.each([
    ["null", "[a, b]"],
    ["[a, b]", "null"],
    ["[{x: 1}]", "[]"],
    ["[a]", "[a, b]"],
    ["true", "false"],
    ["1", "0"],
    ["2", "'002'"],
    ["1", "9007199254740993"],
  ])("applies the override from %s to %s", (source, effective) => {
    const result = formatEffectiveYaml(`params: ${source}`, `params: ${effective}`);

    expect(parse(result, { intAsBigInt: true })).toEqual({
      params: parse(effective, { intAsBigInt: true }) as unknown,
    });
  });

  it("preserves source order and integer counts when runtime defaults are added", () => {
    const source = "stages:\n- actor: { num_cpus: 2, num_gpus: 0 }\n- name: merge\n";
    const effective =
      "stages:\n- actor: { memory: '', num_gpus: 0.0, num_cpus: 2.0 }\n- name: merge\n  execution: {}";

    expect(formatEffectiveYaml(source, effective)).toBe(source);
  });

  it("never exposes extra fields when YAML is invalid", () => {
    expect(formatEffectiveYaml("invalid: [", "extra: 1")).toBe("无法解析 YAML");
    expect(formatEffectiveYaml("count: 1", "invalid: [")).toBe("无法解析 YAML");
  });
});
