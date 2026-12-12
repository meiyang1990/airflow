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
import { isMap, isScalar, isSeq, parseDocument } from "yaml";

// Snapshot maps contain runtime defaults. Only visit keys declared in the original file.
const applyEffectiveValues = (source: unknown, effective: unknown): unknown => {
  if (isMap(source) && isMap(effective)) {
    for (const pair of source.items) {
      if (isScalar(pair.key)) {
        pair.value = applyEffectiveValues(pair.value, effective.get(pair.key.value, true));
      }
    }
  } else if (isSeq(effective) && effective.items.every(isScalar) && (isScalar(source) || isSeq(source))) {
    // An override can replace a nullable parameter or clear a list.
    return effective;
  } else if (isSeq(source) && isSeq(effective)) {
    // The runtime preserves stage and operator order. Each item has its own set of fields.
    source.items = source.items
      .slice(0, effective.items.length)
      .map((item, index) => applyEffectiveValues(item, effective.items[index]));
  } else if (isScalar(effective) && (isSeq(source) || isScalar(source))) {
    // Runtime resource normalization turns integer CPU/GPU counts into floats.
    if (
      isScalar(source) &&
      typeof source.value === "bigint" &&
      typeof effective.value === "number" &&
      Number.isSafeInteger(effective.value)
    ) {
      source.value = BigInt(effective.value);

      return source;
    }

    return effective;
  }

  return source;
};

export const formatEffectiveYaml = (sourceYaml: string, effectiveYaml: string) => {
  try {
    const source = parseDocument(sourceYaml, { intAsBigInt: true });
    const effective = parseDocument(effectiveYaml, { intAsBigInt: true });

    if (source.errors.length || effective.errors.length) {
      return "无法解析 YAML";
    }
    applyEffectiveValues(source.contents, effective.contents);

    return source.toString({ indentSeq: false, lineWidth: 0 });
  } catch {
    return "无法解析 YAML";
  }
};
