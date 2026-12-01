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
import type { TFunction } from "i18next";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { toaster } from "src/components/ui";

import { createErrorToaster } from "./errorHandling";

vi.mock("src/components/ui", () => ({ toaster: { create: vi.fn() } }));

const translate = vi.fn((key: string) => key) as unknown as TFunction;
const options = { titleKey: "components:triggerDag.configurationSaveFailed" };

describe("createErrorToaster", () => {
  beforeEach(() => vi.clearAllMocks());

  it("displays the conflict ID and source paths returned by the API", () => {
    const detail =
      "DAG_ID_CONFLICT: DAG ID 'occupied' is already registered by testing:original.py; " +
      "cannot use it for testing:later.py. Choose an unused DAG ID.";

    createErrorToaster({ body: { detail }, message: "Conflict", status: 409 }, options, translate);

    expect(toaster.create).toHaveBeenCalledWith({
      description: detail,
      title: options.titleKey,
      type: "error",
    });
  });

  it.each([{ message: "Network error" }, { body: { detail: [] }, message: "Network error" }])(
    "keeps the existing message when no text detail is available",
    (error) => {
      createErrorToaster(error, options, translate);

      expect(toaster.create).toHaveBeenCalledWith({
        description: "Network error",
        title: options.titleKey,
        type: "error",
      });
    },
  );

  it("leaves forbidden responses to the existing permission handler", () => {
    createErrorToaster({ body: { detail: "Forbidden" }, status: 403 }, options, translate);

    expect(toaster.create).not.toHaveBeenCalled();
  });
});
