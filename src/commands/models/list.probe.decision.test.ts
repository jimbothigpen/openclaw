import { describe, expect, it } from "vitest";
import { selectProbeModel } from "./list.probe.models.js";

describe("selectProbeModel decision-only handling", () => {
  const decisionInference = {
    chat: false as const,
    decision: {
      protocol: "typesafe-systemone",
      input: ["text" as const],
    },
  };

  it("marks direct decision-only candidates with decisionOnly", () => {
    const selected = selectProbeModel({
      provider: "typesafe",
      candidates: new Map([["typesafe", "decision-local"]]),
      catalog: [
        {
          provider: "typesafe",
          id: "decision-local",
          inference: decisionInference,
        },
      ],
    });
    expect(selected).toEqual({
      provider: "typesafe",
      model: "decision-local",
      decisionOnly: true,
    });
  });

  it("marks catalog fallback decision-only entries with decisionOnly", () => {
    const selected = selectProbeModel({
      provider: "typesafe",
      candidates: new Map(),
      catalog: [
        {
          provider: "typesafe",
          id: "kev-latest",
          inference: decisionInference,
        },
      ],
    });
    expect(selected).toEqual({
      provider: "typesafe",
      model: "kev-latest",
      decisionOnly: true,
    });
  });

  it("does not mark normal chat models as decisionOnly", () => {
    const selected = selectProbeModel({
      provider: "litellm",
      candidates: new Map([["litellm", "01-agentic-failover"]]),
      catalog: [
        {
          provider: "litellm",
          id: "01-agentic-failover",
        },
      ],
    });
    expect(selected).toEqual({
      provider: "litellm",
      model: "01-agentic-failover",
    });
  });
});
