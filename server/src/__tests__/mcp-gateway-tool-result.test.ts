import express from "express";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import { mcpGatewayProtocolRoutes } from "../routes/tool-gateway.js";
import {
  equivalentMcpGatewayToolResult,
  MCP_GATEWAY_EXECUTION_META_KEY,
} from "../services/mcp-gateway-tool-result.js";
import { ToolGatewayHttpError, type ToolGatewayService } from "../services/tool-gateway.js";

function syntheticPayload() {
  return {
    provider: "synthetic",
    results: Array.from({ length: 40 }, (_, index) => ({
      id: index,
      title: `Synthetic page ${index}`,
      excerpt: `Synthetic "quoted" line ${index}\n`.repeat(30),
      score: null,
      tags: ["alpha", "beta"],
    })),
  };
}

function normalized(
  text: string = JSON.stringify(syntheticPayload()),
  structuredContent: unknown = syntheticPayload(),
  transport = "mcp_http",
  spawnedLocalProcess = false,
) {
  return {
    content: text,
    data: {
      content: [{ type: "text", text }] as unknown[],
      structuredContent,
      isError: false,
      transport,
      spawnedLocalProcess,
    },
  };
}

/** The route's behavior for every result that is not an equivalent duplicate. */
function envelope(result: unknown) {
  const record = result && typeof result === "object" && !Array.isArray(result)
    ? result as Record<string, unknown>
    : null;
  return {
    content: [{
      type: "text",
      text: typeof record?.content === "string" ? record.content : JSON.stringify(record?.data ?? result ?? null),
    }],
    structuredContent: record?.data ?? null,
    isError: false,
  };
}

const fallbackCases: Array<[string, () => unknown]> = [
  ["divergent text and structured content", () => normalized(JSON.stringify({ a: 1 }), { a: 2 })],
  ["extra structured field", () => normalized(JSON.stringify({ a: 1 }), { a: 1, b: 2 })],
  ["different array order", () => normalized(JSON.stringify({ a: [1, 2] }), { a: [2, 1] })],
  ["different value type", () => normalized(JSON.stringify({ a: "1" }), { a: 1 })],
  ["redacted only in structured content", () => normalized(JSON.stringify({ note: "visible" }), { note: "***REDACTED***" })],
  ["redacted only in text", () => normalized(JSON.stringify({ note: "***REDACTED***" }), { note: "visible" })],
  ["non-JSON text", () => normalized("read ok", { ok: true })],
  ["JSON array", () => normalized("[1]", [1])],
  ["JSON scalar", () => normalized("1", 1)],
  ["missing structured content", () => normalized("{}", null)],
  ["no blocks", () => {
    const result = normalized("{}", {});
    result.data.content = [];
    return result;
  }],
  ["multiple blocks", () => {
    const result = normalized("{}", {});
    result.data.content.push({ type: "text", text: "more" });
    return result;
  }],
  ["non-text block", () => {
    const result = normalized("{}", {});
    result.data.content = [{ type: "resource", resource: { uri: "synthetic://one", text: "{}" } }];
    return result;
  }],
  ["block annotations", () => {
    const result = normalized("{}", {});
    result.data.content = [{ type: "text", text: "{}", annotations: { priority: 1 } }];
    return result;
  }],
  ["block text unlike normalized content", () => ({ ...normalized("{}", {}), content: "{ }" })],
  ["unknown data key", () => {
    const result = normalized("{}", {});
    return { ...result, data: { ...result.data, extra: true } };
  }],
  ["missing data key", () => {
    const { spawnedLocalProcess: _omitted, ...data } = normalized("{}", {}).data;
    return { content: "{}", data };
  }],
  ["unknown result key", () => ({ ...normalized("{}", {}), extra: true })],
  ["error flag", () => {
    const result = normalized("{}", {});
    return { ...result, data: { ...result.data, isError: true } };
  }],
  ["error result", () => ({ ...normalized("{}", {}), error: "MCP tool returned an error result" })],
  ["unknown transport", () => normalized("{}", {}, "other")],
  ["non-boolean process flag", () => {
    const result = normalized("{}", {});
    return { ...result, data: { ...result.data, spawnedLocalProcess: "no" } };
  }],
  ["REST result", () => ({ content: "{}", data: { structuredContent: {}, transport: "rest_api" } })],
  ["internal result", () => ({ content: "done", data: { ok: true } })],
  ["result summary", () => ({ sha256: "synthetic", sizeBytes: 2 })],
  ["plain string", () => "done"],
  ["array", () => [1, 2]],
  ["null", () => null],
];

describe("equivalentMcpGatewayToolResult", () => {
  it.each([
    ["mcp_http", false],
    ["local_stdio", true],
    ["cognee_cloud", false],
  ])("returns the provider shape for a large %s result without mutating the input", (transport, spawned) => {
    const input = normalized(undefined, undefined, transport, spawned);
    const before = structuredClone(input);

    const output = equivalentMcpGatewayToolResult(input);

    expect(output).toStrictEqual({
      content: [{ type: "text", text: before.content }],
      structuredContent: syntheticPayload(),
      isError: false,
      _meta: { [MCP_GATEWAY_EXECUTION_META_KEY]: { transport, spawnedLocalProcess: spawned } },
    });
    expect(input).toStrictEqual(before);
    expect(before.content.length).toBeGreaterThan(30_000);
    expect(JSON.stringify(output).length).toBeLessThan(JSON.stringify(envelope(input)).length * 0.7);
  });

  it("ignores property order and formatting while preserving the original text", () => {
    const text = '{\n  "b": { "d": 2, "c": 1 },\n  "a": "x"\n}';
    const output = equivalentMcpGatewayToolResult(normalized(text, { a: "x", b: { c: 1, d: 2 } }));
    expect(output?.content).toStrictEqual([{ type: "text", text }]);
    expect(output?.structuredContent).toStrictEqual({ a: "x", b: { c: 1, d: 2 } });
  });

  it.each(fallbackCases)("declines %s", (_name, build) => {
    const input = build();
    const before = structuredClone(input);
    expect(equivalentMcpGatewayToolResult(input)).toBeNull();
    expect(input).toStrictEqual(before);
  });
});

describe("MCP gateway protocol tools/call result", () => {
  function call(executeTool: () => Promise<unknown>) {
    const app = express()
      .use(express.json())
      .use(mcpGatewayProtocolRoutes({ executeTool: vi.fn(executeTool) } as unknown as ToolGatewayService));
    return request(app)
      .post("/mcp/gateways/synthetic")
      .set("authorization", "Bearer synthetic-token")
      .send({ jsonrpc: "2.0", id: 7, method: "tools/call", params: { name: "synthetic_tool", arguments: {} } });
  }

  const completed = (result: unknown) => async () => ({ status: "completed", result });

  it("sends an equivalent payload once per MCP representation", async () => {
    const input = normalized();
    const response = await call(completed(input)).expect(200);
    expect(response.body).toStrictEqual({
      jsonrpc: "2.0",
      id: 7,
      result: equivalentMcpGatewayToolResult(input),
    });
    expect(response.body.result.structuredContent).toStrictEqual(syntheticPayload());
  });

  it.each(fallbackCases)("keeps the existing envelope for %s", async (_name, build) => {
    const response = await call(completed(build())).expect(200);
    expect(response.body).toStrictEqual({ jsonrpc: "2.0", id: 7, result: envelope(build()) });
  });

  it("keeps provider tool errors as MCP error results", async () => {
    const response = await call(async () => {
      throw new ToolGatewayHttpError(502, "synthetic failure", "tool_error");
    }).expect(200);
    expect(response.body.result).toStrictEqual({
      content: [{ type: "text", text: "synthetic failure" }],
      isError: true,
    });
  });
});
