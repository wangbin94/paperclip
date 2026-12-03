import { describe, expect, it } from "vitest";
import { formatMcpGatewayResult } from "./mcp-gateway-result.js";

const parallel = "mcp.app-gallery-parallel-search-11111111-2222-4333-8444-555555555555-abcdef12:web-search";
const invocation = "test-invocation";
function providerResult(results: unknown[], warnings: unknown = null) {
  const structuredContent = { search_id: "search_fixture", results, warnings, metadata: null };
  const content = JSON.stringify(structuredContent);
  return { content, data: { content: [{ type: "text", text: content }], structuredContent, isError: false, transport: "mcp_http" } };
}
function rows(count: number, excerpt = "A literal gameplay excerpt. ".repeat(150)) {
  return Array.from({ length: count }, (_, i) => ({ url: "https://example.com/guide/" + i, title: "Guide " + i, publish_date: "2025-01-01", excerpts: [excerpt] }));
}
function projected(result: ReturnType<typeof formatMcpGatewayResult>) {
  return JSON.parse(result.content[0].text);
}
function size(result: unknown) { return Buffer.byteLength(JSON.stringify(result), "utf8"); }

describe("MCP gateway model-facing result delivery", () => {
  it("preserves the old contract for small Parallel results and other tools", () => {
    for (const [name, input] of [[parallel, providerResult(rows(1, "short"))], ["mcp.ideation:get-reviews", providerResult(rows(10))], [parallel.replace("web-search", "web-fetch"), providerResult(rows(10))]] as const) {
      expect(formatMcpGatewayResult(name, input)).toEqual({
        content: [{ type: "text", text: input.content }],
        structuredContent: input.data,
        isError: false,
      });
    }
  });

  it("restores the canonical provider shape for large equivalent non-search results", () => {
    const old = providerResult(rows(10));
    const input = { ...old, data: { ...old.data, spawnedLocalProcess: false } };
    const before = structuredClone(input);
    for (const name of [parallel.replace("web-search", "web-fetch"), "mcp.other:read"]) {
      const output = formatMcpGatewayResult(name, input);
      expect(output).toEqual({
        content: [{ type: "text", text: input.content }],
        structuredContent: input.data.structuredContent,
        isError: false,
        _meta: { "paperclip/tool-execution": { transport: "mcp_http", spawnedLocalProcess: false } },
      });
      expect(input).toEqual(before);
    }
  });

  it("preserves small equivalent, divergent and unknown result contracts", () => {
    const small = providerResult(rows(1, "short"));
    const large = providerResult(rows(10));
    const withMeta = (result: typeof small) => ({
      ...result, data: { ...result.data, spawnedLocalProcess: false },
    });
    const input = withMeta(large);
    for (const v of [
      withMeta(small),
      { ...input, data: { ...input.data, structuredContent: { ...input.data.structuredContent, changed: true } } },
      { ...input, data: { ...input.data, isError: true } },
      { ...input, extra: true },
    ]) {
      expect(formatMcpGatewayResult("mcp.other:read", v)).toEqual({
        content: [{ type: "text", text: v.content }],
        structuredContent: v.data,
        isError: false,
      });
    }
  });

  it("keeps all ten ranked URLs from a representative oversized response within the serialized bound", () => {
    const originals = rows(10);
    const input = providerResult(originals);
    const before = JSON.stringify(input);
    const result = formatMcpGatewayResult(parallel, input, invocation);
    const output = projected(result);
    expect(size(result)).toBeLessThanOrEqual(16 * 1024);
    expect(output.results.map((r: { url: string }) => r.url)).toEqual(originals.map(r => r.url));
    expect(output.projection).toMatchObject({ original_result_count: 10, returned_result_count: 10, omitted_result_count: 0, invocation_id: invocation });
    expect(output.results.every((r: { excerpt_truncated: boolean }) => r.excerpt_truncated)).toBe(true);
    expect(JSON.stringify(input)).toBe(before);
    expect(result.structuredContent).toEqual({ structuredContent: output, isError: false, transport: "mcp_http" });
    for (const [i, row] of output.results.entries()) {
      expect(originals[i].excerpts[0].startsWith(row.excerpts[0])).toBe(true);
    }
  });

  it("reports omissions and bounds UTF-8 bytes, JSON escapes, and warning previews", () => {
    const originals = rows(60, '"\\🚀汉字\\n'.repeat(1500));
    const input = providerResult(originals, ["warning".repeat(10000)]);
    const result = formatMcpGatewayResult(parallel, input);
    const output = projected(result);
    expect(size(result)).toBeLessThanOrEqual(16 * 1024);
    expect(output.projection.original_result_count).toBe(60);
    expect(output.projection.returned_result_count + output.projection.omitted_result_count).toBe(60);
    expect(output.projection.omitted_result_count).toBeGreaterThan(0);
    expect(output.projection.warnings_truncated).toBe(true);
    expect(output.results.every((r: { excerpts: string[] }) => r.excerpts.every(e => !e.includes("\uFFFD")))).toBe(true);
  });

  it("does not invent a URL when an upstream locator cannot be used", () => {
    const originals = rows(10);
    originals[0].url = "file:///etc/passwd";
    originals[1].url = "https://example.com/" + "a".repeat(2048);
    const result = formatMcpGatewayResult(parallel, providerResult(originals));
    const output = projected(result);
    expect(output.results[0].rank).toBe(3);
    expect(output.projection.omitted_result_count).toBeGreaterThanOrEqual(2);
  });

  it("delivers an explicit bounded error for an unsupported oversized search response", () => {
    const input = { content: "x".repeat(100000), data: { structuredContent: { other: true } } };
    const result = formatMcpGatewayResult(parallel, input);
    expect(result.isError).toBe(true);
    expect(size(result)).toBeLessThan(1024);
  });
});
