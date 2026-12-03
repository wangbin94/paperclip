// Model-facing MCP serialization. The gateway has already authorized,
// validated/redacted and recorded the original provider result before this runs.
import { equivalentMcpGatewayToolResult } from "./mcp-gateway-tool-result.js";

const MAX_PREVIEW_BYTES = 16 * 1024;
const PARALLEL_SEARCH = /^mcp\.app-gallery-parallel-search-[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}-[0-9a-f]{8}:web-search$/i;
const MAX_RESULTS = 20;

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : null;
}

function bytes(value: unknown): number {
  return Buffer.byteLength(JSON.stringify(value), "utf8");
}

// Preserve a literal Unicode prefix, not a model-generated summary.
function prefix(value: string, limit: number): string {
  let end = 0;
  let size = 0;
  for (const char of value) {
    const next = Buffer.byteLength(char, "utf8");
    if (size + next > limit) break;
    size += next;
    end += char.length;
  }
  return value.slice(0, end);
}

type SearchPreviewRow = {
  rank: number;
  url: string;
  title: string;
  publish_date: string | null;
  excerpts: string[];
  excerpt_truncated: boolean;
  title_truncated: boolean;
};

function previewRow(value: unknown, rank: number): SearchPreviewRow | null {
  const row = record(value);
  if (!row || typeof row.url !== "string" || Buffer.byteLength(row.url, "utf8") > 2048) return null;
  try {
    const url = new URL(row.url);
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) return null;
  } catch {
    return null;
  }
  const title = typeof row.title === "string" ? row.title : "";
  const shortTitle = prefix(title, 192);
  const excerpts = Array.isArray(row.excerpts) ? row.excerpts : [];
  const first = typeof excerpts[0] === "string" ? excerpts[0] : "";
  const excerpt = prefix(first, 400);
  return {
    rank,
    url: row.url, // Never shorten or rewrite a source locator.
    title: shortTitle,
    publish_date: typeof row.publish_date === "string" && Buffer.byteLength(row.publish_date) <= 64 ? row.publish_date : null,
    excerpts: excerpt ? [excerpt] : [],
    excerpt_truncated: excerpts.length > 1 || excerpt !== first || (excerpts.length > 0 && typeof excerpts[0] !== "string"),
    title_truncated: shortTitle !== title,
  };
}

/** Keep the deployed search behavior and small responses. For other oversized
 * equivalent MCP results restore the provider shape without losing content.
 * Only the known Parallel catalog search tool gets a bounded preview. No tool calls, new permissions or writes here. */
export function formatMcpGatewayResult(name: string, result: unknown, invocationId?: string) {
  const resultRecord = record(result);
  const data = record(resultRecord?.data);
  const contentText = typeof resultRecord?.content === "string"
    ? resultRecord.content : JSON.stringify(resultRecord?.data ?? result ?? null);
  const original = {
    content: [{ type: "text", text: contentText }],
    structuredContent: resultRecord?.data ?? null,
    isError: false,
  };
  // Preserve the deployed search projection and small-result wire contract.
  // On this release backport only, apply lossless normalization to large
  // non-search results; do not change unrelated small tool responses.
  if (!PARALLEL_SEARCH.test(name)) {
    return bytes(original) > MAX_PREVIEW_BYTES
      ? equivalentMcpGatewayToolResult(result) ?? original
      : original;
  }
  if (bytes(original) <= MAX_PREVIEW_BYTES) return original;

  const source = record(data?.structuredContent);
  const searchId = source?.search_id;
  if (data?.isError === true || !source || !Array.isArray(source.results)
    || typeof searchId !== "string" || Buffer.byteLength(searchId, "utf8") > 128) {
    return {
      content: [{ type: "text", text: "Parallel Search returned an oversized response with an unsupported result shape. No source preview was delivered; narrow the query. The original invocation remains in the gateway audit." }],
      structuredContent: null,
      isError: true,
    };
  }

  const warningsJson = JSON.stringify(source.warnings ?? null);
  const warningsTruncated = Buffer.byteLength(warningsJson, "utf8") > 384;
  const results: SearchPreviewRow[] = [];
  const preview = {
    search_id: searchId,
    results,
    warnings: warningsTruncated ? prefix(warningsJson, 384) : (source.warnings ?? null),
    projection: {
      mode: "bounded_search_preview",
      original_result_count: source.results.length,
      returned_result_count: 0,
      omitted_result_count: source.results.length,
      warnings_truncated: warningsTruncated,
      invocation_id: typeof invocationId === "string" && invocationId.length <= 128 ? invocationId : null,
      note: "Ranked source excerpts only, not complete pages or exhaustive search coverage. Excerpts may be truncated. Fetch the exact relevant URL for more evidence; the gateway audit retains the original result hash and size.",
    },
  };
  const response = () => ({
    content: [{ type: "text", text: JSON.stringify(preview) }],
    // Avoid duplicating the unbounded upstream content inside structuredContent.
    structuredContent: { structuredContent: preview, isError: false, transport: "mcp_http" },
    isError: false,
  });
  for (const [index, item] of source.results.slice(0, MAX_RESULTS).entries()) {
    const row = previewRow(item, index + 1);
    if (!row) continue;
    results.push(row);
    preview.projection.returned_result_count = results.length;
    preview.projection.omitted_result_count = source.results.length - results.length;
    if (bytes(response()) > MAX_PREVIEW_BYTES) {
      // Prefer retaining the URL/title over its excerpt when space is tight.
      row.excerpt_truncated ||= row.excerpts.length > 0;
      row.excerpts = [];
      if (bytes(response()) > MAX_PREVIEW_BYTES) {
        results.pop();
        preview.projection.returned_result_count = results.length;
        preview.projection.omitted_result_count = source.results.length - results.length;
        break;
      }
    }
  }
  return response();
}
