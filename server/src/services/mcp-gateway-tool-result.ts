import { isDeepStrictEqual } from "node:util";

export const MCP_GATEWAY_EXECUTION_META_KEY = "paperclip/tool-execution";

const NORMALIZED_MCP_TRANSPORTS = new Set(["mcp_http", "local_stdio", "cognee_cloud"]);

function recordWithKeys(value: unknown, keys?: readonly string[]): Record<string, unknown> | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  if (keys && (Object.keys(record).length !== keys.length || !keys.every((key) => Object.hasOwn(record, key)))) {
    return null;
  }
  return record;
}

function jsonTextEquals(text: string, expected: Record<string, unknown>): boolean {
  try {
    return isDeepStrictEqual(JSON.parse(text), expected);
  } catch {
    return false;
  }
}

/**
 * Restores the provider's MCP result shape when the normalized gateway result
 * only repeats one payload: a single text block holding the same JSON object as
 * `structuredContent`. Wrapping the whole normalized `data` envelope in that
 * case sends the payload to the MCP client more than once.
 *
 * Expects the validated (redacted) execution result. Returns null for anything
 * else, including unknown keys, so the caller keeps the full envelope.
 */
export function equivalentMcpGatewayToolResult(executionResult: unknown) {
  const result = recordWithKeys(executionResult, ["content", "data"]);
  if (!result || typeof result.content !== "string") return null;
  const data = recordWithKeys(result.data, [
    "content",
    "structuredContent",
    "isError",
    "transport",
    "spawnedLocalProcess",
  ]);
  if (
    !data ||
    data.isError !== false ||
    typeof data.transport !== "string" ||
    !NORMALIZED_MCP_TRANSPORTS.has(data.transport) ||
    typeof data.spawnedLocalProcess !== "boolean" ||
    !Array.isArray(data.content) ||
    data.content.length !== 1
  ) return null;
  const block = recordWithKeys(data.content[0], ["type", "text"]);
  if (!block || block.type !== "text" || block.text !== result.content) return null;
  const structuredContent = recordWithKeys(data.structuredContent);
  if (!structuredContent || !jsonTextEquals(result.content, structuredContent)) return null;
  return {
    content: [{ type: "text" as const, text: result.content }],
    structuredContent,
    isError: false,
    _meta: {
      [MCP_GATEWAY_EXECUTION_META_KEY]: {
        transport: data.transport,
        spawnedLocalProcess: data.spawnedLocalProcess,
      },
    },
  };
}
