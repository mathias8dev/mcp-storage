import { App } from "@modelcontextprotocol/ext-apps";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { CallToolResultSchema } from "@modelcontextprotocol/sdk/types.js";
import { z } from "zod";

export interface Connection {
  actions: ReadonlySet<string>;
  call(action: string, args: Record<string, unknown>, signal?: AbortSignal): Promise<unknown>;
  openLink(url: string): Promise<void>;
}

const manifest = z.object({ prefix: z.string(), actions: z.array(z.string()) });

interface ToolResult {
  isError?: boolean;
  structuredContent?: unknown;
  content?: { type: string; text?: string }[];
}

function data(result: ToolResult) {
  if (result.isError) {
    throw new Error(result.content?.find((part) => part.type === "text")?.text ?? "Storage operation failed");
  }
  return result.structuredContent;
}

function bind(
  result: ToolResult,
  call: (name: string, args: Record<string, unknown>, signal?: AbortSignal) => Promise<ToolResult>,
  openLink: Connection["openLink"],
): Connection {
  const { prefix, actions } = manifest.parse(data(result));
  const enabled = new Set(actions);
  return {
    actions: enabled,
    async call(action, args, signal) {
      if (!enabled.has(action)) throw new Error("This action is unavailable");
      signal?.throwIfAborted();
      return data(await call(prefix + action, args, signal));
    },
    openLink,
  };
}

export async function connect(
  onConnected: (connection: Connection) => void,
  onError: (error: unknown) => void,
): Promise<void> {
  const endpoint = document.querySelector<HTMLMetaElement>('meta[name="mcp-endpoint"]')?.content;
  if (endpoint) {
    const opener = document.querySelector<HTMLMetaElement>('meta[name="mcp-open-tool"]')?.content;
    if (!opener) throw new Error("File Manager is missing its opening tool");
    const url = new URL(endpoint, location.origin);
    if (url.origin !== location.origin) throw new Error("Invalid storage endpoint");
    const client = new Client({ name: "Storage File Manager", version: "1.0.0" });
    await client.connect(new StreamableHTTPClientTransport(url));
    const call = async (name: string, args: Record<string, unknown>, signal?: AbortSignal) =>
      CallToolResultSchema.parse(await client.callTool(
        { name, arguments: args }, CallToolResultSchema, { signal, timeout: 240_000 },
      ));
    onConnected(bind(await call(opener, {}), call, async (url) => {
      window.open(url, "_blank", "noopener,noreferrer");
    }));
    return;
  }
  const app = new App({ name: "Storage File Manager", version: "1.0.0" });
  app.ontoolresult = (result) => {
    try {
      onConnected(bind(
        result,
        (name, args, signal) =>
          app.callServerTool({ name, arguments: args }, { signal, timeout: 240_000 }),
        async (url) => {
          const result = await app.openLink({ url });
          if (result.isError) throw new Error("The host could not open this link");
        },
      ));
    } catch (error) {
      onError(error);
    }
  };
  await app.connect();
}
