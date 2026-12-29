import { App } from "@modelcontextprotocol/ext-apps";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { CallToolResultSchema } from "@modelcontextprotocol/sdk/types.js";
import { z } from "zod";

export interface Connection {
  actions: ReadonlySet<string>;
  downloadChunkBytes?: number;
  call(action: string, args: Record<string, unknown>, signal?: AbortSignal): Promise<unknown>;
  openLink(url: string): Promise<void>;
}

const catalogTools = {
  prefix: z.string(), actions: z.array(z.string()),
  download_chunk_bytes: z.number().int().min(256 * 1024).max(8 * 1024 * 1024).optional(),
};
const sourceFields = {
  id: z.string(), label: z.string(), root_label: z.string(), available: z.boolean(),
};
const catalogSource = z.object({
  ...sourceFields, ...catalogTools, kind: z.literal("catalog"), unavailable: z.string(),
});
const fileSource = z.object({
  ...sourceFields, kind: z.literal("files"), list_tool: z.string(), read_tool: z.string().nullable(),
  download_tool: z.string().nullable(), download_args: z.record(z.string(), z.unknown()),
});
const copy = z.object({
  source: z.string(), destination: z.string(), submit_tool: z.string(), status_tool: z.string(),
  restore_tool: z.string().optional(), release_tool: z.string().optional(), options: z.boolean().optional(),
});
const manifest = z.union([
  z.object({
    title: z.string(), sources: z.array(z.discriminatedUnion("kind", [catalogSource, fileSource])),
    copies: z.array(copy), reopen_tool: z.string().optional(),
  }),
  z.object(catalogTools),
]);

export type Source = z.infer<typeof catalogSource> | z.infer<typeof fileSource>;
export type FileSource = z.infer<typeof fileSource>;
export type FileCopy = z.infer<typeof copy>;
export interface FileManagerConnection {
  title: string;
  sources: Source[];
  copies: FileCopy[];
  connection: Connection;
  reopen?: () => Promise<void>;
}

export function catalogConnection(connection: Connection, source: z.infer<typeof catalogSource>): Connection {
  return {
    actions: new Set(source.actions),
    downloadChunkBytes: source.download_chunk_bytes,
    call: (action, args, signal) => connection.call(source.prefix + action, args, signal),
    openLink: connection.openLink,
  };
}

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
  onConnected: (connection: FileManagerConnection) => void,
): FileManagerConnection {
  const opened = manifest.parse(data(result));
  const configured = "sources" in opened ? opened : {
    title: "File Manager",
    sources: [catalogSource.parse({
      ...opened, id: "catalog", kind: "catalog", label: "Files", root_label: "Files",
      available: opened.actions.includes("list_files"), unavailable: "Storage is unavailable.",
    })],
    copies: [],
  };
  const enabled = new Set<string>();
  for (const source of configured.sources) {
    if (!source.available) continue;
    if (source.kind === "catalog") {
      for (const action of source.actions) enabled.add(source.prefix + action);
    } else {
      enabled.add(source.list_tool);
      if (source.read_tool) enabled.add(source.read_tool);
      if (source.download_tool) enabled.add(source.download_tool);
    }
  }
  for (const action of configured.copies) {
    enabled.add(action.submit_tool);
    enabled.add(action.status_tool);
    if (action.restore_tool) enabled.add(action.restore_tool);
    if (action.release_tool) enabled.add(action.release_tool);
  }
  const connection: Connection = {
    actions: enabled,
    async call(name, args, signal) {
      if (!enabled.has(name)) throw new Error("This action is unavailable");
      signal?.throwIfAborted();
      return data(await call(name, args, signal));
    },
    openLink,
  };
  const opener = "reopen_tool" in opened ? opened.reopen_tool : undefined;
  const reopen = opener && /^[a-zA-Z0-9_-]{0,40}open_file_manager$/.test(opener) ? async () => {
    const next = bind(await call(opener,{}),call,openLink,onConnected);
    if (JSON.stringify(next.sources)!==JSON.stringify(configured.sources)) onConnected(next);
  } : undefined;
  return { ...configured, connection, reopen };
}

// Progress extends an active call. An unresponsive peer still has a finite deadline.
function requestOptions(name: string, signal?: AbortSignal) {
  const long = /(?:complete_upload|verify_integrity|hydrate_file|evict_file|compress_file|offload_file|release_workspace_file)$/.test(name);
  return { signal, timeout: long ? 900_000 : 240_000, onprogress: () => {}, resetTimeoutOnProgress: true };
}

export async function connect(
  onConnected: (connection: FileManagerConnection) => void,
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
        { name, arguments: args }, CallToolResultSchema, requestOptions(name,signal),
      ));
    onConnected(bind(await call(opener, {}), call, async (url) => {
      window.open(url, "_blank", "noopener,noreferrer");
    }, onConnected));
    return;
  }
  const app = new App({ name: "Storage File Manager", version: "1.0.0" });
  app.ontoolresult = (result) => {
    try {
      onConnected(bind(
        result,
        (name, args, signal) =>
          app.callServerTool({ name, arguments: args }, requestOptions(name,signal)),
        async (url) => {
          const result = await app.openLink({ url });
          if (result.isError) throw new Error("The host could not open this link");
        }, onConnected,
      ));
    } catch (error) {
      onError(error);
    }
  };
  await app.connect();
}
