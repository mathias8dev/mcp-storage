import { formatFileSize, type FileItem, type FileSystemAdapter } from "@marimo-team/react-finder";
import { useEffect, useRef, useState } from "react";
import { z } from "zod";

import type { Connection, FileCopy, FileSource } from "./connection";
import { errorMessage } from "./details";
import { CopyFile } from "./file-copy";

const entry = z.object({
  name: z.string().regex(/^[^/\x00]+$/).refine(name => name !== "." && name !== ".."),
  path: z.string(),
  type: z.enum(["file", "directory", "symlink"]),
  size: z.number().int().nonnegative(),
});
const listing = z.object({
  entries: entry.array(),
  revision: z.string().optional(),
  total: z.number().int().nonnegative(),
  next_offset: z.number().int().nonnegative(),
});
const textResult = z.object({ data: z.string(), eof: z.boolean() });
const artifact = z.object({ url: z.url({ protocol: /^https$/ }) });
const textExtensions = new Set([
  "txt", "md", "log", "json", "csv", "toml", "yaml", "yml", "css", "html", "py", "js", "ts",
]);

function logicalPath(path: string) {
  return path === "/" ? "." : path.slice(1).split("/").map(decodeURIComponent).join("/");
}

export function createFileAdapter(source: FileSource, connection: Connection): FileSystemAdapter {
  return {
    async list(path, opts) {
      const [offset,revision]: [number,string?] = opts?.cursor ? JSON.parse(opts.cursor) : [0];
      const directory = logicalPath(path);
      const data = listing.parse(await connection.call(source.list_tool, {
        path: directory, offset, limit: 100, ...(revision ? {revision} : {}),
      }, opts?.signal));
      if (data.next_offset < data.total && data.next_offset <= offset) {
        throw new Error("File listing could not advance");
      }
      return {
        items: data.entries.map(item => {
          const expected = directory === "." ? item.name : directory + "/" + item.name;
          if (item.path !== expected) throw new Error("Listing returned an invalid file path");
          return {
            path: (path === "/" ? "" : path) + "/" + encodeURIComponent(item.name),
            name: item.name,
            kind: item.type === "directory" ? "directory" : "file",
            size: item.type === "file" ? item.size : undefined,
            meta: { type: item.type },
          };
        }),
        cursor: data.next_offset < data.total ? JSON.stringify([data.next_offset,data.revision]) : undefined,
      };
    },
  };
}

export function canDownload(source: FileSource, item: FileItem) {
  return source.download_tool !== null && item.meta?.type !== "symlink";
}

export async function downloadSourceFile(source: FileSource, client: Connection, item: FileItem, signal?: AbortSignal) {
  if (!source.download_tool || !canDownload(source, item)) throw new Error("Download is unavailable");
  const link = artifact.parse(await client.call(source.download_tool, {
    ...source.download_args, path: logicalPath(item.path),
  }, signal));
  signal?.throwIfAborted();
  await client.openLink(link.url);
}

export function SourceFileDetails({ item, source, client, close, copies }: {
  item: FileItem;
  source: FileSource;
  client: Connection;
  close: () => void;
  copies: { route: FileCopy; label: string; openFolder: (path: string) => void }[];
}) {
  const path = logicalPath(item.path);
  const isLink = item.meta?.type === "symlink";
  const extension = item.name.toLowerCase().split(".").at(-1) ?? "";
  const readTool = !isLink && textExtensions.has(extension) ? source.read_tool : null;
  const [preview, setPreview] = useState<z.infer<typeof textResult>>();
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => () => request.current?.abort(), []);

  async function run(action: (signal: AbortSignal) => Promise<void>) {
    if (request.current) return;
    const controller = new AbortController();
    request.current = controller;
    setError("");
    setBusy(true);
    try {
      await action(controller.signal);
    } catch (problem) {
      if (!controller.signal.aborted) setError(errorMessage(problem));
    } finally {
      request.current = null;
      if (!controller.signal.aborted) setBusy(false);
    }
  }

  return <aside className="details" aria-label={source.label + " file details"}>
    <div className="panel-title">
      <span>Details</span>
      <button aria-label="Close details" onClick={close}>×</button>
    </div>
    <h2 className="detail-name">{item.name}</h2>
    <p className="detail-path muted">{source.root_label.replace(/\/$/, "")}/{path}</p>
    <dl className="properties">
      <dt>Location</dt><dd>{source.label}</dd>
      {isLink ? <><dt>Type</dt><dd>Symbolic link</dd></> : <>
        <dt>Size</dt><dd>{formatFileSize(item.size)}</dd>
      </>}
    </dl>
    <div className="actions">
      {readTool && <button disabled={busy} onClick={() => {
        if (preview) setPreview(undefined);
        else void run(async (signal) => {
          const value = await client.call(readTool, { path, offset: 0, limit: 65_536, encoding: "text" }, signal);
          if (!signal.aborted) setPreview(textResult.parse(value));
        });
      }}>{preview ? "Hide preview" : "Preview"}</button>}
      {canDownload(source, item) && <button disabled={busy} onClick={() => {
        void run(signal => downloadSourceFile(source, client, item, signal));
      }}>Download</button>}
    </div>
    {!isLink && copies.map(({ route, label, openFolder }) => <CopyFile key={route.destination}
      client={client} path={path} route={route} destination={label} openFolder={openFolder} />)}
    {preview && <div className="preview">
      <pre>{preview.data}</pre>
      {!preview.eof && <p className="muted">Preview is truncated.</p>}
    </div>}
    {error && <p className="error" role="alert">{error}</p>}
    {busy && <p className="muted" role="status">Loading…</p>}
  </aside>;
}
