import { basename, FinderError, type FileItem, type FileSystemAdapter, type RequestOptions } from "@marimo-team/react-finder";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import { z } from "zod";
import type { Connection } from "./connection";

const binary = z.number().int().nonnegative();
const original = z.object({
  path: z.string(), sha256: z.string().regex(/^[0-9a-f]{64}$/), size: binary,
  stored_size: binary, remote: z.boolean(), codec: z.string(), metadata: z.record(z.string(), z.string()),
});
const page = z.object({ files: original.array(), directories: z.string().array(), next_cursor: z.string().nullable() });
const revisionPage = z.object({
  entries: z.array(z.object({ id: z.string(), created_ns: z.number(), file: original })),
  next_cursor: z.string().nullable(),
});
const upload = z.object({
  id: z.string(), path: z.string(), size: binary, digest: z.string(),
  part_size: binary.positive(), direct: z.boolean(), state: z.enum(["open", "completed", "aborted"]),
});
const status = z.object({ upload, received: binary.array(), next_position: binary.nullable() });
const segment = z.object({ file: original, data_base64: z.string(), next_offset: binary.nullable() });
const signedPart = z.object({ url: z.string(), length: binary });
const exported = z.object({ download: z.object({ url: z.string(), share_id: z.string(), expires_at: binary }) });
const counts = z.object({ files: binary });

export type StoredFile = z.infer<typeof original>;
export type Revision = z.infer<typeof revisionPage>["entries"][number];
export type Share = z.infer<typeof exported>["download"];
export const BUFFERED_DOWNLOAD_LIMIT = 32 * 1024 * 1024;

function toLogical(path: string) {
  return path.startsWith("/") ? path.slice(1) : path;
}

function asFile(file: StoredFile): FileItem {
  return { path: "/" + file.path, name: basename("/" + file.path), kind: "file", size: file.size, meta: file };
}

function asDirectory(path: string): FileItem {
  const full = "/" + path;
  return { path: full, name: basename(full), kind: "directory" };
}

export function storedFile(item: FileItem) {
  return original.parse(item.meta);
}

export function createStorageClient(connection: Connection) {
  const has = (action: string) => connection.actions.has(action);
  const call = connection.call;
  const knownKinds = new Map<string, FileItem["kind"]>();
  const signalOf = (opts?: RequestOptions) => opts?.signal;

  async function list(path: string, cursor?: string, search?: string, signal?: AbortSignal) {
    const data = page.parse(await call("list_files", {
      directory: toLogical(path), cursor, search, limit: 100,
    }, signal));
    const items = [...data.directories.map(asDirectory), ...data.files.map(asFile)];
    for (const item of items) knownKinds.set(item.path, item.kind);
    return { items, cursor: data.next_cursor ?? undefined };
  }

  function kind(path: string) {
    const value = knownKinds.get(path);
    if (!value) throw new FinderError("not_found", "Refresh the containing folder before trying again");
    return value;
  }

  async function relocate(from: string, to: string, operation: "move" | "copy", signal?: AbortSignal) {
    const path = toLogical(from);
    const destination = toLogical(to);
    if (kind(from) === "directory") {
      await call(operation + "_directory", { path, destination }, signal);
      knownKinds.set(to, "directory");
      return asDirectory(destination);
    }
    const action = operation === "move" ? "rename_file" : "copy_file";
    const file = asFile(original.parse(await call(action, { path, destination }, signal)));
    knownKinds.set(file.path, "file");
    return file;
  }

  const adapter: FileSystemAdapter = {
    list: (path, opts) => list(path, opts?.cursor, undefined, opts?.signal),
  };
  if (has("create_directory")) {
    adapter.createDirectory = async (path, opts) => {
      await call("create_directory", { path: toLogical(path) }, signalOf(opts));
      knownKinds.set(path, "directory");
      return asDirectory(toLogical(path));
    };
  }
  if (has("rename_file") || has("move_directory")) {
    adapter.move = (from, to, opts) => relocate(from, to, "move", signalOf(opts));
  }
  if (has("copy_file") || has("copy_directory")) {
    adapter.copy = (from, to, opts) => relocate(from, to, "copy", signalOf(opts));
  }
  // The explorer confirms trash operations itself and supplies the selected file digest.
  // Leave the generic delete shortcut unbound.
  async function trash(item: FileItem) {
    const path = toLogical(item.path);
    if (item.kind === "directory") {
      const current = counts.parse(await call("directory_size", { directory: path }));
      await call("delete_directory", { path, expected_files: current.files });
    } else {
      await call("trash_file", { path, expected_sha256: storedFile(item).sha256 });
    }
  }

  async function revisions(path: string | null, cursor?: string, signal?: AbortSignal) {
    return revisionPage.parse(await call(path ? "list_versions" : "list_trash", {
      ...(path ? { path: toLogical(path) } : {}), cursor, limit: 40,
    }, signal));
  }

  async function restore(entry: Revision, current?: StoredFile) {
    if (current) {
      await call("restore_version", { path: current.path, version_id: entry.id, expected_sha256: current.sha256 });
    } else {
      await call("restore_trash", { trash_id: entry.id });
    }
  }

  async function* bytes(file: StoredFile, signal?: AbortSignal): AsyncGenerator<Uint8Array<ArrayBuffer>> {
    const hash = sha256.create();
    let offset = 0;
    for (;;) {
      const part = segment.parse(await call("download_file", {
        path: file.path, expected_sha256: file.sha256, offset, length: 256 * 1024,
      }, signal));
      if (part.file.sha256 !== file.sha256) throw new Error("The file changed during download");
      const data = Uint8Array.from(atob(part.data_base64), (char) => char.charCodeAt(0));
      offset += data.length;
      hash.update(data);
      if (part.next_offset === null) {
        if (offset !== file.size || bytesToHex(hash.digest()) !== file.sha256) {
          throw new Error("Download failed its integrity check");
        }
        yield data;
        return;
      }
      if (!data.length || part.next_offset !== offset || offset >= file.size) {
        throw new Error("Invalid download offset");
      }
      yield data;
    }
  }

  async function downloadBlob(file: StoredFile, type = "", signal?: AbortSignal) {
    if (file.size > BUFFERED_DOWNLOAD_LIMIT) throw new Error("Use a streamed or signed download for this file");
    const chunks: BlobPart[] = [];
    for await (const chunk of bytes(file, signal)) chunks.push(chunk);
    return new Blob(chunks, { type });
  }

  type UploadProgress = { id: string; done: number; total: number };

  async function send(
    file: File,
    directory: string,
    report: (progress: UploadProgress) => void,
    signal: AbortSignal,
    options: { resume?: string; direct?: boolean } = {},
  ) {
    const hash = sha256.create();
    for (let offset = 0; offset < file.size; offset += 1024 * 1024) {
      signal.throwIfAborted();
      hash.update(new Uint8Array(await file.slice(offset, offset + 1024 * 1024).arrayBuffer()));
    }
    const digest = bytesToHex(hash.digest());
    const path = [toLogical(directory), file.name].filter(Boolean).join("/");
    const progress = (id: string, done: number) => report({ id, done, total: file.size });
    const resume = options.resume;
    const getStatus = async (id: string, position = 0) => status.parse(await call("transfer_status",
      { upload_id: id, position, limit: 100 }, signal));
    let previous = resume ? await getStatus(resume) : undefined;
    const session = previous?.upload ?? upload.parse(await call("prepare_upload", {
      path, size: file.size, sha256: digest, direct: options.direct ?? false,
    }, signal));
    if (session.size !== file.size || session.digest !== digest) throw new Error("Choose the original file to resume this transfer");
    if (session.state === "aborted") throw new Error("This transfer was cancelled");
    progress(session.id, 0);
    if (session.state === "open") {
      for (let offset = 0, pos = 0; offset < file.size; offset += session.part_size, pos++) {
        signal.throwIfAborted();
        const part = file.slice(offset, offset + session.part_size);
        if (!previous?.received.includes(pos)) {
          if (session.direct) {
            const put = signedPart.parse(await call("sign_upload_part", { upload_id: session.id, position: pos }, signal));
            if (new URL(put.url).protocol !== "https:" || put.length !== part.size) throw new Error("Invalid signed upload part");
            const response = await fetch(put.url, { method: "PUT", body: part, signal, credentials: "omit", redirect: "error" });
            if (!response.ok) throw new Error("The storage provider rejected the upload part");
          } else {
            const raw = new Uint8Array(await part.arrayBuffer());
            const data = Array.from(raw, (byte) => String.fromCharCode(byte)).join("");
            await call("upload_part", { upload_id: session.id, position: pos, data_base64: btoa(data) }, signal);
          }
        }
        progress(session.id, Math.min(file.size, offset + part.size));
        if (previous?.next_position === pos + 1) previous = await getStatus(session.id, pos + 1);
      }
    }
    return original.parse(await call("complete_upload", { upload_id: session.id }, signal));
  }

  return {
    adapter, has, list, trash, revisions, restore, bytes, send, downloadBlob,
    openLink: connection.openLink,
    async makeShare(file: StoredFile) {
      const result = exported.parse(await call("export_file", { path: file.path, expected_sha256: file.sha256, seconds: 900 }));
      if (new URL(result.download.url).protocol !== "https:") throw new Error("Invalid file link");
      return result.download;
    },
    async revoke(shareId: string) { await call("revoke_share", { share_id: shareId }); },
    async abort(uploadId: string) { await call("abort_upload", { upload_id: uploadId }); },
    async text(file: StoredFile, signal?: AbortSignal) {
      const blob = await downloadBlob(file, "text/plain", signal);
      return new TextDecoder("utf-8", { fatal: true }).decode(await blob.arrayBuffer());
    },
  };
}

export type StorageClient = ReturnType<typeof createStorageClient>;
