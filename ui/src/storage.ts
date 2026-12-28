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
  part_size: binary.positive(), direct: z.boolean(), state: z.enum(["open", "finalizing", "completed", "aborted"]),
});
const status = z.object({ upload, received: binary.array(), next_position: binary.nullable() });
const segment = z.object({ file: original, data_base64: z.string(), next_offset: binary.nullable() });
const signedPart = z.object({ url: z.string(), length: binary });
const exported = z.object({ download: z.object({ url: z.string(), share_id: z.string(), expires_at: binary }) });
const counts = z.object({ files: binary });

export type StoredFile = z.infer<typeof original>;
export type Revision = z.infer<typeof revisionPage>["entries"][number];
export type Share = z.infer<typeof exported>["download"];
type TransferNavigator = Navigator & { deviceMemory?: number; connection?: { saveData?: boolean } };

export function bufferedDownloadBudget() {
  const browser = navigator as TransferNavigator;
  return (browser.deviceMemory ?? 1) * 1024 ** 3 / 32;
}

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

function abortableDelay(ms: number, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, Math.min(ms, 2 ** 31 - 1));
    signal.addEventListener("abort", abort, { once: true });
  });
}

function retryDelay(response: Response): number {
  const hint = response.headers.get("Retry-After");
  if (hint !== null) {
    const seconds = Number(hint);
    const ms = Number.isFinite(seconds) ? seconds * 1000 : Date.parse(hint) - Date.now();
    if (Number.isFinite(ms) && ms > 0) return ms;
  }
  return 1000;
}

class TransferWindow {
  private readonly ceiling: number;
  private baseline = 0;
  private started = performance.now();
  private confirmed = 0;
  private samples = 0;
  private pausedUntil = 0;
  limit: number;

  constructor(partSize: number, direct: boolean) {
    const browser = navigator as TransferNavigator;
    const memory = bufferedDownloadBudget();
    const estimate = direct ? partSize : partSize * 8; // Base64 and JSON can hold several copies.
    const processors = browser.connection?.saveData ? 1 : browser.hardwareConcurrency || 2;
    this.ceiling = Math.max(1, Math.min(processors, Math.floor(memory / estimate)));
    this.limit = Math.min(2, this.ceiling);
  }

  private reset() {
    this.started = performance.now();
    this.confirmed = this.samples = 0;
  }

  record(bytes: number, saturated: boolean) {
    if (!saturated || this.pausedUntil > performance.now()) return;
    this.confirmed += bytes;
    if (++this.samples < this.limit) return;
    const rate = this.confirmed / Math.max(1, performance.now() - this.started);
    if (this.baseline && rate < this.baseline * 0.85) {
      this.limit = Math.max(1, this.limit - 1);
      this.baseline = 0;
    } else {
      this.limit = Math.min(this.ceiling, this.limit + (rate > this.baseline * 1.05 ? 1 : 0));
      this.baseline = rate;
    }
    this.reset();
  }

  throttle(ms: number) {
    this.pausedUntil = Math.max(this.pausedUntil, performance.now() + ms);
    this.limit = Math.max(1, Math.floor(this.limit / 2));
    this.baseline = 0;
    this.reset();
  }

  async ready(signal: AbortSignal) {
    while (this.pausedUntil > performance.now()) {
      await abortableDelay(this.pausedUntil - performance.now(), signal);
    }
    signal.throwIfAborted();
  }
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

  async function restore(entry: Revision, current?: StoredFile): Promise<FileItem> {
    const file = current
      ? await call("restore_version", { path: current.path, version_id: entry.id, expected_sha256: current.sha256 })
      : await call("restore_trash", { trash_id: entry.id });
    return asFile(original.parse(file));
  }

  async function* bytes(file: StoredFile, signal?: AbortSignal): AsyncGenerator<Uint8Array<ArrayBuffer>> {
    const hash = sha256.create();
    const unit = 256 * 1024;
    const length = Math.min(
      connection.downloadChunkBytes ?? unit,
      Math.max(unit, Math.floor(bufferedDownloadBudget() / (16 * unit)) * unit),
    );
    const window = new TransferWindow(length, false);
    const controller = new AbortController();
    const abort = () => controller.abort(signal?.reason);
    signal?.addEventListener("abort", abort, { once: true });
    const pending = new Map<number, Promise<Uint8Array<ArrayBuffer> | undefined>>();
    let next = 0;
    let failure: { cause: unknown } | undefined;

    function request(offset: number) {
      return (async () => {
        const part = segment.parse(await call("download_file", {
          path: file.path, expected_sha256: file.sha256, offset, length,
        }, controller.signal));
        if (part.file.sha256 !== file.sha256) throw new Error("The file changed during download");
        const data = Uint8Array.from(atob(part.data_base64), char => char.charCodeAt(0));
        const end = offset + data.length;
        if (data.length !== Math.min(length, file.size - offset)
            || part.next_offset !== (end === file.size ? null : end)) {
          throw new Error("Invalid download offset");
        }
        window.record(data.length, pending.size >= window.limit);
        return data;
      })().catch(cause => {
        if (!failure) failure = { cause };
        controller.abort(cause);
        return undefined;
      });
    }

    try {
      signal?.throwIfAborted();
      for (let offset = 0; offset < Math.max(1, file.size); offset += length) {
        while (pending.size < window.limit && next < Math.max(1, file.size)) {
          controller.signal.throwIfAborted();
          pending.set(next, request(next));
          next += length;
        }
        const data = await pending.get(offset);
        if (!data) throw failure?.cause ?? new Error("Missing file segment");
        pending.delete(offset);
        hash.update(data);
        if (offset + data.length === file.size && bytesToHex(hash.digest()) !== file.sha256) {
          throw new Error("Download failed its integrity check");
        }
        yield data;
      }
    } finally {
      controller.abort();
      await Promise.all(pending.values());
      signal?.removeEventListener("abort", abort);
    }
  }

  async function downloadBlob(file: StoredFile, type = "", signal?: AbortSignal) {
    if (file.size > bufferedDownloadBudget()) throw new Error("Use a streamed or signed download for this file");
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
    options: { resume?: string; direct?: boolean; policy?: string } = {},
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
    const getStatus = async (id: string, position = 0, requestSignal = signal) => status.parse(await call("transfer_status",
      { upload_id: id, position, limit: 100 }, requestSignal));
    let previous = resume ? await getStatus(resume) : undefined;
    const session = previous?.upload ?? upload.parse(await call("prepare_upload", {
      path, size: file.size, sha256: digest, direct: options.direct ?? false, policy: options.policy ?? "create_only",
    }, signal));
    if (session.size !== file.size || session.digest !== digest) throw new Error("Choose the original file to resume this transfer");
    if (session.state === "aborted") throw new Error("This transfer was cancelled");
    progress(session.id, 0);
    if (session.state === "open") {
      const window = new TransferWindow(session.part_size, session.direct);
      const controller = new AbortController();
      const workerSignal = controller.signal;
      const abort = () => controller.abort(signal.reason);
      signal.addEventListener("abort", abort, { once: true });
      const pending = new Set<Promise<void>>();
      let failure: { cause: unknown } | undefined;
      let done = 0;

      async function sendPart(part: Blob, position: number) {
        if (!session.direct) {
          const raw = new Uint8Array(await part.arrayBuffer());
          let data = "";
          for (let i = 0; i < raw.length; i += 32 * 1024) {
            data += String.fromCharCode(...raw.subarray(i, i + 32 * 1024));
          }
          await call("upload_part", { upload_id: session.id, position, data_base64: btoa(data) }, workerSignal);
          return;
        }
        for (let attempt = 0; ; attempt++) {
          await window.ready(workerSignal);
          const put = signedPart.parse(await call("sign_upload_part", { upload_id: session.id, position }, workerSignal));
          if (new URL(put.url).protocol !== "https:" || put.length !== part.size) throw new Error("Invalid signed upload part");
          const response = await fetch(put.url, {
            method: "PUT", body: part, signal: workerSignal, credentials: "omit", redirect: "error",
          });
          if (response.ok) return;
          if (attempt > 0 || ![408, 429, 500, 502, 503, 504].includes(response.status)) {
            throw new Error("The storage provider rejected the upload part");
          }
          window.throttle(retryDelay(response));
          await response.body?.cancel();
        }
      }

      try {
        signal.throwIfAborted();
        for (let offset = 0, pos = 0; offset < file.size; offset += session.part_size, pos++) {
          while (pending.size >= window.limit) await Promise.race(pending);
          await window.ready(workerSignal);
          if (previous?.next_position === pos) previous = await getStatus(session.id, pos, workerSignal);
          const part = file.slice(offset, offset + session.part_size);
          if (previous?.received.includes(pos)) {
            done += part.size;
            progress(session.id, done);
            continue;
          }
          const work = sendPart(part, pos).then(() => {
            workerSignal.throwIfAborted();
            window.record(part.size, pending.size >= window.limit);
            done += part.size;
            progress(session.id, done);
          }).catch(cause => {
            if (!failure) failure = { cause };
            controller.abort(cause);
          }).finally(() => pending.delete(work));
          pending.add(work);
        }
        await Promise.all(pending);
        workerSignal.throwIfAborted();
      } catch (problem) {
        controller.abort(problem);
        await Promise.all(pending);
        throw failure ? failure.cause : problem;
      } finally {
        signal.removeEventListener("abort", abort);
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
