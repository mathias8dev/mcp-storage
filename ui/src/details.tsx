import { formatFileSize } from "@marimo-team/react-finder";
import { useEffect, useState } from "react";
import { bufferedDownloadBudget, type Revision, type Share, type StorageClient, type StoredFile } from "./storage";

export function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : "The storage operation failed";
}

type SavePicker = (options: { suggestedName: string }) => Promise<{
  createWritable(): Promise<{ write(data: Uint8Array): Promise<void>; close(): Promise<void>; abort(): Promise<void> }>;
}>;

const previews: Record<string, string> = {
  png: "image/png", jpg: "image/jpeg", jpeg: "image/jpeg", webp: "image/webp",
  gif: "image/gif", avif: "image/avif",
  mp3: "audio/mpeg", wav: "audio/wav", ogg: "audio/ogg", m4a: "audio/mp4",
  mp4: "video/mp4", webm: "video/webm",
  txt: "text/plain", md: "text/plain", json: "text/plain", csv: "text/plain", log: "text/plain",
};

function saveBlob(blob: Blob, name: string) {
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  document.body.append(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 5000);
}

export async function downloadFile(client: StorageClient, file: StoredFile, name: string) {
  if (file.size <= bufferedDownloadBudget()) {
    saveBlob(await client.downloadBlob(file), name);
    return;
  }
  const picker = (window as Window & { showSaveFilePicker?: SavePicker }).showSaveFilePicker;
  if (picker && window.parent === window) {
    const handle = await picker({ suggestedName: name });
    const output = await handle.createWritable();
    try {
      for await (const chunk of client.bytes(file)) await output.write(chunk);
      await output.close();
    } catch (error) {
      await output.abort();
      throw error;
    }
    return;
  }
  throw new Error("Use a signed link to download this file, or open the manager in a browser with streamed downloads");
}

export function Revisions({ client, file, restoreFile, disabled = false }: {
  client: StorageClient;
  file?: StoredFile;
  restoreFile: (entry: Revision) => Promise<void>;
  disabled?: boolean;
}) {
  const path = file?.path ?? null;
  const [entries, setEntries] = useState<Revision[]>([]);
  const [cursor, setCursor] = useState<string | null>(null);
  const [pending, setPending] = useState(true);
  const [error, setError] = useState("");
  const [generation, setGeneration] = useState(0);
  const [confirm, setConfirm] = useState<Revision>();

  useEffect(() => {
    const controller = new AbortController();
    client.revisions(path, undefined, controller.signal).then(result => {
      if (controller.signal.aborted) return;
      setEntries(result.entries);
      setCursor(result.next_cursor);
      setError("");
    }, error => {
      if (!controller.signal.aborted) setError(errorMessage(error));
    }).finally(() => {
      if (!controller.signal.aborted) setPending(false);
    });
    return () => controller.abort();
  }, [client, path, generation]);

  async function more() {
    if (!cursor) return;
    setPending(true);
    try {
      const result = await client.revisions(path, cursor);
      setEntries(previous => [...previous, ...result.entries]);
      setCursor(result.next_cursor);
    } catch (error) {
      setError(errorMessage(error));
    } finally {
      setPending(false);
    }
  }

  async function restore() {
    if (!confirm) return;
    setPending(true);
    setError("");
    try {
      await restoreFile(confirm);
      setConfirm(undefined);
      setGeneration(n => n + 1);
    } catch (error) {
      setError(errorMessage(error));
      setPending(false);
    }
  }

  return <section className="revisions" aria-label={file ? "Version history" : "Trash contents"}>
    {file && <h3>Version history</h3>}
    {error && <p className="error" role="alert">{error}</p>}
    {pending && !entries.length && <p className="muted" role="status">Loading…</p>}
    {!pending && !error && !entries.length && <p className="muted">{file ? "No previous versions" : "Trash is empty"}</p>}
    {entries.map(entry => <div className="revision" key={entry.id}>
      <div className="ellipsis">
        <strong>{file ? new Date(entry.created_ns / 1e6).toLocaleString() : entry.file.path}</strong>
        <span className="muted">{formatFileSize(entry.file.size)}</span>
      </div>
      {client.has(file ? "restore_version" : "restore_trash") &&
        <button disabled={pending || disabled} onClick={() => setConfirm(entry)}>Restore</button>}
    </div>)}
    {cursor && <button className="more" onClick={more} disabled={pending}>Load more</button>}
    {confirm && <Confirm label="Restore file" pending={pending || disabled} cancel={() => setConfirm(undefined)} confirm={restore}>
      {file ? "The current file will be kept as a previous version." : confirm.file.path}
    </Confirm>}
  </section>;
}

export function Confirm({ label, pending, cancel, confirm, children }: {
  label: string;
  pending: boolean;
  cancel: () => void;
  confirm: () => void;
  children: React.ReactNode;
}) {
  return <div className="confirm" role="group" aria-label={label}>
    <strong>{label}</strong>
    <div>{children}</div>
    <div className="actions">
      <button autoFocus disabled={pending} onClick={cancel}>Cancel</button>
      <button className="primary" disabled={pending} onClick={confirm}>Confirm</button>
    </div>
  </div>;
}

export function Details({ file, name, client, close, restoreFile, restoring, history, setHistory }: {
  file: StoredFile;
  name: string;
  client: StorageClient;
  close: () => void;
  restoreFile: (entry: Revision) => Promise<void>;
  restoring: boolean;
  history: boolean;
  setHistory: (open: boolean) => void;
}) {
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [preview, setPreview] = useState<{ type: string; url: string; text?: string }>();
  const [share, setShare] = useState<Share>();
  const type = previews[name.split(".").at(-1)?.toLowerCase() ?? ""];
  const previewSize = type === "text/plain" ? 256 * 1024 : 12 * 1024 * 1024;
  const canPreview = client.has("download_file") && Boolean(type) && file.size <= Math.min(previewSize, bufferedDownloadBudget());
  const disabled = busy || restoring;

  useEffect(() => {
    if (preview?.url) return () => URL.revokeObjectURL(preview.url);
  }, [preview]);

  async function run(task: () => Promise<void>) {
    setBusy(true);
    setError("");
    try {
      await task();
    } catch (error) {
      if (!(error instanceof DOMException && error.name === "AbortError")) setError(errorMessage(error));
    } finally {
      setBusy(false);
    }
  }

  async function openPreview() {
    if (preview) { setPreview(undefined); return; }
    if (type === "text/plain") {
      setPreview({ type, url: "", text: await client.text(file) });
    } else {
      const blob = await client.downloadBlob(file, type);
      setPreview({ type, url: URL.createObjectURL(blob) });
    }
  }

  return <aside className="details" aria-label="File details">
    <div className="panel-title"><span>Details</span><button aria-label="Close details" onClick={close}>×</button></div>
    <h2 className="detail-name">{name}</h2>
    <div className="muted detail-path">{file.path}</div>
    {preview && <div className="preview">
      {preview.type.startsWith("image/") && <img src={preview.url} alt={name} />}
      {preview.type.startsWith("audio/") && <audio src={preview.url} controls />}
      {preview.type.startsWith("video/") && <video src={preview.url} controls />}
      {preview.type === "text/plain" && <pre>{preview.text}</pre>}
    </div>}
    <dl className="properties">
      <dt>Location</dt><dd>{file.remote ? "Cloud" : "Local"}</dd>
      <dt>Original size</dt><dd>{formatFileSize(file.size)}</dd>
      <dt>Stored size</dt><dd>{formatFileSize(file.stored_size)}</dd>
      <dt>Encoding</dt><dd>{file.codec.toUpperCase()}</dd>
      {Object.entries(file.metadata).map(([label, value]) => <div className="metadata" key={label}>
        <dt>{label}</dt><dd>{value}</dd>
      </div>)}
    </dl>
    <div className="actions detail-actions">
      {client.has("download_file") && <button disabled={disabled} onClick={() => run(() => downloadFile(client, file, name))}>Download</button>}
      {canPreview && <button disabled={disabled} onClick={() => run(openPreview)}>{preview ? "Hide preview" : "Preview"}</button>}
      {client.has("export_file") && !share && <button disabled={disabled} onClick={() => run(async () => setShare(await client.makeShare(file)))}>Create link</button>}
      {client.has("list_versions") && <button disabled={restoring} aria-expanded={history} onClick={() => setHistory(!history)}>Versions</button>}
    </div>
    {share && <div className="share">
      <label htmlFor="file-link">Link expires {new Date(share.expires_at * 1000).toLocaleTimeString()}</label>
      <input id="file-link" readOnly value={share.url} onFocus={event => event.currentTarget.select()} />
      <div className="actions">
        <button disabled={disabled} onClick={() => run(() => client.openLink(share.url))}>Open link</button>
        {client.has("revoke_share") && <button disabled={disabled} onClick={() => run(async () => {
          await client.revoke(share.share_id);
          setShare(undefined);
        })}>Revoke</button>}
      </div>
    </div>}
    {busy && <p className="muted" role="status">Working…</p>}
    {error && <p className="error" role="alert">{error}</p>}
    {history && <Revisions key={file.sha256} client={client} file={file} restoreFile={restoreFile} disabled={disabled} />}
  </aside>;
}
