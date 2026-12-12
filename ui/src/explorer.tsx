import {
  Finder, dirname, formatFileSize, selectSelectedItems, useFinder, useFinderStore, type FileItem,
} from "@marimo-team/react-finder";
import { Size } from "react-stately/useVirtualizerState";
import { useEffect, useRef, useState, type FormEvent, type KeyboardEvent, type RefObject } from "react";
import { Confirm, Details, Revisions, downloadFile, errorMessage } from "./details";
import { match, shortcutLabel, ShortcutHelp, type ShortcutId } from "./shortcuts";
import { storedFile, type StorageClient } from "./storage";

type UploadProgress = { id: string; done: number; total: number };

function TransferQueue({ client, dir, refresh, bindDrop, input }: {
  client: StorageClient;
  dir: string;
  refresh: () => void;
  bindDrop: (handler: ((files: File[]) => void) | null) => void;
  input: RefObject<HTMLInputElement | null>;
}) {
  const controller = useRef<AbortController | null>(null);
  const [resume, setResume] = useState("");
  const [showResume, setShowResume] = useState(false);
  const [direct, setDirect] = useState(false);
  const [running, setRunning] = useState(false);
  const [job, setJob] = useState<{ name: string; message: string; progress?: UploadProgress }>();
  const [error, setError] = useState("");

  async function send(files: File[]) {
    if (!files.length || controller.current) return;
    if (resume && files.length !== 1) { setError("Choose one file to resume a transfer"); return; }
    const task = new AbortController();
    controller.current = task;
    setRunning(true);
    setError("");
    let completed = 0;
    try {
      for (const file of files) {
        setJob({ name: file.name, message: "Checking file…" });
        const saved = await client.send(file, dir, progress => setJob({ name: file.name, message: "Uploading", progress }),
          task.signal, { resume: resume || undefined, direct });
        completed++;
        refresh();
        setJob({ name: saved.path, message: completed > 1 ? completed + " files uploaded" : "Upload complete" });
      }
      setResume("");
      setShowResume(false);
    } catch (problem) {
      setError(task.signal.aborted ? "Upload paused. Choose the original file to resume." : errorMessage(problem));
    } finally {
      controller.current = null;
      setRunning(false);
    }
  }

  useEffect(() => {
    bindDrop(files => { void send(files); });
    return () => bindDrop(null);
  });

  async function abortUpload() {
    const id = job?.progress?.id || resume;
    if (!id) return;
    setRunning(true);
    setError("");
    try {
      await client.abort(id);
      setJob(undefined);
      setResume("");
      setShowResume(false);
    } catch (error) {
      setError(errorMessage(error));
    } finally {
      setRunning(false);
    }
  }

  return <section className="upload" aria-label="File transfers">
    <div className="actions">
      <input ref={input} hidden type="file" aria-label="Select files to upload" multiple={!resume} onChange={event => {
        const files = Array.from(event.currentTarget.files ?? []);
        event.currentTarget.value = "";
        void send(files);
      }} />
      <button className="primary" disabled={running} onClick={() => input.current?.click()}>{resume ? "Choose original" : "Upload"}</button>
      {client.has("transfer_status") && <button className="text-button" disabled={running} aria-expanded={showResume} onClick={() => {
        setResume(showResume ? "" : job?.progress?.id ?? "");
        setShowResume(!showResume);
      }}>Resume</button>}
      {client.has("sign_upload_part") && !resume && <label className="check"><input type="checkbox" checked={direct} disabled={running} onChange={e => setDirect(e.currentTarget.checked)} /> Direct to cloud</label>}
    </div>
    {showResume && <label className="field resume">Upload ID<input value={resume} placeholder="Paste an upload ID" onChange={e => setResume(e.currentTarget.value.trim())} disabled={running} /></label>}
    {job && <div className="transfer-card" role="status">
      <strong className="ellipsis">{job.name}</strong>
      <span className="muted">{error ? "Transfer interrupted" : job.message}</span>
      {job.progress && <progress aria-label="Upload progress" value={job.progress.done} max={Math.max(1, job.progress.total)} />}
      {job.progress && !running && !showResume && <label className="field">Upload ID<input readOnly value={job.progress.id} onFocus={e => e.currentTarget.select()} /></label>}
      <div className="actions">
        {running && <button onClick={() => controller.current?.abort()}>Pause</button>}
        {!running && job.progress && client.has("abort_upload") && <button onClick={abortUpload}>Cancel upload</button>}
      </div>
    </div>}
    {error && <p className="error" role="alert">{error}</p>}
  </section>;
}

type SearchPage = { items: FileItem[]; cursor?: string };

function Search({ client, dir, query, open }: {
  client: StorageClient; dir: string; query: string; open: (item: FileItem) => void;
}) {
  const [page, setPage] = useState<SearchPage>();
  const [pending, setPending] = useState(true);
  const [error, setError] = useState("");
  const controller = useRef(new AbortController());

  async function load(cursor?: string) {
    setPending(true);
    setError("");
    const signal = controller.current.signal;
    try {
      const result = await client.list(dir, cursor, query, signal);
      if (!signal.aborted) setPage(previous => ({
        items: cursor ? [...(previous?.items ?? []), ...result.items] : result.items,
        cursor: result.cursor,
      }));
    } catch (error) {
      if (!signal.aborted) setError(errorMessage(error));
    } finally {
      if (!signal.aborted) setPending(false);
    }
  }

  useEffect(() => {
    const timer = setTimeout(() => { void load(); }, 230);
    const request = controller.current;
    return () => { clearTimeout(timer); request.abort(); };
  }, [client, dir, query]);

  return <section aria-label="Search results" className="search-results">
    {pending && !page && <p className="muted" role="status">Searching…</p>}
    {error && <p className="error" role="alert">{error}</p>}
    {page?.items.map(item => <button key={item.path} className="search-result" onClick={() => open(item)}>
      <FileIcon item={item} />
      <span className="row-name"><strong>{item.name}</strong><small>{item.path}</small></span>
      <span>{formatFileSize(item.size)}</span>
    </button>)}
    {!pending && !error && !page?.items.length && <p className="muted">No matching files</p>}
    {page?.cursor && <button className="more" onClick={() => load(page.cursor)} disabled={pending}>More matches</button>}
  </section>;
}

function FileIcon({ item }: { item: FileItem }) {
  const ext = item.name.includes(".") ? item.name.split(".").at(-1)?.slice(0, 4) : undefined;
  return <span aria-hidden="true" className={item.kind === "directory" ? "folder-icon" : "file-icon"}>{item.kind === "file" && ext?.toUpperCase()}</span>;
}

function Browser({ client, error, setError }: {
  client: StorageClient; error: string; setError: (value: string) => void;
}) {
  const store = useFinderStore();
  const path = useFinder(state => state.currentPath);
  const selected = useFinder(selectSelectedItems);
  const [view, setView] = useState<"files" | "trash">("files");
  const [layout, setLayout] = useState<"stack" | "grid">("stack");
  const [query, setQuery] = useState("");
  const [opened, setOpened] = useState<FileItem>();
  const [historyPath, setHistoryPath] = useState<string>();
  const [help, setHelp] = useState(false);
  const [newFolder, setNewFolder] = useState(false);
  const [confirmation, setConfirmation] = useState<FileItem[]>();
  const [busy, setBusy] = useState(false);
  const [report, setReport] = useState("");
  const search = useRef<HTMLInputElement>(null);
  const uploadInput = useRef<HTMLInputElement>(null);
  const drop = useRef<((files: File[]) => void) | null>(null);
  const canUpload = ["prepare_upload", "upload_part", "complete_upload"].every(client.has);
  const canTrash = (item: FileItem) => item.kind === "file"
    ? client.has("trash_file") : client.has("directory_size") && client.has("delete_directory");
  const detail = query.trim()
    ? opened
    : selected.length === 1 && selected[0].kind === "file" ? selected[0] : undefined;

  const clipboard = useFinder(state => state.clipboard);
  const browsing = view === "files" && !query.trim();
  const canRelocate = (item: FileItem, operation: "copy" | "cut") =>
    client.has(item.kind === "directory"
      ? operation === "copy" ? "copy_directory" : "move_directory"
      : operation === "copy" ? "copy_file" : "rename_file");

  function refresh() {
    store.getState().invalidate([store.getState().currentPath]);
  }

  function show(next: "files" | "trash") {
    setView(next);
    setQuery("");
    setOpened(undefined);
    setHistoryPath(undefined);
    setError("");
    setReport("");
    refresh();
  }

  async function createFolder(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const name = new FormData(event.currentTarget).get("folder") as string;
    setBusy(true);
    setError("");
    try {
      await store.getState().createDirectory({ name, parent: path });
      setNewFolder(false);
    } catch (error) {
      setError(errorMessage(error));
    } finally {
      setBusy(false);
    }
  }

  async function trash() {
    if (!confirmation) return;
    setBusy(true);
    setError("");
    let count = 0;
    try {
      for (const item of confirmation) {
        await client.trash(item);
        count++;
      }
      setReport(count === 1 ? "Moved to trash" : count + " items moved to trash");
    } catch (error) {
      setError((count ? count + " items moved to trash. " : "") + errorMessage(error));
    } finally {
      setBusy(false);
      setConfirmation(undefined);
      setOpened(undefined);
      store.getState().clearSelection();
      refresh();
    }
  }

  function closeDetails() {
    setOpened(undefined);
    setHistoryPath(undefined);
    store.getState().clearSelection();
  }

  function showDetails(item: FileItem, history = false) {
    store.getState().setSelection([item.path]);
    setHistoryPath(history ? item.path : undefined);
  }

  function startRename(item: FileItem) {
    store.getState().setSelection([item.path]);
    store.getState().startEditing(item.path);
  }

  function putOnClipboard(items: FileItem[], operation: "copy" | "cut") {
    const paths = items.map(item => item.path);
    if (operation === "copy") store.getState().copyToClipboard(paths);
    else store.getState().cutToClipboard(paths);
    setError("");
    setReport(items.length + (operation === "copy" ? " ready to copy" : " ready to move"));
  }

  async function paste(destination = path) {
    setError("");
    setReport("");
    try {
      const result = await store.getState().paste(destination);
      if (result.ok.length) {
        setReport(result.ok.length === 1 ? "Pasted 1 item" : "Pasted " + result.ok.length + " items");
      }
    } catch (error) {
      setError(errorMessage(error));
    }
  }

  async function downloadSelected(item: FileItem) {
    setError("");
    try {
      await downloadFile(client, storedFile(item), item.name);
    } catch (error) {
      if (!(error instanceof DOMException && error.name === "AbortError")) setError(errorMessage(error));
    }
  }

  function selectedActions(items: FileItem[]) {
    const one = items.length === 1 ? items[0] : undefined;
    const every = (allowed: (item: FileItem) => boolean) => items.length > 0 && items.every(allowed);
    return {
      rename: one && canRelocate(one, "cut") ? () => startRename(one) : undefined,
      copy: every(item => canRelocate(item, "copy")) ? () => putOnClipboard(items, "copy") : undefined,
      cut: every(item => canRelocate(item, "cut")) ? () => putOnClipboard(items, "cut") : undefined,
      trash: every(canTrash) ? () => setConfirmation(items) : undefined,
    };
  }

  function pasteAction(destination: string) {
    if (!clipboard?.paths.length) return undefined;
    if (clipboard.paths.some(source => destination === source || destination.startsWith(source + "/"))) {
      return undefined;
    }
    if (clipboard.mode === "cut" && clipboard.paths.every(source => dirname(source) === destination)) {
      return undefined;
    }
    return () => { void paste(destination); };
  }

  function handleShortcut(event: KeyboardEvent<HTMLDivElement>) {
    if (!(event.target instanceof HTMLElement)) return;
    const target = event.target;
    if (target.closest("[role=menu], [role=dialog]")) return;
    if (target.closest("input, textarea, select, [contenteditable]:not([contenteditable=false])")) {
      // Finder otherwise opens its item menu before checking for an editable target.
      if (match(event.nativeEvent, "context")) event.stopPropagation();
      return;
    }
    if (event.defaultPrevented || event.repeat || event.nativeEvent.isComposing || help) return;
    if (match(event.nativeEvent, "context")) {
      if (!target.closest(".listing")) event.stopPropagation();
      return;
    }
    const find = view === "files" ? () => search.current?.focus() : undefined;
    const cancel = () => {
      if (confirmation) setConfirmation(undefined);
      else if (newFolder) setNewFolder(false);
      else if (query) setQuery("");
      else closeDetails();
    };
    const available: Partial<Record<ShortcutId, () => void>> = {
      search: find,
      help: () => setHelp(true),
      escape: busy ? undefined : cancel,
    };
    if (browsing && !busy && !confirmation && !newFolder) {
      Object.assign(available, selectedActions(selected), {
        paste: pasteAction(path),
        selectAll: target.closest(".listing") ? () => store.getState().selectAll() : undefined,
        newFolder: client.has("create_directory") ? () => setNewFolder(true) : undefined,
        refresh,
        up: path !== "/" ? () => { void store.getState().navigate(dirname(path)); } : undefined,
      });
    }
    for (const id of Object.keys(available) as ShortcutId[]) {
      const action = available[id];
      if (!action || !match(event.nativeEvent, id)) continue;
      event.preventDefault();
      event.stopPropagation();
      action();
      return;
    }
  }

  const selection = selectedActions(selected);
  return <div
    className="shell"
    onKeyDownCapture={handleShortcut}
    onContextMenu={event => {
      if (!(event.target instanceof HTMLElement) || !event.target.closest(".listing") || busy || confirmation) {
        event.stopPropagation();
      }
    }}
  >
    <header className="masthead">
      <span className="brand-icon" aria-hidden="true"><i /><i /><i /></span>
      <h1>File Manager</h1>
      {view === "files" && <label className="search">
        <span aria-hidden="true">⌕</span>
        <input ref={search} type="search" aria-label="Search files" placeholder="Search files…" maxLength={256} value={query} onChange={e => {
          setQuery(e.currentTarget.value);
          setOpened(undefined);
        }} />
        {query && <button aria-label="Clear search" onClick={() => setQuery("")}>×</button>}
      </label>}
      <button className="shortcut-help" type="button" aria-label="Keyboard shortcuts" onClick={() => setHelp(true)}>?</button>
    </header>
    <div className="workspace">
      <nav className="rail" aria-label="Storage views">
        <button aria-current={view === "files" ? "page" : undefined} onClick={() => show("files")}><span aria-hidden="true">▤</span> Files</button>
        {client.has("list_trash") && <button aria-current={view === "trash" ? "page" : undefined} onClick={() => show("trash")}><span aria-hidden="true">⌫</span> Trash</button>}
      </nav>
      <main className="main">
        {view === "trash" ? <>
          <div className="main-title"><h2>Trash</h2></div>
          <Revisions client={client} onRestore={refresh} />
        </> : <>
          <div className="main-title">
            <Finder.Breadcrumbs aria-label="Current folder">{crumb =>
              <Finder.Breadcrumb crumb={crumb}><button className="crumb" onClick={() => {
                setQuery("");
                setOpened(undefined);
                void store.getState().navigate(crumb.path);
              }}>{crumb.isRoot ? "Files" : crumb.name}</button></Finder.Breadcrumb>}
            </Finder.Breadcrumbs>
            <div className="actions">
              {client.has("create_directory") && <button onClick={() => setNewFolder(!newFolder)} aria-expanded={newFolder}>New folder</button>}
              <button onClick={() => setLayout(layout === "stack" ? "grid" : "stack")} aria-label={layout === "stack" ? "Grid view" : "List view"}>
                {layout === "stack" ? "▦" : "☰"}
              </button>
            </div>
          </div>
          {canUpload && <TransferQueue client={client} dir={path} refresh={refresh} input={uploadInput} bindDrop={handler => { drop.current = handler; }} />}
          {newFolder && <form className="inline-form" onSubmit={createFolder}>
            <label className="field">Folder name<input name="folder" required autoFocus maxLength={200} disabled={busy} /></label>
            <button type="submit" className="primary" disabled={busy}>Create</button>
            <button type="button" onClick={() => setNewFolder(false)}>Cancel</button>
          </form>}
          <div className="selection-bar" aria-label="File actions">
            <Finder.Button action="back" aria-label="Back">←</Finder.Button>
            <Finder.Button action="up" aria-label="Parent folder">↑</Finder.Button>
            <Finder.Button action="refresh" aria-label="Refresh folder">↻</Finder.Button>
            {selected.length > 0 && !query.trim() && <>
              <span className="muted">{selected.length} selected</span>
              {selection.rename && <button onClick={selection.rename}>Rename</button>}
              {selection.copy && <button onClick={selection.copy}>Copy</button>}
              {selection.cut && <button onClick={selection.cut}>Cut</button>}
              {selection.trash && <button onClick={selection.trash}>Move to trash</button>}
            </>}
            {browsing && pasteAction(path) && <button onClick={pasteAction(path)}>Paste here</button>}
          </div>
          {report && <p className="status" role="status">{report}</p>}
          {error && <p className="error" role="alert">{error}</p>}
          {confirmation && <Confirm label="Move selection to trash" pending={busy} cancel={() => setConfirmation(undefined)} confirm={trash}>
            {confirmation.length} selected {confirmation.length === 1 ? "item" : "items"}. Files inside selected folders will also be moved to trash.
          </Confirm>}
          {query.trim() ? <Search key={path + "\0" + query.trim()} client={client} dir={path} query={query.trim()} open={setOpened} /> :
            <div className="listing" data-path="" onDragOver={e => {
              if (drop.current && e.dataTransfer.types.includes("Files")) e.preventDefault();
            }} onDrop={e => {
              if (!drop.current || !e.dataTransfer.files.length) return;
              e.preventDefault();
              drop.current(Array.from(e.dataTransfer.files));
            }}>
              {layout === "stack" && <div className="columns" aria-hidden="true"><span>Name</span><span>Location</span><span>Size</span></div>}
              <Finder.List key={layout} aria-label="Files and folders" layout={layout}
                virtualized
                layoutOptions={layout === "stack"
                  ? { rowHeight: 46 }
                  : { minItemSize: new Size(140, 112), gap: 8 }}
                dragAndDrop={client.has("rename_file") && client.has("move_directory")}
                className={"files-list " + layout}
                renderEmptyState={state => <div className="empty">
                  <span className="folder-icon" aria-hidden="true" />
                  <p>{state.isLoading ? "Loading files…" : state.error ? "Could not load folder" : "This folder is empty"}</p>
                  {!state.isLoading && !state.error && canUpload && <small className="muted">Drop files here or choose Upload.</small>}
                </div>}>
                {item => <Finder.Item item={item} className="entry" onAction={() => {
                  if (item.kind === "file") showDetails(item);
                }}>
                  {({ isEditing }) => <>
                    <FileIcon item={item} />
                    {isEditing ? <Finder.RenameInput aria-label="New name" commitOnBlur={false} /> : <span className="row-name">{item.name}</span>}
                    <span className="location">{item.kind === "file" && (item.meta?.remote ? "Cloud" : "Local")}</span>
                    <span className="size">{item.kind === "file" ? formatFileSize(item.size) : ""}</span>
                  </>}
                </Finder.Item>}
              </Finder.List>
              <Finder.State>{state => state.hasMore && <Finder.Button className="more" action="loadMore">Load more</Finder.Button>}</Finder.State>
            </div>}
        </>}
      </main>
      {view === "files" && detail?.kind === "file" && <Details key={detail.path + ":" + storedFile(detail).sha256}
        file={storedFile(detail)} name={detail.name} client={client} close={closeDetails}
        history={detail.path === historyPath} setHistory={open => setHistoryPath(open ? detail.path : undefined)}
        refresh={() => { closeDetails(); refresh(); }} />}
    </div>
    {browsing && <Finder.ContextMenu aria-label="File actions menu" className="file-menu" popoverProps={{ className: "file-menu-popover" }}>
      {({ target, selection, close }) => {
        function menuItem(label: string, action: (() => void) | undefined, id?: ShortcutId) {
          return action && <Finder.MenuItem key={id ?? label} id={id ?? label} textValue={label} data-command={id} onAction={() => {
            close();
            action();
          }}>
            <span>{label}</span>
            {id && <kbd>{shortcutLabel(id)}</kbd>}
          </Finder.MenuItem>;
        }

        if (!target) return <>
          {menuItem("Upload", canUpload ? () => uploadInput.current?.click() : undefined)}
          {menuItem("New folder", client.has("create_directory") ? () => setNewFolder(true) : undefined, "newFolder")}
          {menuItem("Paste here", pasteAction(path), "paste")}
          {menuItem("Refresh folder", refresh, "refresh")}
        </>;

        const items = selection.some(item => item.path === target.path) ? selection : [target];
        const actions = selectedActions(items);
        return <>
          {items.length === 1 && target.kind === "directory" &&
            menuItem("Open folder", () => { void store.getState().navigate(target.path); })}
          {items.length === 1 && target.kind === "file" && <>
            {menuItem("Details", () => showDetails(target))}
            {menuItem("Download", client.has("download_file") ? () => { void downloadSelected(target); } : undefined)}
            {menuItem("Version history", client.has("list_versions") ? () => showDetails(target, true) : undefined)}
          </>}
          {menuItem("Rename", actions.rename, "rename")}
          {menuItem("Copy", actions.copy, "copy")}
          {menuItem("Cut", actions.cut, "cut")}
          {target.kind === "directory" && items.length === 1 && menuItem("Paste into folder", pasteAction(target.path), "paste")}
          {menuItem("Move to trash", actions.trash, "trash")}
          {items.length > 1 && menuItem("Clear selection", closeDetails, "escape")}
        </>;
      }}
    </Finder.ContextMenu>}
    <ShortcutHelp open={help} onOpenChange={setHelp} />
  </div>;
}

export function Explorer({ client }: { client: StorageClient }) {
  const [error, setError] = useState("");
  return <Finder adapter={client.adapter} selectionMode="multiple" shortcuts={false} showHidden
    onNavigate={() => setError("")} onError={error => setError(errorMessage(error))}>
    <Browser client={client} error={error} setError={setError} />
  </Finder>;
}
