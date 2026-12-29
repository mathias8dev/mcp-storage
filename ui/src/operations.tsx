import { useEffect, useMemo, useRef, useState } from "react";
import { z } from "zod";
import { catalogConnection, type FileManagerConnection, type Source } from "./connection";
import { errorMessage } from "./details";
import type { StoredFile } from "./storage";

const policies = [
  ["create_only", "Create only"],
  ["skip_unchanged", "Accept identical copies"],
  ["versioned", "Keep versions"],
  ["latest_only", "Keep latest verified version only"],
];
export function PolicySelect({ value, change, disabled }: {
  value: string; change: (value: string) => void; disabled?: boolean;
}) {
  return <select aria-label="Write policy" value={value} disabled={disabled}
    onChange={event => change(event.currentTarget.value)}>
    {policies.map(([key, label]) => <option key={key} value={key}>{label}</option>)}
  </select>;
}

const watch = z.object({
  id: z.string(), source: z.string().nullable(), provider: z.string().nullish(), destination: z.string(), policy: z.string(),
  interval_seconds: z.number(), paused: z.boolean(), scanning: z.boolean(), exclude: z.array(z.string()),
  delete_remote: z.boolean(), release_local: z.boolean(), error: z.string().nullable(),
  counts: z.record(z.string(), z.number()),
});
const job = z.object({
  id: z.string(), path: z.string(), state: z.string(), error: z.string().nullable(),
  confirmed: z.number(), size: z.number(), direction: z.string(), destination:z.string().nullish(),
});
const blank = { id: "", provider: "", source: "", destination: "", policy: "versioned", interval_seconds: 300,
  exclude: [] as string[], delete_remote: false, release_local: false };

export function Operations({ source, manager, file, refresh }: {
  source: Extract<Source, { kind: "catalog" }>; manager: FileManagerConnection;
  file?: StoredFile; refresh: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const api = useMemo(() => catalogConnection(manager.connection, source), [manager, source]);
  const has = (name: string) => api.actions.has(name);
  const restore = manager.copies.find(copy => copy.destination === source.id)?.restore_tool;
  const [watches, setWatches] = useState<z.infer<typeof watch>[]>([]);
  const [jobs, setJobs] = useState<z.infer<typeof job>[]>([]);
  const [pollError, setPollError] = useState("");
  const pollDelay = useRef(1500);
  const [form, set] = useState(blank);
  const initialWatch = useRef<z.infer<typeof watch> | undefined>(undefined);
  const [busy, setBusy] = useState(false);
  const [error, fail] = useState("");
  const [output, show] = useState("");
  const [confirm, ask] = useState<{label: string; run: () => void}>();
  const [editing, setEditing] = useState<StoredFile>();
  const [visible, setVisible] = useState(false);
  const [metadata, setMetadata] = useState("");
  const [destination, setDestination] = useState("");
  const [quota, setQuota] = useState("");
  const canEdit = form.id ? has("update_watch") : has("watch_folder");
  const diagnostics = ["stats", "get_quota", "health", "transfer_diagnostics", "backup_status"].filter(has);
  const actions = ["verify_integrity", "hydrate_file", "evict_file", "offload_file", "compress_file"].filter(has);
  useEffect(()=>{
    if (!visible || busy || !api.actions.has("job_status")) return;
    const active=jobs.filter(item=>["queued","waiting","running"].includes(item.state));
    if (!active.length) return;
    const controller=new AbortController();
    const timer = setTimeout(async () => {
      const updated = new Map<string, z.infer<typeof job>>();
      let issue = "";
      for (const item of active) {
        if (controller.signal.aborted) return;
        try {
          const value = await api.call("job_status", {ident: item.id}, controller.signal);
          const next = job.parse(value);
          if (next.id !== item.id) throw new Error("Unexpected transfer identifier");
          updated.set(item.id, next);
        } catch (e) {
          issue = errorMessage(e);
        }
      }
      if (controller.signal.aborted) return;
      pollDelay.current = issue ? Math.min(30000, pollDelay.current * 2) : 1500;
      setPollError(issue);
      setJobs(list => list.map(item => updated.get(item.id) ?? item));
    }, pollDelay.current);
    return ()=>{clearTimeout(timer);controller.abort();};
  },[visible,busy,jobs,api]);
  if (!has("list_watches") && !has("list_jobs") && !diagnostics.length &&
    !(file && (restore || actions.length || has("set_metadata")))) return null;

  async function load(kind: "jobs" | "watches", more = false) {
    if (kind === "watches" && has("list_watches")) {
      const current = more ? watches : [];
      const data = await api.call("list_watches", { after: current.at(-1)?.id ?? "", limit: 25 });
      setWatches([...current, ...z.object({result: z.array(watch)}).parse(data).result]);
    }
    if (kind === "jobs" && has("list_jobs")) {
      const current = more ? jobs : [];
      const data = await api.call("list_jobs", { recent_first:true, after: current.at(-1)?.id, limit: 25 });
      setJobs([...current, ...z.object({result: z.array(job)}).parse(data).result]);
      setPollError("");
      pollDelay.current = 1500;
    }
  }
  async function update(fn?: () => Promise<unknown>) {
    setBusy(true);
    fail("");
    ask(undefined);
    try {
      if (fn) {
        const result = await fn();
        show(JSON.stringify(result, null, 2) ?? "Done");
        refresh();
      }
      await Promise.all([load("watches"), load("jobs")]);
    } catch (e) { fail(errorMessage(e)); }
    finally { setBusy(false); }
  }
  function action(label: string, fn: () => Promise<unknown>, destructive = false) {
    if (destructive) ask({label, run: () => void update(fn)});
    else void update(fn);
  }
  function save() {
    const {id, provider, source: folder, destination: target, ...options} = form;
    const args = { ...options, exclude: options.exclude.filter(Boolean) };
    // Send only intentional edits. A background refresh or a second client
    // may already have changed the other settings since Edit was clicked.
    const original = initialWatch.current;
    const edits = id && original?.id === id
      ? Object.fromEntries(Object.entries(args).filter(([key, value]) =>
          JSON.stringify(value) !== JSON.stringify(original[key as keyof typeof args])))
      : args;
    if (id && !Object.keys(edits).length) {
      set(blank);
      void update();
      return;
    }
    action(id ? "Change watch policy" : "Watch folder", async () => {
      const result = await api.call(id ? "update_watch" : "watch_folder",
        id ? { watch: id, ...edits } : { source: folder, destination: target, ...(provider ? {provider} : {}), ...args });
      set(blank);
      return result;
    }, edits.delete_remote === true || edits.release_local === true || edits.policy === "latest_only");
  }
  const buttons = (item: z.infer<typeof watch>) => <>
    {has("update_watch") && <button onClick={() => {
      initialWatch.current = item;
      set({ ...blank, id:item.id, provider:item.provider ?? "", source:item.source ?? "",
      destination:item.destination, policy:item.policy, interval_seconds:item.interval_seconds, exclude:item.exclude,
      release_local:item.release_local, delete_remote:item.delete_remote });
    }}>Edit</button>}
    {["scan_watch", item.paused ? "resume_watch" : "pause_watch", "unwatch"].filter(has).map(name =>
      <button key={name} disabled={item.paused && name === "scan_watch"} onClick={() =>
        action(name.replaceAll("_"," "), () => api.call(name, name === "scan_watch"
          ? {watch:item.id, force:true} : {watch:item.id}),
          name === "unwatch" || (name !== "pause_watch" && (item.release_local || item.delete_remote || item.policy === "latest_only")))}>
        {name === "scan_watch" ? "Scan now" : name === "unwatch" ? "Stop watching" : item.paused ? "Resume" : "Pause"}
      </button>)}
  </>;
  return <>
    <button onClick={() => {
      setVisible(true); setEditing(file);
      setDestination(file?.path ?? ""); setMetadata(JSON.stringify(file?.metadata ?? {}));
      ask(undefined); show(""); dialog.current?.showModal(); void update();
    }}>Storage</button>
    <dialog className="storage-panel" aria-label="Storage controls" ref={dialog} onClose={()=>setVisible(false)} onKeyDown={e => e.stopPropagation()}>
      <header className="actions"><h2>Storage</h2>
        <button disabled={busy} onClick={() => void update()}>Refresh</button>
        <button onClick={() => dialog.current?.close()}>Close</button>
      </header>
      {error && <p role="alert" className="error">{error}</p>}
      {confirm && <div className="actions" role="alert">
        <strong>{confirm.label}?</strong><button onClick={confirm.run}>Confirm</button>
        <button onClick={() => ask(undefined)}>Cancel</button>
      </div>}
      <fieldset disabled={busy || !!confirm} className="op-form">
        {diagnostics.length > 0 && <div className="actions">{diagnostics.map(name =>
          <button key={name} onClick={() => void update(() => api.call(name, {}))}>{name.replaceAll("_"," ")}</button>)}</div>}
        {has("set_quota") && <div className="actions">
          <input type="number" min={0} value={quota} onChange={e => setQuota(e.target.value)} aria-label="Quota in bytes" placeholder="Bytes or empty for unlimited"/>
          <button onClick={() => action(quota ? "Apply quota" : "Remove quota",
            () => api.call("set_quota", {limit_bytes: quota ? Number(quota) : null}),true)}>Set quota</button>
        </div>}
        {output && <pre role="status">{output}</pre>}
        {file && <section className="op-form"><h3>{file.path}</h3>
          {restore && <div className="actions">
            <label>Workspace destination<input value={destination} onChange={e=>setDestination(e.target.value)}/></label>
            <button disabled={!destination} onClick={() => void update(() => manager.connection.call(restore, {
              path:file.path, destination, expected_sha256:file.sha256,
            }))}>Restore to workspace</button>
          </div>}
          <div className="actions">{actions.map(name => <button key={name} onClick={() => action(
            name.replaceAll("_"," "), () => api.call(name,{path:file.path}),name!=="verify_integrity"
          )}>{name.replaceAll("_"," ")}</button>)}</div>
          {has("set_metadata") && editing && editing.path===file.path && <div className="actions">
            <label>Metadata (JSON)<input value={metadata} onChange={e=>setMetadata(e.target.value)}/></label>
            <button onClick={() => void update(async () => {
              const next=JSON.parse(metadata);
              const result=await api.call("set_metadata", {
                path:editing.path, metadata:next, expected_sha256:editing.sha256, expected_metadata:editing.metadata,
              });
              setEditing({...editing,metadata:next});
              return result;
            })}>Save metadata</button>
          </div>}
        </section>}
        {has("list_watches") && <><h3>Watched folders</h3>
          {watches.map(item => <article key={item.id}>
            <strong>{item.provider && item.provider + " / "}{item.source ?? "Host folder"} → {item.destination}</strong>
            <p>{item.paused ? "Paused" : item.scanning ? "Scanning" : "Active"} · {item.policy} · {item.interval_seconds}s</p>
            <small>{Object.entries(item.counts).map(([k,v])=>v+" "+k).join(" · ")}</small>
            {item.error && <p className="error">{item.error}</p>}
            <div className="actions">{buttons(item)}</div>
          </article>)}
          {watches.length > 0 && watches.length%25===0 && <button onClick={()=>void load("watches",true).catch(e=>fail(errorMessage(e)))}>More watches</button>}
        </>}
        {canEdit && <section className="op-form">
          <h3>{form.id ? "Edit watch" : "Watch a folder"}</h3>
          <div className="actions">
            <label>Source provider<input placeholder="Optional for a single source" disabled={!!form.id} value={form.provider} onChange={e=>set({...form,provider:e.target.value})}/></label>
            <label>Source folder<input placeholder="Root" disabled={!!form.id} value={form.source} onChange={e=>set({...form,source:e.target.value})}/></label>
            <label>Cloud folder<input disabled={!!form.id} value={form.destination} onChange={e=>set({...form,destination:e.target.value})}/></label>
          </div>
          <div className="actions">
            <PolicySelect value={form.policy} change={policy=>set({...form,policy})}/>
            <label>Interval (seconds)<input type="number" min={1} value={form.interval_seconds} onChange={e=>set({...form,interval_seconds:Number(e.target.value)})}/></label>
          </div>
          <label>Excluded patterns (one per line)<textarea value={form.exclude.join("\n")} onChange={e=>set({...form,exclude:e.target.value.split("\n")})}/></label>
          <label className="check"><input type="checkbox" checked={form.delete_remote} disabled={form.release_local} onChange={e=>set({...form,delete_remote:e.target.checked})}/>Trash remote files removed locally</label>
          <label className="check"><input type="checkbox" checked={form.release_local} disabled={form.delete_remote} onChange={e=>set({...form,release_local:e.target.checked})}/>Remove originals after verified backup</label>
          <div className="actions"><button className="primary" disabled={!form.destination || form.interval_seconds<1} onClick={save}>{form.id?"Save changes":"Start watch"}</button>
          {form.id && <button onClick={()=>set(blank)}>Cancel edit</button>}</div>
        </section>}
        {has("list_jobs") && <><h3>Transfers</h3>
          {pollError && <p role="alert" className="error">{pollError} · Retrying status…</p>}
          {jobs.map(item => <article key={item.id}><strong>{item.path}{item.destination && " → "+item.destination}</strong>
            <p>{item.direction} · {item.state} {item.error}</p>
            <progress max={Math.max(item.size,1)} value={item.confirmed}/>
            {has("retry_job") && ["failed","cancelled","waiting"].includes(item.state) &&
              <button onClick={()=>void update(()=>api.call("retry_job",{ident:item.id}))}>Retry</button>}
            {has("discard_job_work") && ["failed","cancelled"].includes(item.state) &&
              <button onClick={()=>action("Discard staged work and resumable data",()=>api.call("discard_job_work",{ident:item.id}),true)}>Discard work</button>}
            {has("cancel_job") && ["queued","waiting","running"].includes(item.state) &&
              <button onClick={()=>action("Cancel transfer",()=>api.call("cancel_job",{ident:item.id}),true)}>Cancel transfer</button>}
          </article>)}
          {jobs.length>0 && jobs.length%25===0 && <button onClick={()=>void load("jobs",true).catch(e=>fail(errorMessage(e)))}>More transfers</button>}
        </>}
      </fieldset>
    </dialog>
  </>;
}
