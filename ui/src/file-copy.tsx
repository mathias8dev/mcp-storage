import { formatFileSize } from "@marimo-team/react-finder";
import { useEffect, useRef, useState } from "react";
import { z } from "zod";

import type { Connection, FileCopy } from "./connection";
import { PolicySelect } from "./operations";
import { errorMessage } from "./details";

const receipt = z.object({
  copy: z.object({
    path: z.string().refine(path => !/[\\\x00-\x1f\x7f]/.test(path)
      && path.split("/").every(part => part && part !== "." && part !== "..")),
    state: z.enum(["queued", "copying", "verifying", "copied", "failed", "cancelled", "waiting"]),
    historical:z.boolean().optional(), current: z.boolean().nullish(), sha256: z.string().nullish(),
    retry_at: z.number().nullish(), policy: z.string().optional(), mode: z.string().optional(),
    size: z.number().int().nonnegative(),
    received: z.number().int().nonnegative(),
    error: z.string().nullable(),
  }).nullable(),
});
type Receipt = z.infer<typeof receipt>["copy"];

const statusLabel = {
  queued: "Waiting to copy", waiting: "Waiting for retry", cancelled: "Copy cancelled",
  copying: "Reading the source file",
  verifying: "Saving and verifying the copy",
  failed: "Copy failed",
};

function pending(copy: Receipt) {
  return copy?.state === "waiting" || copy?.state === "queued" || copy?.state === "copying" || copy?.state === "verifying";
}

export function CopyFile({ client, path, route, destination, openFolder }: {
  client: Connection;
  path: string;
  route: FileCopy;
  destination: string;
  openFolder: (path: string) => void;
}) {
  const [target, setTarget] = useState(path);
  const [policy, setPolicy] = useState("skip_unchanged");
  const [mode, setMode] = useState("direct");
  const [overwrite, setOverwrite] = useState(false);
  const [confirm, setConfirm] = useState(false);
  const touched = useRef(false);
  const [copy, setCopy] = useState<Receipt>(null);
  const [statusError, setStatusError] = useState("");
  const [submitError, setSubmitError] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [refresh, setRefresh] = useState(0);

  useEffect(() => {
    if (submitting) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    let delay = 1200;
    async function read() {
      try {
        const response = receipt.parse(await client.call(route.status_tool, { path }, controller.signal));
        if (controller.signal.aborted) return;
        if (response.copy && !touched.current) {
          setPolicy(response.copy.policy ?? "skip_unchanged");
          setMode(response.copy.mode ?? "direct");
          setTarget(response.copy.path);
        }
        setCopy(response.copy);
        setStatusError("");
        delay = 1200;
        if (pending(response.copy)) timer = setTimeout(read, delay);
      } catch (error) {
        if (controller.signal.aborted) return;
        setStatusError(errorMessage(error));
        delay = Math.min(30000, delay * 2);
        timer = setTimeout(read, delay);
      }
    }
    void read();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [client, path, refresh, route.status_tool, submitting]);

  async function release() {
    if (!copy?.current || !copy.sha256 || !route.release_tool) return;
    setSubmitting(true);
    setSubmitError("");
    try {
      await client.call(route.release_tool, { path, expected_sha256: copy.sha256 });
      setCopy({ ...copy, current: false, error: "Original released" });
    } catch (error) {
      setSubmitError(errorMessage(error));
    } finally { setConfirm(false); setSubmitting(false); }
  }

  async function submit() {
    setSubmitting(true);
    setSubmitError("");
    try {
      const response = receipt.parse(await client.call(route.submit_tool, route.options ? { path, destination: target, mode, policy } : { path }));
      if (!response.copy) throw new Error("The copy was not accepted");
      setCopy(response.copy);
    } catch (error) {
      setSubmitError(errorMessage(error));
    } finally {
      setSubmitting(false);
    }
  }

  return <section className="file-copy" aria-label={destination + " copy"}>
    {route.options && <fieldset className="op-form" disabled={submitting || pending(copy)} onChange={() => { touched.current = true; setOverwrite(false); }}>
      <label>Cloud destination<input value={target} onChange={e => setTarget(e.target.value)} /></label>
      <PolicySelect value={policy} change={setPolicy}/>
      <label>Source mode<select value={mode} onChange={e => setMode(e.target.value)}>
        <option value="direct">Read directly</option><option value="snapshot">Make a temporary copy</option>
      </select></label>
    </fieldset>}
    <div className="actions">
      <button className="primary" disabled={submitting || pending(copy)} onClick={() => { if (policy==="latest_only" && route.options) setOverwrite(true); else void submit(); }}>
        {copy?.state === "failed" ? "Retry " + destination + " copy" : "Copy to " + destination}
      </button>
      {overwrite && <div role="alert">
        <p>Older versions of {target} will be removed after verification.</p>
        <button onClick={()=>{setOverwrite(false);void submit();}}>Confirm latest only</button>
        <button onClick={()=>setOverwrite(false)}>Cancel</button>
      </div>}
      {!statusError && route.release_tool && copy?.current && copy.sha256 && (confirm
        ? <><button disabled={submitting} onClick={() => void release()}>Confirm removal of original</button>
          <button onClick={() => setConfirm(false)}>Keep original</button></>
        : <button onClick={() => setConfirm(true)}>Release local file</button>)}
      {copy?.state === "copied" && <button onClick={() => openFolder(copy.path)}>Open {destination} folder</button>}
    </div>
    {copy && <div className="transfer-card" role="status">
      <strong>{copy.state === "copied" ? copy.current ? "Copied to " + destination : "Previous copy" : statusLabel[copy.state]}</strong>
      {copy.historical && <small>Last successful backup for this source</small>}
      {copy.retry_at && <small>Next attempt {new Date(copy.retry_at * 1000).toLocaleString()}</small>}
      {pending(copy) && <>
        <progress aria-label="Bytes received" max={Math.max(copy.size, 1)} value={copy.received} />
        <span className="muted">{formatFileSize(copy.received)} / {formatFileSize(copy.size)}</span>
      </>}
      {copy.error && <p className="error">{copy.error}</p>}
    </div>}
    {submitError && <p role="alert" className="error">{submitError}</p>}
    {statusError && <div className="error" role="alert">
      <p>{statusError}</p>
      <button onClick={() => setRefresh(count => count + 1)}>Refresh copy status</button>
    </div>}
  </section>;
}
