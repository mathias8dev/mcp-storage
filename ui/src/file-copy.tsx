import { formatFileSize } from "@marimo-team/react-finder";
import { useEffect, useState } from "react";
import { z } from "zod";

import type { Connection, FileCopy } from "./connection";
import { errorMessage } from "./details";

const receipt = z.object({
  copy: z.object({
    path: z.string().refine(path => !/[\\\x00-\x1f\x7f]/.test(path)
      && path.split("/").every(part => part && part !== "." && part !== "..")),
    state: z.enum(["queued", "copying", "verifying", "copied", "failed"]),
    size: z.number().int().nonnegative(),
    received: z.number().int().nonnegative(),
    error: z.string().nullable(),
  }).nullable(),
});
type Receipt = z.infer<typeof receipt>["copy"];

const statusLabel = {
  queued: "Waiting to copy",
  copying: "Reading the source file",
  verifying: "Saving and verifying the copy",
  failed: "Copy failed",
};

function pending(copy: Receipt) {
  return copy?.state === "queued" || copy?.state === "copying" || copy?.state === "verifying";
}

export function CopyFile({ client, path, route, destination, openFolder }: {
  client: Connection;
  path: string;
  route: FileCopy;
  destination: string;
  openFolder: (path: string) => void;
}) {
  const [copy, setCopy] = useState<Receipt>(null);
  const [statusError, setStatusError] = useState("");
  const [submitError, setSubmitError] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [refresh, setRefresh] = useState(0);

  useEffect(() => {
    if (submitting) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function read() {
      try {
        const response = receipt.parse(await client.call(route.status_tool, { path }, controller.signal));
        if (controller.signal.aborted) return;
        setCopy(response.copy);
        setStatusError("");
        if (pending(response.copy)) timer = setTimeout(() => { void read(); }, 1200);
      } catch (error) {
        if (!controller.signal.aborted) setStatusError(errorMessage(error));
      }
    }
    void read();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [client, path, refresh, route.status_tool, submitting]);

  async function submit() {
    setSubmitting(true);
    setSubmitError("");
    try {
      const response = receipt.parse(await client.call(route.submit_tool, { path }));
      if (!response.copy) throw new Error("The copy was not accepted");
      setCopy(response.copy);
    } catch (error) {
      setSubmitError(errorMessage(error));
    } finally {
      setSubmitting(false);
    }
  }

  return <section className="file-copy" aria-label={destination + " copy"}>
    <div className="actions">
      <button className="primary" disabled={submitting || pending(copy)} onClick={() => { void submit(); }}>
        {copy?.state === "failed" ? "Retry " + destination + " copy" : "Copy to " + destination}
      </button>
      {copy?.state === "copied" && <button onClick={() => openFolder(copy.path)}>Open {destination} folder</button>}
    </div>
    {copy && <div className="transfer-card" role="status">
      <strong>{copy.state === "copied" ? "Copied to " + destination : statusLabel[copy.state]}</strong>
      {copy.state === "copying" && <>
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
