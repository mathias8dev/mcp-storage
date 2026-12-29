import { expect, test, type APIRequestContext, type Request } from "@playwright/test";
import { readFile } from "node:fs/promises";

function toolCaller(request: APIRequestContext) {
  const headers = { Accept: "application/json, text/event-stream" };
  let id = 0;
  return async function tool(name: string, args: Record<string, unknown>) {
    const response = await request.post("/mcp", {
      headers, data: { jsonrpc: "2.0", id: ++id, method: "tools/call", params: { name, arguments: args } },
    });
    const envelope = await response.json();
    expect(envelope.result?.isError).toBeFalsy();
    return envelope.result.structuredContent;
  }
}

test("navigate, create, preview, download, trash and recover files", async ({ page }) => {
  const pageErrors: string[] = [];
  page.on("pageerror", error => pageErrors.push(error.message));
  await page.goto("/storage");
  const browser = page.getByRole("grid", { name: "Files and folders" });
  await expect(browser.getByText("Projects", { exact: true })).toBeVisible();
  await browser.getByText("Projects", { exact: true }).dblclick();
  await expect(browser.getByText("brief.md")).toBeVisible();
  await page.getByRole("button", { name: "New folder", exact: true }).click();
  await page.getByRole("textbox", { name: "Folder name" }).fill("Edits");
  await page.getByRole("button", { name: "Create", exact: true }).click();
  await expect(browser.getByText("Edits", { exact: true })).toBeVisible();
  await browser.getByText("brief.md").click();
  const details = page.getByRole("complementary", { name: "File details" });
  await details.getByRole("button", { name: "Preview", exact: true }).click();
  await expect(details.getByText(/Review the final exports/)).toBeVisible();
  const completed = page.waitForEvent("download");
  await details.getByRole("button", { name: "Download", exact: true }).click();
  const download = await completed;
  expect(download.suggestedFilename()).toBe("brief.md");
  expect(await readFile(await download.path(), "utf8")).toContain("Production brief");
  await page.getByRole("button", { name: "Rename", exact: true }).click();
  const rename = browser.getByRole("textbox", { name: "New name" });
  await rename.fill("Production.md");
  await rename.press("Enter");
  await expect(browser.getByText("Production.md", { exact: true })).toBeVisible();
  await browser.getByText("Production.md", { exact: true }).click();
  await page.getByRole("button", { name: "Move to trash", exact: true }).click();
  await page.getByRole("button", { name: "Confirm", exact: true }).click();
  await expect(browser.getByText("Production.md", { exact: true })).toHaveCount(0);
  await page.getByRole("button", { name: "Trash", exact: true }).click();
  await expect(page.getByText("Projects/Production.md", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Restore", exact: true }).click();
  await page.getByRole("button", { name: "Confirm", exact: true }).click();
  await expect(page.getByText("Trash is empty")).toBeVisible();
  await page.getByRole("navigation", { name: "Storage views" }).getByRole("button", { name: "Files", exact: true }).click();
  await expect(browser.getByText("Production.md", { exact: true })).toBeVisible();
  expect(pageErrors).toEqual([]);
});

test("search the catalog and upload a file in multiple verified parts", async ({ page }) => {
  await page.goto("/storage");
  const browser = page.getByRole("grid", { name: "Files and folders" });
  await expect(browser.getByText("Notes.txt", { exact: true })).toBeVisible();
  await page.getByRole("searchbox", { name: "Search files" }).or(page.getByRole("textbox", { name: "Search files" })).fill("example");
  await expect(page.getByRole("region", { name: "Search results" }).getByText("/Reference/example.csv")).toBeVisible();
  await page.getByRole("button", { name: "Clear search", exact: true }).click();
  const payload = Buffer.alloc(290_000, "a");
  await page.locator('input[type="file"]').setInputFiles({ name: "multi-part.dat", mimeType: "application/octet-stream", buffer: payload });
  await expect(page.getByText("Upload complete")).toBeVisible();
  await expect(browser.getByText("multi-part.dat", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Grid view", exact: true }).click();
  await expect(browser.getByText("multi-part.dat", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "List view", exact: true }).click();

  await browser.getByText("Notes.txt", { exact: true }).click();
  const details = page.getByRole("complementary", { name: "File details" });
  await details.getByRole("button", { name: "Versions", exact: true }).click();
  await details.getByRole("button", { name: "Restore", exact: true }).click();
  await details.getByRole("button", { name: "Confirm", exact: true }).click();
  await expect(details.getByRole("group", { name: "Restore file" })).toHaveCount(0);
  await expect(details.getByRole("heading", { name: "Notes.txt" })).toBeVisible();
  await details.getByRole("button", { name: "Preview", exact: true }).click();
  await expect(details.getByText("A first draft", { exact: true })).toBeVisible();

  const calls = (request: Request, tool: string) => request.method() === "POST"
    && request.url().endsWith("/mcp") && request.postDataJSON()?.params?.name === tool;
  let releaseResponse = () => {};
  const responseGate = new Promise<void>(resolve => { releaseResponse = resolve; });
  await page.route("**/mcp", async route => {
    if (calls(route.request(), "storage_restore_version")) await responseGate;
    await route.continue();
  });
  try {
    const versions = details.getByRole("region", { name: "Version history" })
      .getByRole("button", { name: "Restore", exact: true });
    await expect(versions).toHaveCount(2);
    await versions.first().click();
    const requested = page.waitForRequest(request => calls(request, "storage_restore_version"));
    await details.getByRole("button", { name: "Confirm", exact: true }).click();
    await requested;
    await expect(details.getByRole("button", { name: "Hide preview", exact: true })).toBeDisabled();

    await browser.getByText("multi-part.dat", { exact: true }).click();
    await expect(details.getByRole("heading", { name: "multi-part.dat" })).toBeVisible();
    const refreshed = page.waitForResponse(response => calls(response.request(), "storage_list_files"));
    releaseResponse();
    await (await refreshed).finished();
    await expect(details.getByRole("heading", { name: "multi-part.dat" })).toBeVisible();

    await browser.getByText("Notes.txt", { exact: true }).click();
    await details.getByRole("button", { name: "Preview", exact: true }).click();
    await expect(details.getByText("A reviewed draft", { exact: true })).toBeVisible();
  } finally {
    releaseResponse();
  }
});

test("uploads and downloads out-of-order parts with verified results", async ({ page }) => {
  const name = "parallel.dat";
  const data = Buffer.alloc(850_001);
  for (let i = 0; i < data.length; i++) data[i] = i % 251;
  await page.addInitScript(() => Object.defineProperty(navigator, "hardwareConcurrency", { value: 4 }));
  let nextUpload!: () => void;
  let nextDownload!: () => void;
  const firstUpload = new Promise<void>(resolve => { nextUpload = resolve; });
  const firstDownload = new Promise<void>(resolve => { nextDownload = resolve; });
  await page.route("**/mcp", async route => {
    const req = route.request();
    if (req.method() !== "POST") return route.continue();
    const body = req.postDataJSON();
    const args = body.params?.arguments;
    if (body.params?.name === "storage_upload_part") {
      if (args.position === 0) await firstUpload;
      if (args.position === 1) {
        const second = await route.fetch();
        await route.fulfill({ response: second });
        nextUpload();
        return;
      }
    }
    if (body.params?.name === "storage_download_file" && args.path === name) {
      if (args.offset === 0) await firstDownload;
      if (args.offset === 256 * 1024) {
        const second = await route.fetch();
        await route.fulfill({ response: second });
        nextDownload();
        return;
      }
    }
    await route.continue();
  });

  await page.goto("/storage");
  const browser = page.getByRole("grid", { name: "Files and folders" });
  await page.locator('input[type="file"]').setInputFiles({
    name, mimeType: "application/octet-stream", buffer: data,
  });
  await expect(page.getByText("Upload complete")).toBeVisible();
  await browser.getByText(name, { exact: true }).click();
  const download = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download", exact: true }).click();
  const { readFile } = await import("node:fs/promises");
  expect(await readFile(await (await download).path())).toEqual(data);
});

test("follows the server cursor and resumes an interrupted upload", async ({ page, request }) => {
  const name = "resume.dat";
  const data = Buffer.alloc(310_000, "r");
  const { createHash } = await import("node:crypto");
  const sha256 = createHash("sha256").update(data).digest("hex");
  const tool = toolCaller(request);
  for (let index = 0; index < 103; index++) {
    await tool("storage_write_text", { path: "Pages/" + String(index).padStart(3, "0") + ".txt", text: "page" });
  }
  const transfer = await tool("storage_prepare_upload", { path: name, size: data.length, sha256 });
  await tool("storage_upload_part", { upload_id: transfer.id, position: 0, data_base64: data.subarray(0, transfer.part_size).toString("base64") });

  await page.goto("/storage");
  const browser = page.getByRole("grid", { name: "Files and folders" });
  await browser.getByText("Pages", { exact: true }).dblclick();
  await expect(browser.getByText("000.txt", { exact: true })).toBeVisible();
  expect(await browser.getByRole("row").count()).toBeLessThan(100);
  await expect(browser.getByText("102.txt", { exact: true })).toHaveCount(0);
  await page.getByRole("button", { name: "Load more", exact: true }).click();
  await expect(page.getByRole("button", { name: "Load more", exact: true })).toHaveCount(0);
  await browser.evaluate(element => { element.scrollTop = element.scrollHeight; });
  await expect(browser.getByText("102.txt", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Parent folder", exact: true }).click();

  const resent: number[] = [];
  page.on("request", event => {
    if (event.method() !== "POST" || !event.url().endsWith("/mcp")) return;
    const body = event.postDataJSON();
    if (body.params?.name === "storage_upload_part") resent.push(body.params.arguments.position);
  });
  await page.getByRole("button", { name: "Resume", exact: true }).click();
  await page.getByRole("textbox", { name: "Upload ID", exact: true }).fill(transfer.id);
  await page.locator('input[type="file"]').setInputFiles({ name, mimeType: "application/octet-stream", buffer: data });
  await expect(page.getByText("Upload complete")).toBeVisible();
  await expect(browser.getByText(name, { exact: true })).toBeVisible();
  expect(resent).toEqual([1]);
  expect((await tool("storage_file_info", { path: name })).sha256).toBe(sha256);
});

test("loads the same explorer through the MCP Apps iframe bridge", async ({ page, request }) => {
  const headers = { Accept: "application/json, text/event-stream" };
  async function mcp(method: string, params: Record<string, unknown>) {
    const response = await request.post("/mcp", { headers, data: { jsonrpc: "2.0", id: 1, method, params } });
    return (await response.json()).result;
  }
  const { tools } = await mcp("tools/list", {});
  const opener = tools.find((tool: { name: string }) => tool.name === "storage_open_file_manager");
  const manifest = await mcp("tools/call", { name: opener.name, arguments: {} });
  const { contents } = await mcp("resources/read", { uri: opener._meta.ui.resourceUri });

  await page.route("**/bridge-test", route => route.fulfill({
    contentType: "text/html",
    body: "<!doctype html><iframe title='File manager app' sandbox='allow-scripts' style='width:100%;height:800px'></iframe>",
  }));
  await page.exposeFunction("callStorageTool", (params: Record<string, unknown>) => mcp("tools/call", params));
  await page.goto("/bridge-test");
  await page.evaluate(({ html, manifest }) => {
    const iframe = document.querySelector("iframe")!;
    const host = { name: "Local MCP Apps harness", version: "1.0.0" };
    const storage = window as Window & { callStorageTool?: (params: unknown) => Promise<unknown> };
    window.addEventListener("message", async ({ data, source }) => {
      if (source !== iframe.contentWindow) return;
      const send = (payload: Record<string, unknown>) => iframe.contentWindow?.postMessage({ jsonrpc: "2.0", ...payload }, "*");
      if (data.method === "ui/initialize") {
        send({ id: data.id, result: { protocolVersion: data.params.protocolVersion, hostInfo: host, hostCapabilities: { serverTools: {} }, hostContext: {} } });
      } else if (data.method === "ui/notifications/initialized") {
        send({ method: "ui/notifications/tool-result", params: manifest });
      } else if (data.method === "tools/call" && storage.callStorageTool) {
        send({ id: data.id, result: await storage.callStorageTool(data.params) });
      }
    });
    iframe.srcdoc = html;
  }, { html: contents[0].text, manifest });
  const app = page.frameLocator('iframe[title="File manager app"]');
  const browser = app.getByRole("grid", { name: "Files and folders" });
  await expect(browser.getByText("Reference", { exact: true })).toBeVisible();
  await browser.getByText("Reference", { exact: true }).dblclick();
  await expect(browser.getByText("example.csv", { exact: true })).toBeVisible();
});

test("uses context actions and shortcuts for the same file operations", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.goto("/storage");
  const grid = page.getByRole("grid", { name: "Files and folders" });
  const menu = page.getByRole("menu", { name: "File actions menu" });
  const notes = grid.getByText("Notes.txt", { exact: true });
  await expect(notes).toBeVisible();

  await page.locator(".listing .columns").click({ button: "right" });
  await expect(menu.getByRole("menuitem", { name: /^Refresh folder/ })).toBeVisible();
  await expect(menu.getByRole("menuitem", { name: /^Download/ })).toHaveCount(0);
  await page.keyboard.press("Escape");

  await notes.click({ button: "right" });
  await expect(menu.getByRole("menuitem", { name: "Download", exact: true })).toBeVisible();
  await menu.getByRole("menuitem", { name: "Version history", exact: true }).click();
  await expect(page.getByRole("complementary", { name: "File details" }).getByRole("heading", { name: "Version history" })).toBeVisible();

  await notes.click();
  await page.keyboard.press("Alt+Shift+n");
  await page.getByRole("textbox", { name: "Folder name" }).fill("Shortcut workspace");
  await page.getByRole("button", { name: "Create", exact: true }).click();
  const folder = grid.getByText("Shortcut workspace", { exact: true });
  await expect(folder).toBeVisible();
  await notes.click();
  await page.keyboard.press("Control+c");
  await folder.click({ button: "right" });
  await menu.getByRole("menuitem", { name: /^Paste into folder/ }).click();
  await folder.dblclick();
  await expect(notes).toBeVisible();

  await notes.click();
  await page.keyboard.press("Shift+F10");
  await expect(menu.getByRole("menuitem", { name: /^Rename/ })).toBeVisible();
  await page.keyboard.press("Escape");
  await notes.click();
  await page.keyboard.press("F2");
  const rename = grid.getByRole("textbox", { name: "New name" });
  await rename.fill("Keyboard notes.txt");
  await rename.press("Enter");
  const renamed = grid.getByText("Keyboard notes.txt", { exact: true });
  await expect(renamed).toBeVisible();

  await renamed.click();
  await page.keyboard.press("Control+x");
  await page.keyboard.press("Alt+ArrowUp");
  await expect(folder).toBeVisible();
  await page.getByRole("button", { name: "Paste here", exact: true }).focus();
  await page.keyboard.press("Control+v");
  await expect(renamed).toBeVisible();

  await renamed.click();
  await page.keyboard.press("Control+f");
  const search = page.getByRole("searchbox", { name: "Search files" });
  await expect(search).toBeFocused();
  await search.fill("Keyboard");
  await page.keyboard.press("Control+a");
  await page.keyboard.press("Backspace");
  await expect(search).toHaveValue("");
  await renamed.click();
  await page.keyboard.press("Control+a");
  await expect(page.getByText(/^(?:[2-9]|[1-9]\d+) selected$/)).toBeVisible();
  await renamed.click({ button: "right" });
  await expect(menu.getByRole("menuitem", { name: /^Rename/ })).toHaveCount(0);
  await menu.getByRole("menuitem", { name: /^Clear selection/ }).click();
  await expect(page.getByText(/^\d+ selected$/)).toHaveCount(0);

  await page.getByRole("button", { name: "Grid view", exact: true }).click();
  await renamed.click({ button: "right" });
  await expect(menu.getByRole("menuitem", { name: /^Rename/ })).toBeVisible();
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "List view", exact: true }).click();
  await renamed.click();
  await page.keyboard.press("Delete");
  const confirm = page.getByRole("group", { name: "Move selection to trash" });
  await expect(confirm).toBeVisible();
  await expect(renamed).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(confirm).toHaveCount(0);
  await renamed.click();
  await page.keyboard.press("Delete");
  await confirm.getByRole("button", { name: "Confirm" }).click();
  await expect(renamed).toHaveCount(0);

  await page.getByRole("button", { name: "Trash", exact: true }).click();
  await expect(page.getByText("Keyboard notes.txt", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Keyboard shortcuts", exact: true }).click();
  const help = page.getByRole("dialog", { name: "Keyboard shortcuts" });
  await expect(help.getByText("Ctrl+C", { exact: true })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(help).toHaveCount(0);
  expect(errors).toEqual([]);
});

test("keeps context mutations out of a read-only manifest", async ({ page }) => {
  const calls: string[] = [];
  await page.route("**/mcp", async route => {
    const req = route.request();
    if (req.method() !== "POST") return route.continue();
    const rpc = req.postDataJSON();
    if (rpc.method !== "tools/call") return route.continue();
    calls.push(rpc.params.name);
    if (rpc.params.name !== "storage_open_file_manager") return route.continue();
    const response = await route.fetch();
    const body = await response.json();
    body.result.structuredContent.actions = ["list_files", "download_file", "list_versions"];
    await route.fulfill({ response, json: body });
  });
  await page.goto("/storage");
  const grid = page.getByRole("grid", { name: "Files and folders" });
  const notes = grid.getByText("Notes.txt", { exact: true });
  await notes.click({ button: "right" });
  const menu = page.getByRole("menu", { name: "File actions menu" });
  await expect(menu.getByRole("menuitem", { name: "Download", exact: true })).toBeVisible();
  await expect(menu.getByRole("menuitem", { name: /Rename|Cut|Copy|trash/ })).toHaveCount(0);
  await page.keyboard.press("Escape");
  await notes.click();
  await page.keyboard.press("F2");
  await page.keyboard.press("Delete");
  await expect(grid.getByRole("textbox", { name: "New name" })).toHaveCount(0);
  await expect(page.getByRole("group", { name: "Move selection to trash" })).toHaveCount(0);
  await page.keyboard.press("Control+f");
  await expect(page.getByRole("searchbox", { name: "Search files" })).toBeFocused();
  expect(calls.every(name => ["storage_open_file_manager", "storage_list_files"].includes(name))).toBe(true);
});

test("select a versioning policy for a second upload and edit its metadata", async ({page}) => {
  await page.goto("/storage");
  const browser = page.getByRole("grid", { name: "Files and folders" });
  await expect(browser.getByText("Notes.txt", { exact: true })).toBeVisible();
  await page.getByLabel("Write policy").selectOption("versioned");
  await page.locator('input[type="file"]').setInputFiles({name:"Notes.txt", mimeType:"text/plain", buffer:Buffer.from("revision")});
  await expect(page.getByText("Upload complete")).toBeVisible();
  await browser.getByText("Notes.txt", {exact:true}).click();
  await page.getByRole("button", {name:"Storage",exact:true}).click();
  const panel = page.getByRole("dialog",{name:"Storage controls"});
  await expect(panel.getByText("Watched folders")).toHaveCount(0);
  await panel.getByLabel("Metadata (JSON)").fill('{"project":"test"}');
  await panel.getByText("Save metadata").click();
  await expect(panel.getByRole("status")).toContainText("project");
});


test("resume retention without resending the verified payload", async ({page, request}) => {
  const name = "retention.dat";
  const data = Buffer.from("published data");
  const { createHash } = await import("node:crypto");
  const sha256 = createHash("sha256").update(data).digest("hex");
  const tool = toolCaller(request);
  const transfer = await tool("storage_prepare_upload", {path: name, size: data.length, sha256, policy: "latest_only"});
  await tool("storage_upload_part", {upload_id: transfer.id, position: 0, data_base64: data.toString("base64")});
  await tool("storage_complete_upload", {upload_id: transfer.id});
  const sent: string[] = [];
  await page.route("**/mcp", async route => {
    const req = route.request();
    if (req.method() !== "POST") return route.continue();
    const name = req.postDataJSON().params?.name;
    if (name === "storage_transfer_status") {
      const response = await route.fetch();
      const json = await response.json();
      // Replay the intermediate state after publication and before retention confirmation.
      json.result.structuredContent.upload.state = "finalizing";
      return route.fulfill({response, json});
    }
    if (name?.endsWith("_upload") || name === "storage_upload_part") sent.push(name);
    await route.continue();
  });
  await page.goto("/storage");
  await page.getByRole("button", {name: "Resume", exact: true}).click();
  await page.getByLabel("Upload ID").fill(transfer.id);
  await page.locator('input[type="file"]').setInputFiles({name, mimeType:"application/octet-stream", buffer:data});
  await expect(page.getByText("Upload complete")).toBeVisible();
  expect(sent).toEqual(["storage_complete_upload"]);
});


test("latest only requires confirmation before reserving bytes",async ({page})=>{
  const writes:string[]=[];
  page.on("request", r=>{
    if(r.method()==="POST" && r.url().endsWith("/mcp") && r.postDataJSON().params?.name==="storage_prepare_upload") writes.push(r.url());
  });
  await page.goto("/storage");
  await page.getByLabel("Write policy").selectOption("latest_only");
  await page.locator('input[type="file"]').setInputFiles({name:"latest.txt",mimeType:"text/plain",buffer:Buffer.from("one")});
  const confirm=page.getByRole("button",{name:"Confirm latest only"});
  await expect(confirm).toBeVisible();
  expect(writes).toEqual([]);
  await expect(page.getByLabel("Write policy")).toBeDisabled();
  await expect(page.getByRole("button", {name: "Resume", exact: true})).toBeDisabled();
  await confirm.click();
  await expect(page.getByText("Upload complete")).toBeVisible();
  expect(writes).toHaveLength(1);
});

test("a stale editor cannot replace concurrent metadata",async({page,request})=>{
  const tool=toolCaller(request);
  await page.goto("/storage");
  await page.getByRole("grid").getByText("Notes.txt",{exact:true}).click();
  await page.getByRole("button",{name:"Storage",exact:true}).click();
  const panel=page.getByRole("dialog",{name:"Storage controls"});
  await panel.getByLabel("Metadata (JSON)").fill('{"project":"stale"}');
  const current=await tool("storage_file_info",{path:"Notes.txt"});
  await tool("storage_set_metadata",{path:"Notes.txt",metadata:{project:"current"},expected_sha256:current.sha256});
  await panel.getByText("Save metadata").click();
  await expect(panel.getByRole("alert")).toContainText("Metadata changed");
  expect((await tool("storage_file_info",{path:"Notes.txt"})).metadata.project).toBe("current");
});
