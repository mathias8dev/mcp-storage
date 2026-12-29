import assert from "node:assert/strict";
import { chromium, firefox, webkit } from "playwright";

const [port, watch, mode] = process.argv.slice(2);
assert.match(port, /^[0-9]+$/);
const baseURL = "http://127.0.0.1:" + port;
const engine = process.env.MCP_STORAGE_TEST_BROWSER ?? "chromium";
assert.ok(["chromium", "firefox", "webkit"].includes(engine));
const browser = await ({ chromium, firefox, webkit })[engine].launch({
  executablePath: engine === "chromium" ? process.env.MCP_STORAGE_TEST_CHROMIUM : undefined,
});
try {
  const page = await browser.newPage({baseURL});
  page.setDefaultTimeout(7500);
  await page.goto("/storage");
  await page.getByRole("button", {name: "Storage", exact: true}).click();
  const panel = page.getByRole("dialog", {name: "Storage controls"});
  await panel.getByRole("button", {name: "Edit", exact: true}).click();
  const interval = panel.getByLabel("Interval (seconds)");
  assert.equal(await interval.inputValue(), "300");
  if (mode === "concurrent") {
    const response = await page.request.post("/mcp", {
      headers: {Accept: "application/json, text/event-stream"},
      data: {jsonrpc: "2.0", id: 1, method: "tools/call", params: {
        name: "storage_update_watch",
        arguments: {watch, policy: "latest_only", exclude: ["**/*.tmp"]},
      }},
    });
    const envelope = await response.json();
    assert.equal(envelope.result.structuredContent.policy, "latest_only");
    assert.deepEqual(envelope.result.structuredContent.exclude, ["**/*.tmp"]);
  }
  await interval.fill("60");
  await panel.getByRole("button", {name: "Save changes", exact: true}).click();
  await panel.getByText(/Active · .* · 60s/).or(panel.getByRole("alert")).first().waitFor();
} finally {
  await browser.close();
}
