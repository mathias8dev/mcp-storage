import { defineConfig, devices } from "@playwright/test";

const port = process.env.MCP_STORAGE_UI_TEST_PORT ?? "18120";
const address = "http://127.0.0.1:" + port;
export default defineConfig({
  testDir: "./tests",
  fullyParallel: false,
  workers: 1,
  use: {
    ...devices["Desktop Chrome"],
    baseURL: address,
    launchOptions: { executablePath: process.env.MCP_STORAGE_TEST_CHROMIUM },
  },
  webServer: {
    command: '"${MCP_STORAGE_TEST_PYTHON:-../.venv/bin/python}" ../examples/file_manager.py --demo --document dist/file-manager.html --port ' + port,
    url: address + "/storage",
    reuseExistingServer: false,
    stderr: "pipe",
    stdout: "ignore",
  },
});
