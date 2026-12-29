import { devices, expect, test } from "@playwright/test";

for (const action of ["preview", "create", "upload"]) {
  test(`touch interface can ${action} in portrait and survive rotation`, async ({ browser, browserName, baseURL }) => {
    const device = browserName === "webkit" ? devices["iPhone SE"] : devices["Pixel 5"];
    const { width, height } = device.viewport;
    const context = await browser.newContext({
      ...device,
      isMobile: browserName !== "firefox",
      baseURL,
    });
    try {
      const page = await context.newPage();
      const errors: string[] = [];
      page.on("pageerror", error => errors.push(error.message));
      await page.goto("/storage");
      const grid = page.getByRole("grid", { name: "Files and folders" });
      let target = "Notes.txt";
      await expect(grid.getByText(target, { exact: true })).toBeVisible();
      if (action === "preview") {
        // A desktop test can already have replaced the demo Notes.txt revision.
        target = "Aperçu tactile.txt";
        await page.locator('input[type="file"]').setInputFiles({
          name: target, mimeType: "text/plain", buffer: Buffer.from("A reviewed draft"),
        });
        await expect(page.getByText("Upload complete")).toBeVisible();
        await grid.getByText(target, { exact: true }).tap();
        const details = page.getByRole("complementary", { name: "File details" });
        await details.getByRole("button", { name: "Preview", exact: true }).tap({ timeout: 5000 });
        await expect(details.getByText("A reviewed draft", { exact: true })).toBeVisible();
      } else if (action === "create") {
        target = "Portrait";
        await page.getByRole("button", { name: "New folder", exact: true }).tap({ timeout: 5000 });
        await page.getByRole("textbox", { name: "Folder name" }).fill(target);
        await page.getByRole("button", { name: "Create", exact: true }).tap();
      } else {
        target = "Essai 🌍.txt";
        await page.locator('input[type="file"]').setInputFiles({
          name: target, mimeType: "text/plain", buffer: Buffer.from("é".repeat(150000)),
        });
        await expect(page.getByText("Upload complete")).toBeVisible();
      }
      await expect(grid.getByText(target, { exact: true })).toBeVisible();
      await page.setViewportSize({ width: height, height: width });
      await expect(grid.getByText(target, { exact: true })).toBeVisible();
      await page.reload();
      await expect(grid.getByText(target, { exact: true })).toBeVisible();
      expect(errors).toEqual([]);
    } finally {
      await context.close();
    }
  });
}
