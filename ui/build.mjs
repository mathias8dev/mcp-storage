import { build } from "esbuild";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { gzipSync, gunzipSync } from "node:zlib";

const result = await build({
  entryPoints: ["src/main.tsx"],
  outfile: "dist/file-manager.js",
  jsx: "automatic",
  format: "esm",
  target: "es2022",
  bundle: true,
  minify: true,
  legalComments: "inline",
  define: { "process.env.NODE_ENV": JSON.stringify("production") },
  write: false,
});
const script = result.outputFiles.find((file) => file.path.endsWith(".js")).text;
const css = result.outputFiles.find((file) => file.path.endsWith(".css")).text;
if (/<\/style/i.test(css)) throw new Error("Cannot embed CSS containing a closing style tag");

const html = '<!doctype html><html lang="en"><head><meta charset="utf-8">' +
  '<meta name="viewport" content="width=device-width, initial-scale=1">' +
  '<title>File Manager</title><style>' + css + '</style></head>' +
  '<body><div id="root"></div><script type="module">' +
  script.replace(/<\/script/gi, "<\\/script") + '</script></body></html>';

await mkdir("dist", { recursive: true });
await writeFile("dist/file-manager.html", html);
console.log("dist/file-manager.html (" + Math.round(Buffer.byteLength(html) / 1024) + " KiB)");

const packaged = new URL("../src/mcp_storage/file-manager.html.gz", import.meta.url);
if (process.argv.includes("--package")) {
  await writeFile(packaged, gzipSync(html, { level: 9 }));
} else if (process.argv.includes("--check-package")) {
  if (gunzipSync(await readFile(packaged)).toString("utf8") !== html) {
    throw new Error("The packaged explorer is stale. Run npm run --prefix ui package");
  }
}
