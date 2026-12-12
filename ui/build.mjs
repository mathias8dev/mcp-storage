import { build } from "esbuild";
import { mkdir, writeFile } from "node:fs/promises";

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
