import { mkdir, readFile, writeFile } from "node:fs/promises";

const source = await readFile(new URL("./src/index.html", import.meta.url), "utf8");
await mkdir("dist", { recursive: true });
await writeFile("dist/index.html", source.replace("{{BUILD_TIME}}", new Date().toISOString()));
