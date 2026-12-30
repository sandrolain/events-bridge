// Writes the licence and notice texts of the npm packages that the dashboard bundle ships.
// The image build runs it after `npm ci`, so the file follows the lockfile.
//
// Usage: node scripts/third-party-notices.mjs [--root DIR] [--modules DIR] [--out FILE]
// The packages are the production closure of package-lock.json (dependencies, optional
// dependencies and peer dependencies reached from them, without dev-only packages). The build
// tools in devDependencies do not end up in the bundle.
import { readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { parseArgs } from "node:util";

// Licences stated only in package.json, reviewed by hand. An entry applies to one exact version
// and must match the "license" field of its package.json, or the script fails.
export const EXCEPTIONS = {
  // package.json and README.md state MIT; the package ships no licence file.
  "react-remove-scroll-bar@2.3.8": {
    spdx: "MIT",
    author: "Anton Korzunov <thekashey@gmail.com>",
    repository: "https://github.com/theKashey/react-remove-scroll-bar",
  },
};

const LICENCE_STEMS = ["LICENSE", "LICENCE", "COPYING", "NOTICE", "PATENTS"];
const TEXT_EXTENSIONS = new Set(["", ".TXT", ".MD", ".RST", ".HTML", ".HTM"]);

// isLicenceFile matches names such as LICENSE, licence.txt or NOTICE.md, in any case.
export function isLicenceFile(name) {
  const upper = name.toUpperCase();
  const dot = upper.lastIndexOf(".");
  const ext = dot > 0 ? upper.slice(dot) : "";
  if (!TEXT_EXTENSIONS.has(ext) && ext !== ".LESSER") return false;
  return LICENCE_STEMS.some((stem) => {
    if (!upper.startsWith(stem)) return false;
    const rest = upper.slice(stem.length);
    return rest === "" || ".-_".includes(rest[0]);
  });
}

// productionPackages returns the lockfile keys of the packages in the production closure.
export function productionPackages(lock) {
  const packages = lock.packages ?? {};
  const resolveKey = (fromKey, name) => {
    let base = fromKey;
    for (;;) {
      const candidate = base === "" ? `node_modules/${name}` : `${base}/node_modules/${name}`;
      if (packages[candidate] !== undefined) return candidate;
      if (base === "") return undefined;
      const i = base.lastIndexOf("/node_modules/");
      base = i === -1 ? "" : base.slice(0, i);
    }
  };

  const closure = new Set();
  const queue = [];
  const visit = (fromKey, deps) => {
    for (const name of Object.keys(deps ?? {})) {
      const key = resolveKey(fromKey, name);
      if (key !== undefined && !packages[key].dev && !closure.has(key)) {
        closure.add(key);
        queue.push(key);
      }
    }
  };
  const root = packages[""] ?? {};
  visit("", { ...root.dependencies, ...root.optionalDependencies, ...root.peerDependencies });
  while (queue.length > 0) {
    const key = queue.pop();
    const pkg = packages[key];
    visit(key, { ...pkg.dependencies, ...pkg.optionalDependencies, ...pkg.peerDependencies });
  }
  return [...closure].sort();
}

// readLicenceFiles returns the licence files at the top of a package directory.
function readLicenceFiles(dir) {
  const files = [];
  for (const name of readdirSync(dir).sort()) {
    if (!isLicenceFile(name)) continue;
    const path = join(dir, name);
    if (statSync(path).isDirectory()) continue;
    files.push({ name, text: readFileSync(path, "utf8") });
  }
  return files;
}

// collectNotices reads each production package from the modules directory. A package without
// a licence file is reported by name, unless EXCEPTIONS covers its exact version.
export function collectNotices(lock, modulesDir, exceptions = EXCEPTIONS) {
  const entries = [];
  const missing = [];
  for (const key of productionPackages(lock)) {
    const dir = join(modulesDir, key.slice("node_modules/".length));
    const manifest = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
    const id = `${manifest.name}@${manifest.version}`;
    const files = readLicenceFiles(dir);
    if (files.length > 0) {
      entries.push({ name: manifest.name, version: manifest.version, files });
      continue;
    }
    const exception = exceptions[id];
    if (exception === undefined || exception.spdx !== manifest.license) {
      missing.push(id);
      continue;
    }
    entries.push({
      name: manifest.name,
      version: manifest.version,
      files: [],
      stated: {
        spdx: exception.spdx,
        author: exception.author,
        repository: exception.repository,
      },
    });
  }
  if (missing.length > 0) {
    throw new Error(`no licence file for ${missing.join(", ")}`);
  }
  return entries.sort((a, b) => {
    if (a.name !== b.name) return a.name < b.name ? -1 : 1;
    return a.version < b.version ? -1 : a.version > b.version ? 1 : 0;
  });
}

// renderNotices formats the entries in the order given.
export function renderNotices(entries, title) {
  const rule = "=".repeat(80);
  const out = [`${title}\n\n`];
  for (const entry of entries) {
    out.push(`${rule}\nPackage: ${entry.name}\nVersion: ${entry.version}\n${rule}\n\n`);
    if (entry.stated !== undefined) {
      const { spdx, author, repository } = entry.stated;
      out.push(`Licence: ${spdx} (stated in package.json; no licence file in the package)\n`);
      out.push(`Author: ${author}\nRepository: ${repository}\n\n`);
    }
    for (const file of entry.files) {
      const text = file.text.endsWith("\n") ? file.text : `${file.text}\n`;
      out.push(`--- ${file.name}\n\n${text}\n`);
    }
  }
  return out.join("");
}

function main(argv) {
  const { values } = parseArgs({
    args: argv,
    options: {
      root: { type: "string", default: "." },
      modules: { type: "string" },
      out: { type: "string" },
    },
  });
  const root = resolve(values.root);
  const modulesDir = resolve(values.modules ?? join(root, "node_modules"));
  const lock = JSON.parse(readFileSync(join(root, "package-lock.json"), "utf8"));
  if (lock.packages === undefined) {
    throw new Error(
      "package-lock.json has no packages section (lockfile version 2 or 3 is required)",
    );
  }
  const entries = collectNotices(lock, modulesDir);
  const text = renderNotices(
    entries,
    "Third-party notices for the npm packages in the Events Bridge dashboard",
  );
  if (values.out === undefined) {
    process.stdout.write(text);
  } else {
    writeFileSync(resolve(values.out), text);
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    main(process.argv.slice(2));
  } catch (error) {
    process.stderr.write(`notices: ${error.message}\n`);
    process.exitCode = 1;
  }
}
