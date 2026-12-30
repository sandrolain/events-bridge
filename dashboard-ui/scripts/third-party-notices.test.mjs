import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import {
  collectNotices,
  isLicenceFile,
  productionPackages,
  renderNotices,
} from "./third-party-notices.mjs";

const scratch = mkdtempSync(join(tmpdir(), "notices-test-"));
afterAll(() => rmSync(scratch, { recursive: true, force: true }));

function writePackage(modules, dir, manifest, files = {}) {
  const path = join(modules, dir);
  mkdirSync(path, { recursive: true });
  writeFileSync(join(path, "package.json"), JSON.stringify(manifest));
  for (const [name, text] of Object.entries(files)) {
    writeFileSync(join(path, name), text);
  }
}

describe("isLicenceFile", () => {
  it.each([
    ["LICENSE", true],
    ["licence.txt", true],
    ["LICENSE-MIT", true],
    ["COPYING.LESSER", true],
    ["NOTICE.md", true],
    ["license.js", false],
    ["LICENSES", false],
    ["README.md", false],
  ])("%s -> %s", (name, want) => {
    expect(isLicenceFile(name)).toBe(want);
  });
});

describe("productionPackages", () => {
  const lock = {
    lockfileVersion: 3,
    packages: {
      "": {
        dependencies: { a: "1" },
        devDependencies: { d: "1" },
      },
      "node_modules/a": { version: "1.0.0", dependencies: { b: "1", c: "2" } },
      "node_modules/b": { version: "1.0.0" },
      "node_modules/a/node_modules/c": { version: "2.0.0", dependencies: { b: "1" } },
      "node_modules/c": { version: "1.0.0", dev: true },
      "node_modules/d": { version: "1.0.0", dev: true, dependencies: { e: "1" } },
      "node_modules/e": { version: "1.0.0", dev: true },
    },
  };

  it("follows nested resolution and skips dev-only packages", () => {
    expect(productionPackages(lock)).toEqual([
      "node_modules/a",
      "node_modules/a/node_modules/c",
      "node_modules/b",
    ]);
  });
});

describe("collectNotices", () => {
  const modules = join(scratch, "node_modules");
  writePackage(
    modules,
    "with-licence",
    { name: "with-licence", version: "1.0.0", license: "MIT" },
    {
      LICENSE: "licence text\n",
      "README.md": "not a licence\n",
    },
  );
  writePackage(modules, "stated-only", { name: "stated-only", version: "2.0.0", license: "ISC" });
  writePackage(modules, "no-licence", { name: "no-licence", version: "3.0.0", license: "MIT" });

  const lock = (...names) => ({
    packages: {
      "": { dependencies: Object.fromEntries(names.map((n) => [n, "*"])) },
      ...Object.fromEntries(names.map((n) => [`node_modules/${n}`, { version: "*" }])),
    },
  });
  const exceptions = {
    "stated-only@2.0.0": {
      spdx: "ISC",
      author: "A <a@example.com>",
      repository: "https://example.com/r",
    },
  };

  it("includes the licence text and the reviewed SPDX exception", () => {
    const entries = collectNotices(lock("with-licence", "stated-only"), modules, exceptions);
    expect(entries.map((e) => e.name)).toEqual(["stated-only", "with-licence"]);
    expect(entries[1].files).toEqual([{ name: "LICENSE", text: "licence text\n" }]);
    expect(entries[0].stated).toEqual(exceptions["stated-only@2.0.0"]);
  });

  it("fails and names a package without licence file or exception", () => {
    expect(() => collectNotices(lock("no-licence"), modules, exceptions)).toThrow(
      "no licence file for no-licence@3.0.0",
    );
  });

  it("does not accept an exception whose SPDX id differs from package.json", () => {
    const wrong = { "stated-only@2.0.0": { ...exceptions["stated-only@2.0.0"], spdx: "MIT" } };
    expect(() => collectNotices(lock("stated-only"), modules, wrong)).toThrow("stated-only@2.0.0");
  });
});

describe("renderNotices", () => {
  it("writes the entries in the order given", () => {
    const entries = [
      { name: "a", version: "1.0.0", files: [{ name: "LICENSE", text: "no newline" }] },
      { name: "b", version: "1.0.0", files: [] },
    ];
    const text = renderNotices(entries, "title");
    expect(text.indexOf("Package: a")).toBeLessThan(text.indexOf("Package: b"));
    expect(text).toContain("--- LICENSE\n\nno newline\n");
    expect(renderNotices(entries, "title")).toBe(text);
  });
});
