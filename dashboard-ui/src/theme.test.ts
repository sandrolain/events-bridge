import { describe, expect, it } from "vitest";
import logoDark from "./assets/logo-dark.svg?raw";
import logoLight from "./assets/logo-light.svg?raw";
import { teal, tokens } from "./theme";

function luminance(hex: string) {
  const [r, g, b] = [1, 3, 5]
    .map((start) => parseInt(hex.slice(start, start + 2), 16) / 255)
    .map((value) => (value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r! + 0.7152 * g! + 0.0722 * b!;
}

function contrast(a: string, b: string) {
  const [high, low] = [luminance(a), luminance(b)].sort((x, y) => y - x);
  return (high! + 0.05) / (low! + 0.05);
}

describe.each(["light", "dark"] as const)("%s theme", (scheme) => {
  const t = tokens[scheme];

  it.each([
    ["text", "bg"],
    ["text", "surface"],
    ["text-muted", "bg"],
    ["text-muted", "surface"],
    ["accent", "bg"],
    ["accent", "surface"],
    ["terminal-text", "terminal-bg"],
    ["terminal-muted", "terminal-bg"],
    ["terminal-error", "terminal-bg"],
  ] as const)("keeps %s readable on %s", (foreground, background) => {
    expect(contrast(t[foreground], t[background])).toBeGreaterThanOrEqual(4.5);
  });

  it.each(["logo-flow", "logo-runner"] as const)("keeps %s visible", (part) => {
    expect(contrast(t[part], t.bg)).toBeGreaterThanOrEqual(3);
  });

  it("draws the logo file with the theme colours", () => {
    const file = scheme === "light" ? logoLight : logoDark;
    expect(file).toContain(`stroke="${t["logo-flow"]}"`);
    expect(file).toContain(`fill="${t["logo-runner"]}"`);
  });
});

it("keeps the primary button readable in both themes", () => {
  expect(contrast("#ffffff", teal[8])).toBeGreaterThanOrEqual(4.5);
  expect(contrast("#000000", teal[4])).toBeGreaterThanOrEqual(4.5);
});
