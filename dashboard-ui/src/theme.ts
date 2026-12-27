import { createTheme, type CSSVariablesResolver, type MantineColorsTuple } from "@mantine/core";

/** The brand teal, from the lightest to the darkest shade. */
export const teal: MantineColorsTuple = [
  "#e8f7f3",
  "#d2ede6",
  "#a9dccf",
  "#7ec9b7",
  "#66c7aa",
  "#45b193",
  "#2f9479",
  "#24806a",
  "#206f65",
  "#154a43",
];

/** The blue-grey neutrals of the dark theme, in the order Mantine expects. */
const slate: MantineColorsTuple = [
  "#e6eef0",
  "#c5d5d4",
  "#9db0b2",
  "#7f9496",
  "#2c4149",
  "#22343c",
  "#16232a",
  "#101a20",
  "#0f191f",
  "#0b1115",
];

/** Colour tokens by role. Each one becomes a `--eb-<name>` CSS variable. */
export const tokens = {
  light: {
    bg: "#f4f8f8",
    surface: "#ffffff",
    border: "#d3e0e0",
    text: "#101a20",
    "text-muted": "#4a5e64",
    accent: "#206f65",
    "logo-flow": "#206f65",
    "logo-runner": "#101a20",
    topbar: "rgba(255, 255, 255, 0.9)",
    glow: "rgba(32, 111, 101, 0.1)",
    shadow: "rgba(16, 26, 32, 0.06)",
    "terminal-bg": "#eef3f3",
    "terminal-text": "#24363c",
    "terminal-muted": "#52666b",
    "terminal-error": "#a8321c",
  },
  dark: {
    bg: slate[7],
    surface: slate[6],
    border: "#25363d",
    text: slate[0],
    "text-muted": slate[2],
    accent: teal[3],
    "logo-flow": teal[4],
    "logo-runner": "#e3efed",
    topbar: "rgba(15, 25, 31, 0.9)",
    glow: "rgba(32, 111, 101, 0.19)",
    shadow: "rgba(0, 0, 0, 0.12)",
    "terminal-bg": slate[9],
    "terminal-text": slate[1],
    "terminal-muted": slate[3],
    "terminal-error": "#f0a292",
  },
};

export const theme = createTheme({
  colors: { teal, dark: slate },
  primaryColor: "teal",
  primaryShade: { light: 8, dark: 4 },
  autoContrast: true,
  fontFamily:
    'Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif',
});

function variables(values: Record<string, string>) {
  return Object.fromEntries(Object.entries(values).map(([name, value]) => [`--eb-${name}`, value]));
}

export const cssVariablesResolver: CSSVariablesResolver = () => ({
  variables: {},
  light: {
    ...variables(tokens.light),
    "--mantine-color-body": tokens.light.bg,
    "--mantine-color-text": tokens.light.text,
    "--mantine-color-dimmed": tokens.light["text-muted"],
    // Mantine's default shades are too pale to read as text on a light surface.
    "--mantine-color-teal-light-color": teal[9],
    "--mantine-color-blue-light-color": "#1454a0",
    "--mantine-color-red-light-color": "#a61e1e",
    "--mantine-color-gray-light-color": "#343a40",
    "--mantine-color-yellow-light-color": "#7a4d00",
    "--mantine-color-red-text": "#b02525",
    "--mantine-color-yellow-text": "#855400",
    "--mantine-color-teal-text": teal[8],
  },
  dark: variables(tokens.dark),
});
