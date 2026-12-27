## Brand

The mark shows several sources flowing into one runner: three streams that join, then a square.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../dashboard-ui/src/assets/logo-dark.svg">
  <img src="../dashboard-ui/src/assets/logo-light.svg" alt="Events Bridge mark" width="96">
</picture>

## Files

| File | Use |
|---|---|
| `dashboard-ui/src/assets/logo-light.svg` | Light backgrounds, and the favicon in a light system theme |
| `dashboard-ui/src/assets/logo-dark.svg` | Dark backgrounds, and the favicon in a dark system theme |
| `dashboard-ui/src/components/Logo.tsx` | The same drawing in the dashboard, coloured by the theme tokens |
| `dashboard-ui/src/theme.ts` | The single source of the colour tokens |

Keep the drawing identical in the three files. Do not stretch it, and leave at least a quarter of its width free around it.

## Colours

The teal and the blue-grey neutrals come from the dashboard. Each token is a `--eb-<name>` CSS variable.

| Token | Role | Light | Dark |
|---|---|---|---|
| `bg` | Page | `#f4f8f8` | `#101a20` |
| `surface` | Cards and panels | `#ffffff` | `#16232a` |
| `text` | Text | `#101a20` | `#e6eef0` |
| `text-muted` | Secondary text | `#4a5e64` | `#9db0b2` |
| `accent` | Labels and charts | `#206f65` | `#7ec9b7` |
| `logo-flow` | The streams of the mark | `#206f65` | `#66c7aa` |
| `logo-runner` | The square of the mark | `#101a20` | `#e3efed` |

Controls use the teal scale of the same file: `#206f65` with white text in the light theme, `#66c7aa` with dark text in the dark theme.

## Accessibility

`dashboard-ui/src/theme.test.ts` fails when a text token drops below a contrast ratio of 4.5:1 on its background, or a part of the mark below 3:1. Status colours always come with a text label, so colour is never the only signal.

The dashboard follows the system theme. The button in the header shows the other theme and remembers the choice.
