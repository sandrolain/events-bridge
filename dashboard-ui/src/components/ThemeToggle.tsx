import { ActionIcon, useComputedColorScheme, useMantineColorScheme } from "@mantine/core";
import { useColorScheme } from "@mantine/hooks";
import { IconMoon, IconSun } from "@tabler/icons-react";

/** Shows the other theme, following the system again when both agree. */
export function ThemeToggle() {
  const { setColorScheme } = useMantineColorScheme();
  const current = useComputedColorScheme("dark", { getInitialValueInEffect: false });
  const system = useColorScheme("dark", { getInitialValueInEffect: false });
  const next = current === "dark" ? "light" : "dark";

  return (
    <ActionIcon
      variant="default"
      size="lg"
      aria-label={`Switch to ${next} theme`}
      onClick={() => setColorScheme(next === system ? "auto" : next)}
    >
      {current === "dark" ? <IconSun size={18} /> : <IconMoon size={18} />}
    </ActionIcon>
  );
}
