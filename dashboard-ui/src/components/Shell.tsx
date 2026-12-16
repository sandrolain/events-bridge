import { AppShell, Group, Text, ThemeIcon, Anchor, Burger } from "@mantine/core";
import { IconActivityHeartbeat } from "@tabler/icons-react";
import { Link } from "@tanstack/react-router";
import { useState } from "react";

export function Shell({ children }: { children: React.ReactNode }) {
  const [opened, setOpened] = useState(false);
  return (
    <AppShell
      header={{ height: 68 }}
      navbar={{ width: 220, breakpoint: "sm", collapsed: { mobile: !opened } }}
      padding="lg"
    >
      <AppShell.Header className="topbar">
        <Group h="100%" px="lg" justify="space-between">
          <Group gap="sm">
            <ThemeIcon size={34} radius="md" color="teal">
              <IconActivityHeartbeat size={20} />
            </ThemeIcon>
            <div>
              <Text fw={700} className="brand">
                Events Bridge
              </Text>
              <Text size="xs" c="dimmed">
                OPERATIONS CONSOLE
              </Text>
            </div>
          </Group>
          <Burger
            opened={opened}
            onClick={() => setOpened((value) => !value)}
            hiddenFrom="sm"
            size="sm"
            aria-label="Toggle navigation"
            aria-expanded={opened}
            aria-controls="primary-navigation"
          />
        </Group>
      </AppShell.Header>
      <AppShell.Navbar id="primary-navigation" p="md" className="panel">
        {[
          ["Overview", "/"],
          ["Executions", "/runs"],
          ["Components", "/components"],
        ].map(([label, to]) => (
          <Anchor
            key={to}
            component={Link}
            to={to}
            c="gray.3"
            p="sm"
            onClick={() => setOpened(false)}
            activeProps={{ "aria-current": "page" }}
          >
            {label}
          </Anchor>
        ))}
      </AppShell.Navbar>
      <AppShell.Main>
        <main className="page">{children}</main>
      </AppShell.Main>
    </AppShell>
  );
}
