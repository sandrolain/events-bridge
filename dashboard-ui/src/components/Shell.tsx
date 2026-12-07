import { AppShell, Group, Text, ThemeIcon, Anchor } from "@mantine/core";
import { IconActivityHeartbeat } from "@tabler/icons-react";
import { Link } from "@tanstack/react-router";

export function Shell({ children }: { children: React.ReactNode }) {
  return (
    <AppShell header={{ height: 68 }} padding="lg">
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
          <Anchor component={Link} to="/" c="gray.3" size="sm">
            Overview
          </Anchor>
        </Group>
      </AppShell.Header>
      <AppShell.Main>
        <main className="page">{children}</main>
      </AppShell.Main>
    </AppShell>
  );
}
