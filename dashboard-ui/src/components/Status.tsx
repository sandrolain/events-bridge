import { Badge } from "@mantine/core";

export function Status({ value }: { value: string }) {
  const colors: Record<string, string> = {
    succeeded: "teal",
    completed: "teal",
    running: "blue",
    retrying: "gray",
    unknown: "gray",
    failed: "red",
    error: "red",
    timeout: "red",
  };
  const color = colors[value.toLowerCase()] ?? "gray";
  return (
    <Badge color={color} variant="light" radius="sm">
      {value.replaceAll("_", " ")}
    </Badge>
  );
}
