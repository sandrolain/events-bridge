import { Badge } from "@mantine/core";

export function Status({ value }: { value: string }) {
  const colors: Record<string, string> = {
    completed: "teal",
    running: "blue",
    filtered: "gray",
    cancelled: "gray",
    cancelled_before_admission: "gray",
    cancelled_during_drain: "gray",
    failed: "red",
  };
  const color = colors[value.toLowerCase()] ?? "gray";
  return (
    <Badge color={color} variant="light" radius="sm">
      {value.replaceAll("_", " ")}
    </Badge>
  );
}
