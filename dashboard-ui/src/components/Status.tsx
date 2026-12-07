import { Badge } from "@mantine/core";

export function Status({ value }: { value: string }) {
  const color =
    value === "succeeded" || value === "completed"
      ? "teal"
      : value === "running"
        ? "blue"
        : value === "unknown"
          ? "gray"
          : "red";
  return (
    <Badge color={color} variant="light" radius="sm">
      {value.replaceAll("_", " ")}
    </Badge>
  );
}
