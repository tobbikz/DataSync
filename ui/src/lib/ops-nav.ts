export type OpsView = "kafka" | "events";

export function isOpsView(value: string | null): value is OpsView {
  return value === "kafka" || value === "events";
}
