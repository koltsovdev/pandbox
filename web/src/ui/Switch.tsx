import type { ComponentPropsWithRef } from "react";
import "./Switch.css";

type SwitchProps = Omit<ComponentPropsWithRef<"input">, "type" | "role">;

export function Switch({ className, ...props }: SwitchProps) {
  return <input {...props} className={["account-switch", className].filter(Boolean).join(" ")} type="checkbox" role="switch" />;
}
