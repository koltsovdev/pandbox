import { Tooltip as MantineTooltip, type TooltipProps } from "@mantine/core";
import type { ComponentPropsWithRef } from "react";
import "./Tooltip.css";

export function Tooltip({ position = "top", ...props }: Pick<TooltipProps, "children" | "label" | "opened" | "position" | "middlewares">) {
  return (
    <MantineTooltip
      {...props}
      classNames={{ tooltip: "ui-tooltip" }}
      position={position}
      inline
      interactive
      multiline
      events={{ hover: true, focus: true, touch: true }}
    />
  );
}

// TooltipSurface lets a custom anchor position a readout using the shared theme.
export function TooltipSurface({ className, ...props }: ComponentPropsWithRef<"div">) {
  return <div {...props} className={["ui-tooltip", className].filter(Boolean).join(" ")} />;
}
