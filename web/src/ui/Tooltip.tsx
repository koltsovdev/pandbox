import { Tooltip as MantineTooltip, type TooltipProps } from "@mantine/core";
import type { ComponentPropsWithRef } from "react";
import "./Tooltip.css";

type Props = Pick<TooltipProps, "children" | "label" | "opened" | "position" | "middlewares"> & {
  variant?: "action";
  shortcut?: readonly string[];
};

export function Tooltip({ position = "top", label, variant, shortcut, ...props }: Props) {
  const action = variant === "action";
  return (
    <MantineTooltip
      {...props}
      label={shortcut?.length ? <>{label} <span className="ui-tooltip-shortcut">
        {shortcut.map(key => <kbd key={key}>{key}</kbd>)}
      </span></> : label}
      classNames={{ tooltip: action ? "ui-tooltip ui-tooltip-action" : "ui-tooltip" }}
      position={position}
      withArrow={action}
      arrowPosition="center"
      arrowSize={action ? 8 : undefined}
      offset={action ? 4 : undefined}
      inline
      interactive={!action}
      multiline
      events={{ hover: true, focus: true, touch: !action }}
    />
  );
}

// TooltipSurface lets a custom anchor position a readout using the shared theme.
export function TooltipSurface({ className, ...props }: ComponentPropsWithRef<"div">) {
  return <div {...props} className={["ui-tooltip", className].filter(Boolean).join(" ")} />;
}
