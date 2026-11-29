import { useEffect, useId, useRef, useState, type ComponentProps, type ReactNode } from "react";
import { Button } from "./Button";
import "./OptionsPopover.css";

export function OptionsPopover({ label, className, panelClassName, trigger, children, align = "end" }: {
  label: string;
  className?: string;
  panelClassName?: string;
  trigger: ComponentProps<typeof Button> & Record<`data-${string}`, string | boolean | undefined>;
  children: ReactNode;
  align?: "start" | "end";
}) {
  const [open, setOpen] = useState(false);
  const id = useId();
  const container = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    if (!open) return;
    const closeOutside = (event: PointerEvent) => {
      if (event.target instanceof Node && !container.current?.contains(event.target)) setOpen(false);
    };
    document.addEventListener("pointerdown", closeOutside);
    return () => document.removeEventListener("pointerdown", closeOutside);
  }, [open]);

  return <div className={["ui-options-popover", className].filter(Boolean).join(" ")} ref={container}
    onBlur={event => {
      if (event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) setOpen(false);
    }}
    onKeyDown={event => {
      if (event.key !== "Escape" || !open) return;
      event.stopPropagation();
      event.preventDefault();
      setOpen(false);
      button.current?.focus();
    }}>
    <Button {...trigger} ref={button} aria-expanded={open} aria-controls={id} onClick={() => setOpen(value => !value)} />
    <div className={["ui-options-panel", panelClassName].filter(Boolean).join(" ")} id={id}
      data-align={align} role="group" aria-label={label} hidden={!open}>
      {children}
    </div>
  </div>;
}
