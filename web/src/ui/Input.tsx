import type { ComponentPropsWithRef } from "react";
import "./Input.css";

export type InputProps = ComponentPropsWithRef<"input"> & { unstyled?: boolean };

export function Input({ className, unstyled = false, ...props }: InputProps) {
  return <input {...props} className={unstyled ? className : ["form-field-control", className].filter(Boolean).join(" ")} />;
}
