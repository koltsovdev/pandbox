import type { ComponentPropsWithRef } from "react";
import "./Input.css";

export type InputProps = ComponentPropsWithRef<"input"> & { unstyled?: boolean };

export function Input({ className, unstyled = false, ...props }: InputProps) {
  return <input {...props} className={unstyled ? className : fieldClassName(className)} />;
}

export function TextArea({ className, ...props }: ComponentPropsWithRef<"textarea">) {
  return <textarea {...props} className={fieldClassName(className)} />;
}

function fieldClassName(className?: string) {
  return ["form-field-control", className].filter(Boolean).join(" ");
}
