import type { ReactNode, Ref } from "react";
import { SendIcon } from "../../WorkspaceIcons";
import { Button } from "../../ui/Button";
import { TextArea } from "../../ui/Input";
import "./ComposerField.css";

export type ComposerFieldProps = {
  value: string;
  onChange: (text: string) => void;
  onSend: () => void;
  canSend: boolean;
  label: string;
  placeholder?: string;
  inputRef?: Ref<HTMLTextAreaElement>;
  actions?: ReactNode;
};

export function ComposerField({ value, onChange, onSend, canSend, label, placeholder, inputRef, actions }: ComposerFieldProps) {
  return <form className="conversation-composer" onSubmit={event => {
    event.preventDefault();
    if (!canSend) return;
    event.currentTarget.querySelector("textarea")?.focus();
    onSend();
  }}>
    <div className="conversation-composer-field">
      <TextArea autoGrow ref={inputRef} aria-label={label} placeholder={placeholder} enterKeyHint="send"
        autoCorrect="off" autoCapitalize="off" autoComplete="off" spellCheck={false}
        value={value} onChange={event => onChange(event.currentTarget.value)}
        onKeyDown={event => {
          if (event.key !== "Enter" || event.nativeEvent.isComposing || event.keyCode === 229) return;
          if (event.altKey) {
            // Chromium does not insert a newline for Alt+Enter in a textarea.
            event.preventDefault();
            const field = event.currentTarget;
            field.setRangeText("\n", field.selectionStart, field.selectionEnd, "end");
            onChange(field.value);
            return;
          }
          if (event.shiftKey) return;
          event.preventDefault();
          event.currentTarget.form?.requestSubmit();
        }} />
      <Button type="submit" appearance="icon" touchTarget aria-label="Send" disabled={!canSend}>
        <SendIcon className="icon" aria-hidden="true" />
      </Button>
    </div>
    {actions && <div className="conversation-composer-actions">{actions}</div>}
  </form>;
}
