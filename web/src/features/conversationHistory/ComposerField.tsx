import { useRef, type ReactNode, type Ref } from "react";
import { PaperclipIcon, SendIcon } from "../../WorkspaceIcons";
import { filesFromTransfer } from "../../attachmentFiles";
import { Button } from "../../ui/Button";
import { TextArea } from "../../ui/Input";
import { Tooltip } from "../../ui/Tooltip";
import { ComposerAttachments, type ComposerAttachmentControls } from "./ComposerAttachments";
import "./ComposerField.css";

export type ComposerFieldProps = {
  value: string;
  onChange: (text: string) => void;
  onSend: () => void;
  canSend: boolean;
  label: string;
  placeholder?: string;
  inputRef?: Ref<HTMLTextAreaElement>;
  attachments?: ComposerAttachmentControls;
  actions?: ReactNode;
  status?: ReactNode;
};

export function ComposerField({ value, onChange, onSend, canSend, label, placeholder, inputRef, attachments, actions, status }: ComposerFieldProps) {
  const picker = useRef<HTMLInputElement>(null);
  const mac = navigator.platform.startsWith("Mac");
  return <form className="conversation-composer" onSubmit={event => {
    event.preventDefault();
    if (!canSend) return;
    event.currentTarget.querySelector("textarea")?.focus();
    onSend();
  }} onKeyDown={event => {
    const modifier = mac ? event.metaKey && !event.ctrlKey : event.ctrlKey && !event.metaKey;
    if (!attachments || event.defaultPrevented || !modifier || event.altKey || event.shiftKey ||
        event.code !== "KeyU" || event.nativeEvent.isComposing || event.keyCode === 229 ||
        !event.currentTarget.contains(event.currentTarget.ownerDocument.activeElement)) return;
    event.preventDefault();
    if (!event.repeat) picker.current?.click();
  }}>
    {attachments && <ComposerAttachments {...attachments} remove={id => {
      attachments.remove(id);
      picker.current?.form?.querySelector("textarea")?.focus();
    }} />}
    <div className="conversation-composer-field">
      <TextArea autoGrow ref={inputRef} aria-label={label} placeholder={placeholder} enterKeyHint="send"
        autoCorrect="off" autoCapitalize="off" autoComplete="off" spellCheck={false}
        value={value} onChange={event => onChange(event.currentTarget.value)}
        onPaste={event => {
          if (!attachments) return;
          const { files } = filesFromTransfer(event.clipboardData);
          if (!files.length) return;
          if (!event.clipboardData.getData("text/plain")) event.preventDefault();
          attachments.add(files);
        }}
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
      <div className="conversation-composer-controls">
        {attachments && <>
          <input type="file" ref={picker} multiple hidden onChange={event => {
            attachments.add(Array.from(event.currentTarget.files ?? []));
            event.currentTarget.value = "";
          }} />
          <Tooltip label="Attach files" shortcut={[mac ? "⌘" : "Ctrl", "U"]} variant="action">
            <Button appearance="icon" touchTarget aria-label="Attach files" aria-keyshortcuts={mac ? "Meta+U" : "Control+U"}
              onClick={() => picker.current?.click()}>
              <PaperclipIcon className="icon" aria-hidden="true" />
            </Button>
          </Tooltip>
        </>}
        <div className="conversation-composer-send-controls">
          {actions}
          <Tooltip label="Send" shortcut={["Enter"]} variant="action">
            <Button type="submit" appearance="icon" touchTarget aria-label="Send" disabled={!canSend}>
              <SendIcon className="icon" aria-hidden="true" />
            </Button>
          </Tooltip>
        </div>
      </div>
    </div>
    {status}
  </form>;
}
