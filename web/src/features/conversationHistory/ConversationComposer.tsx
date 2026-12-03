import { useLayoutEffect, useRef, useState, useSyncExternalStore } from "react";
import { api } from "../../api";
import { APIError } from "../../httpError";
import { newIdentity } from "../../identity";
import { SnapshotStore } from "../../snapshotStore";
import { Button } from "../../ui/Button";
import { Field } from "../../ui/Field";
import { TextArea } from "../../ui/Input";
import { isAuthInterruption } from "../auth/authOutcome";
import { VoiceControl } from "../voice/VoiceControl";
import type { VoiceController } from "../voice/voiceController";
import { voiceAvailability } from "../voice/voiceSupport";

type PendingSend = { key: string; text: string };
type Draft = { text: string; pending?: PendingSend; sending: boolean; problem?: string };
const definitiveRejections = new Set(["invalid_request", "message_too_large", "unsupported_command", "idempotency_conflict"]);
const messageSendTimeoutMs = 15_000;

export class ConversationDraft extends SnapshotStore<Draft> {
  constructor(private readonly id: string) {
    super({ text: "", sending: false });
  }

  edit(text: string) {
    if (this.getSnapshot().pending) return false;
    this.update({ text, problem: undefined });
    return true;
  }

  async send() {
    const { text, sending, pending } = this.getSnapshot();
    if (sending || !text.trim()) return;
    const command = pending ?? { key: newIdentity(), text };
    this.update({ pending: command, sending: true, problem: undefined });
    try {
      const response = await api.sendConversationMessage(this.id, command.text, command.key, AbortSignal.timeout(messageSendTimeoutMs));
      if (!response?.message?.id) throw new Error("Message admission was not confirmed");
      this.update({ text: "", pending: undefined, sending: false });
    } catch (reason) {
      const rejected = reason instanceof APIError && !isAuthInterruption(reason) &&
        reason.status >= 400 && reason.status < 500 && reason.status !== 408 &&
        (!pending || definitiveRejections.has(reason.code ?? ""));
      this.update({
        sending: false,
        pending: rejected ? undefined : command,
        problem: rejected ? reason.message : "Message admission is unconfirmed. Retry with the same draft.",
      });
    }
  }
}

type Props = {
  id: string;
  drafts: Map<string, ConversationDraft>;
  voice?: { controller: VoiceController; openai: boolean };
};

export function ConversationComposer({ id, drafts, voice }: Props) {
  const [draft] = useState(() => {
    const current = drafts.get(id) ?? new ConversationDraft(id);
    drafts.set(id, current);
    return current;
  });
  const { text, pending, sending, problem } = useSyncExternalStore(draft.subscribe, draft.getSnapshot);
  const input = useRef<HTMLTextAreaElement>(null);
  const mounted = useRef(false);
  useLayoutEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);
  const paste = (transcript: string) => {
    if (!mounted.current) return false;
    const current = draft.getSnapshot().text;
    return draft.edit(current ? current + "\n" + transcript : transcript);
  };
  const voiceTarget = `conversation:${id}`;

  return <form className="conversation-composer" onSubmit={event => { event.preventDefault(); void draft.send(); }}>
    <Field label="Send to agent">
      <TextArea ref={input} rows={2} value={text} readOnly={Boolean(pending)} placeholder="Write a message"
        onChange={event => draft.edit(event.currentTarget.value)}
        onKeyDown={event => {
          if (event.key !== "Enter" || event.shiftKey || event.nativeEvent.isComposing || event.keyCode === 229) return;
          event.preventDefault();
          void draft.send();
        }} />
    </Field>
    <div className="conversation-composer-actions">
      {problem && <small role="alert">{problem}</small>}
      {voice && <VoiceControl controller={voice.controller} availability={voiceAvailability(voice.openai)} conversation
        ready={!pending} terminalId={voiceTarget}
        capture={() => pending ? null : { terminalId: voiceTarget, resource: id, conversation: true, paste, holdFocus: () => () => {} }}
        insert={result => transcript => result.conversation === true && result.resource === id && paste(transcript)}
        onControlAction={() => input.current?.focus()} onControlPointerDown={() => {}} />}
      <Button type="submit" touchTarget disabled={sending || !text.trim()}>{sending ? "Sending…" : pending ? "Retry send" : "Send"}</Button>
    </div>
  </form>;
}
