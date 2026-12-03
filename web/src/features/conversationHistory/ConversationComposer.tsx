import { useLayoutEffect, useRef, useSyncExternalStore } from "react";
import { VoiceControl } from "../voice/VoiceControl";
import type { VoiceController } from "../voice/voiceController";
import { voiceAvailability } from "../voice/voiceSupport";
import { ComposerField } from "./ComposerField";
import type { ConversationOutbox } from "./outbox";

type Props = {
  id: string;
  outbox: ConversationOutbox;
  // ready: the feed can show the pending row a send makes.
  ready: boolean;
  voice?: { controller: VoiceController; openai: boolean };
};

// The field never waits for the server: Send moves the text into a pending
// row of the feed (outbox.ts) and the field is free at once.
export function ConversationComposer({ id, outbox, ready, voice }: Props) {
  const { draft, draftAttachments, attachmentError } = useSyncExternalStore(outbox.subscribe, outbox.getSnapshot);
  const input = useRef<HTMLTextAreaElement>(null);
  const mounted = useRef(false);
  useLayoutEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);
  const paste = (transcript: string) => {
    if (!mounted.current) return false;
    const current = outbox.getSnapshot().draft;
    outbox.edit(current ? current + "\n" + transcript : transcript);
    return true;
  };
  const voiceTarget = `conversation:${id}`;

  return <ComposerField value={draft} onChange={text => outbox.edit(text)} onSend={() => outbox.send()}
    canSend={ready && Boolean(draft.trim() || draftAttachments.length)} label="Message" placeholder="Write a message" inputRef={input}
    attachments={{ selected: draftAttachments, add: files => outbox.attach(files),
      remove: id => outbox.removeAttachment(id), file: id => outbox.draftFile(id) }}
    status={attachmentError && <small className="composer-attachment-status" role="alert">{attachmentError}</small>}
    actions={voice && <VoiceControl controller={voice.controller} availability={voiceAvailability(voice.openai)} conversation
      ready terminalId={voiceTarget}
      capture={() => ({ terminalId: voiceTarget, resource: id, conversation: true, paste, holdFocus: () => () => {} })}
      insert={result => transcript => result.conversation === true && result.resource === id && paste(transcript)}
      onControlAction={() => input.current?.focus()} onControlPointerDown={() => {}} />} />;
}
