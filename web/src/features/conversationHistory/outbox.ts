import { api } from "../../api";
import { APIError } from "../../httpError";
import { newIdentity } from "../../identity";
import { SnapshotStore } from "../../snapshotStore";
import type { HistoryEvent } from "./types";

// A send the server has not shown in the history yet.
// - queued: waits for the sends before it (admissions go one at a time, in
//   click order);
// - sending: its POST is out;
// - admitted: the 202 came back (one tick); the row waits for its event;
// - unconfirmed: the outcome of the POST is unknown (lost answer, timeout,
//   server error). It may be admitted already or later, so the sends after
//   it wait; Retry repeats the same request with the same key.
// - refused: the server refused it; Retry repeats it. Edit puts the text
//   back into the field, only when no attempt of it had an unknown outcome
//   (an earlier attempt could still be admitted under its key).
export type SendPhase = "queued" | "sending" | "admitted" | "unconfirmed" | "refused";

export type PendingSend = {
  // localKey is the row's render key, kept when the stored row takes over.
  localKey: string;
  key: string;
  ref: string;
  text: string;
  at: string;
  phase: SendPhase;
  messageID?: string;
  problem?: string;
  // uncertain: an attempt had an unknown outcome; a later refusal does not
  // prove the message was never admitted.
  uncertain?: boolean;
};

type Outbox = {
  draft: string;
  sends: PendingSend[];
  // aliases: the render key of a stored message that replaced a pending row.
  aliases: ReadonlyMap<string, string>;
};

const sendTimeoutMs = 15_000;
// Kept aliases: enough for the rows a feed shows near its end.
const aliasLimit = 200;

export class ConversationOutbox extends SnapshotStore<Outbox> {
  private posting = false;

  constructor(private readonly id: string) {
    super({ draft: "", sends: [], aliases: new Map() });
  }

  edit(draft: string) {
    this.update({ draft });
  }

  // send freezes the draft into a pending row at once and clears the field.
  send() {
    const { draft, sends } = this.getSnapshot();
    if (!draft.trim()) return;
    const ref = newIdentity();
    const send: PendingSend = {
      localKey: `${this.id}:local:${ref}`, key: newIdentity(), ref, text: draft,
      at: new Date().toISOString(), phase: "queued",
    };
    this.update({ draft: "", sends: [...sends, send] });
    void this.pump();
  }

  retry(localKey: string) {
    const send = this.find(localKey);
    if (!send || (send.phase !== "unconfirmed" && send.phase !== "refused")) return;
    this.change(localKey, { phase: "queued", problem: undefined });
    void this.pump();
  }

  // restore moves a refused send's text back into the field (after what is
  // there) and drops its row. Its key is never used again.
  restore(localKey: string) {
    const send = this.find(localKey);
    if (!send || send.phase !== "refused" || send.uncertain) return;
    const { draft, sends } = this.getSnapshot();
    this.update({
      draft: draft.trim() ? `${draft}\n${send.text}` : send.text,
      sends: sends.filter(item => item.localKey !== localKey),
    });
  }

  // reconcile hands pending rows over to their stored user.input events,
  // matched by the client's reference or by the message ID of the 202,
  // whichever arrives first. History is authoritative: a later answer or
  // failure of that POST changes nothing.
  reconcile(events: readonly HistoryEvent[]) {
    const { sends, aliases } = this.getSnapshot();
    if (!sends.length) return;
    const { waiting: remaining, aliases: next } = matchPendingSends(sends, events, aliases);
    if (remaining.length === sends.length) return;
    while (next.size > aliasLimit) next.delete(next.keys().next().value!);
    this.update({ sends: remaining, aliases: next });
    void this.pump();
  }

  private find(localKey: string) {
    return this.getSnapshot().sends.find(send => send.localKey === localKey);
  }

  private change(localKey: string, patch: Partial<PendingSend>) {
    const sends = this.getSnapshot().sends;
    if (!sends.some(send => send.localKey === localKey)) return false;
    this.update({ sends: sends.map(send => send.localKey === localKey ? { ...send, ...patch } : send) });
    return true;
  }

  // pump posts the first send that waits, one POST at a time. An unconfirmed
  // send holds the ones after it until it is resolved.
  private async pump() {
    if (this.posting) return;
    const head = this.getSnapshot().sends.find(send => send.phase !== "admitted" && send.phase !== "refused");
    if (!head || head.phase !== "queued") return;
    this.posting = true;
    this.change(head.localKey, { phase: "sending" });
    let patch: Partial<PendingSend>;
    try {
      const response = await api.sendConversationMessage(this.id, head.text, head.key, head.ref, AbortSignal.timeout(sendTimeoutMs));
      const messageID = response?.message?.id;
      patch = messageID ? { phase: "admitted", messageID } : unconfirmed;
    } catch (reason) {
      patch = refusal(reason) ?? unconfirmed;
    } finally {
      this.posting = false;
    }
    // A row the history took over meanwhile is gone: nothing to change.
    this.change(head.localKey, patch);
    void this.pump();
  }
}

const unconfirmed: Partial<PendingSend> = { phase: "unconfirmed", problem: "Not confirmed. It may still arrive.", uncertain: true };

// refusal: the server answered that it did not take the message. Capacity
// (429) is a refusal too: nothing was admitted, a retry may be. Anything
// else (a lost answer, a timeout, 408, 5xx, a sign-in or permission answer
// that never reached the conversation) leaves the outcome unknown.
function refusal(reason: unknown): Partial<PendingSend> | undefined {
  if (!(reason instanceof APIError) || reason.status < 400 || reason.status >= 500 ||
    [401, 403, 408].includes(reason.status)) return undefined;
  return { phase: "refused", problem: reason.message || "Not sent." };
}

// matchPendingSends pairs pending sends with their stored user.input events:
// by the client's reference, or by the message ID of the 202. A matched send
// becomes an alias (the stored message keeps the send's render key); the
// rest still wait. The text is never compared.
export function matchPendingSends(sends: readonly PendingSend[], events: readonly HistoryEvent[], aliases: ReadonlyMap<string, string>) {
  const byRef = new Map<string, string>();
  const stored = new Set<string>();
  for (const event of events) {
    if (event.type !== "user.input") continue;
    const messageID = typeof event.data?.message_id === "string" ? event.data.message_id : undefined;
    if (!messageID) continue;
    stored.add(messageID);
    if (typeof event.data?.client_ref === "string") byRef.set(event.data.client_ref, messageID);
  }
  const matched = new Map(aliases);
  const waiting = sends.filter(send => {
    const messageID = byRef.get(send.ref) ?? (send.messageID && stored.has(send.messageID) ? send.messageID : undefined);
    if (!messageID || matched.has(messageID)) return true;
    matched.set(messageID, send.localKey);
    return false;
  });
  return { waiting, aliases: matched };
}

export function outboxFor(outboxes: Map<string, ConversationOutbox>, id: string) {
  let outbox = outboxes.get(id);
  if (!outbox) {
    outbox = new ConversationOutbox(id);
    outboxes.set(id, outbox);
  }
  return outbox;
}
