import { IconAlertCircle, IconCheck, IconChecks } from "@tabler/icons-react";
import { Button } from "../../ui/Button";
import { DateTime } from "../../ui/DateTime";
import { Tooltip } from "../../ui/Tooltip";
import { humanize, isMessageEvent, textField, type HistoryRow } from "./rows";
import type { HistoryEvent } from "./types";

const deliveryLabels: Record<string, string> = {
  accepted: "Sent and accepted",
  "message.delivered": "Delivered",
  "message.dropped": "Not delivered",
  "message.sending": "Sending",
  "message.unknown": "Delivery unknown",
  "message.requeued": "Queued again",
  "message.edited": "Edited",
};

function deliveryState({ type, data }: HistoryEvent): string | undefined {
  if (type === "message" || (type === "user.input" && textField(data, "message_id"))) return "accepted";
  if (type === "sandbox.message") {
    if (data?.admission === "unconfirmed") return "message.unknown";
    if (data?.admission === "admitted" || data?.direction === "received") return "accepted";
  }
  return Object.hasOwn(deliveryLabels, type) ? type : undefined;
}

export function DeliveryStatus({ row }: { row: HistoryRow }) {
  if (!isMessageEvent(row.event.type)) return null;
  const steps = [row.event, ...row.updates].flatMap(event => {
    const state = deliveryState(event);
    return state ? [{ event, state }] : [];
  });
  const latest = steps.filter(step => step.state !== "message.edited").at(-1)?.state ?? steps[0]?.state;
  if (!latest) return null;

  const delivered = latest === "message.delivered";
  const failed = latest === "message.dropped" || latest === "message.unknown";
  const Icon = failed ? IconAlertCircle : delivered ? IconChecks : IconCheck;
  return <Tooltip position="bottom-end" label={<ul className="history-delivery-steps">
    {steps.map(({ event, state }) => {
      const reason = textField(event.data, "reason");
      return <li key={event.seq}>
        {deliveryLabels[state]}{reason && `: ${humanize(reason)}`} · <DateTime value={event.at} style="time" showZone={false} seconds={false} />
      </li>;
    })}
  </ul>}>
    <Button appearance="icon" variant="secondary" className="history-delivery-status"
      aria-label={deliveryLabels[latest]} data-tone={failed ? "danger" : undefined} data-ticks={failed ? 0 : delivered ? 2 : 1}>
      <Icon size={16} aria-hidden="true" />
    </Button>
  </Tooltip>;
}
