import type { EnvironmentProfile, PreparationQueue, PreparationQueueItem } from "../../api";
import { DateTime } from "../../ui/DateTime";
import { Disclosure, DisclosureIndicator } from "../../ui/Disclosure";
import { SettingsGroup } from "../../ui/SettingsGroup";
import { SettingsRow } from "../../ui/SettingsRow";
import { metadata, profileComponentName } from "../new-sandbox/components";
import { preparationStageLabel, queueLabel } from "../new-sandbox/PreparationStatus";

const queueKinds = { tool: "Tool image", workspace_environment: "Profile environment", check: "Check" };
const queueStates = { active: "Active", queued: "Queued", retry: "Waiting to retry", blocked: "Paused" };
const jobNoun = (count: number) => count === 1 ? "job" : "jobs";
export const buildPosition = (position: number) => `#${position} among builds ready to start`;

function queueName(item: PreparationQueueItem, profiles: EnvironmentProfile[]) {
  if (item.component) return [profileComponentName(metadata(item.component, "tools")), item.version].filter(Boolean).join(" ");
  const names = profiles.filter(profile => item.profile_id ? profile.id === item.profile_id
    : item.build_key && profile.desired?.workspace_build_key === item.build_key).map(profile => profile.name).join(", ");
  return names || (item.kind === "workspace_environment" && item.build_key ? `Profile environment (${item.build_key.slice(0, 8)})` : "");
}

function activityLabel(item: PreparationQueueItem | undefined, profiles: EnvironmentProfile[]) {
  if (item?.stage === "claiming") return "Checking queue";
  if (item?.stage === "recovering") return "Recovering…";
  const name = item && queueName(item, profiles);
  return ["Builder busy", name && (item?.kind === "check" ? name : `Building ${name}`),
    preparationStageLabel(item?.stage) || (!name && "Preparing images")].filter(Boolean).join(" · ");
}

function waitingSummary(queue: PreparationQueue, items: PreparationQueueItem[]) {
  if (queue.queue?.omitted) return `Waiting: ${queue.queued_count} ${jobNoun(queue.queued_count)}`;
  const waiting = Object.entries(queueKinds).flatMap(([kind, title]) => {
    const count = items.filter(item => item.kind === kind && item.state === "queued").length;
    return count ? [`${count} ${title.toLowerCase()}${count === 1 ? "" : "s"}`] : [];
  });
  return waiting.length ? `Waiting: ${waiting.join(" · ")}` : "No jobs ready to start";
}

function QueueRow({ item, profiles }: { item: PreparationQueueItem; profiles: EnvironmentProfile[] }) {
  const hint = [queueKinds[item.kind], queueStates[item.state], item.kind === "check" && preparationStageLabel(item.stage),
    item.position && buildPosition(item.position)].filter(Boolean).join(" · ");
  return <SettingsRow label={queueName(item, profiles) || queueKinds[item.kind]}
    hint={<>{hint}{item.retry_at && item.state === "retry" &&
      <> · Next attempt at <DateTime value={item.retry_at} style="time" seconds={false} /></>}</>} />;
}

export function ProfilesQueue({ queue, profiles, now }: { queue?: PreparationQueue; profiles: EnvironmentProfile[]; now: number }) {
  const healthy = queue?.worker_state === "ready";
  const detail = queue?.worker_state !== "unavailable" ? queue?.queue : undefined;
  const current = healthy ? detail?.items.find(item => item.state === "active") : undefined;
  const elapsed = current?.started_at && current.stage !== "claiming" && current.stage !== "recovering"
    ? Math.max(0, Math.floor((now - Date.parse(current.started_at)) / 1000)) : NaN;
  const label = !healthy ? queueLabel(queue) : !detail ? "Queue details unavailable"
    : queue.active_count ? activityLabel(current, profiles) : "Builder free";
  const items = detail?.items.filter(item => item.state !== "active") ?? [];
  const more = Math.max(0, items.length - 3);
  const row = (item: PreparationQueueItem) => <QueueRow key={item.build_key || item.profile_id} item={item} profiles={profiles} />;
  return <section className="profiles-queue-status" aria-label="Preparation queue" data-worker-state={queue?.worker_state ?? "unavailable"}>
    <p><span role="status">{label}</span>{Number.isFinite(elapsed) && <> · {elapsed >= 60 ? `${Math.floor(elapsed / 60)}m ` : ""}{elapsed % 60}s elapsed</>}</p>
    {queue && detail && <>
      <p>{waitingSummary(queue, items)}</p>
      {items.length > 0 && <SettingsGroup>{items.slice(0, 3).map(row)}
        {more > 0 && <Disclosure summary={<SettingsRow as="summary" label={<DisclosureIndicator>{more} more {jobNoun(more)}</DisclosureIndicator>} />}>
          {items.slice(3).map(row)}
        </Disclosure>}
      </SettingsGroup>}
      {detail.omitted > 0 && <p>{detail.omitted} more {jobNoun(detail.omitted)} outside this list</p>}
    </>}
  </section>;
}
