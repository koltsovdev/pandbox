import { useEffect, useState } from 'react';
import type { Session } from './api';

// The operation identity and original request time survive phase updates and
// reloads. A legacy record without a timestamp gets a bounded local wait.
export function DeleteSandboxButton({ sandbox, onDelete, className = 'danger' }: {
  sandbox: Session; onDelete: () => void; className?: string;
}) {
  const deleting = Boolean(sandbox.deletion_phase) || ['checking_close', 'deleting'].includes(sandbox.status);
  const [expired, setExpired] = useState(false);
  useEffect(() => {
    setExpired(false);
    if (!deleting) return;
    const requested = Date.parse(sandbox.deletion_requested_at ?? '');
    const remaining = Number.isFinite(requested) ? Math.max(0, requested + 15_000 - Date.now()) : 15_000;
    if (!remaining) { setExpired(true); return; }
    const timer = window.setTimeout(() => setExpired(true), remaining);
    return () => window.clearTimeout(timer);
  }, [sandbox.id, sandbox.operation_id, sandbox.deletion_requested_at, deleting]);
  const force = Boolean(sandbox.deletion_error) || (deleting && expired);
  const label = force ? 'Force delete' : 'Delete sandbox';
  return <button className={className} title={label} disabled={deleting && !force} onClick={onDelete}>{label}</button>;
}
