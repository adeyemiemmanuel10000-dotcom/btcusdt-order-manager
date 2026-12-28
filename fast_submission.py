"""Bounded pending-order dispatch; one account/batch, no automatic retries.

The legacy engine stays intact. Only the new placement path calls this module.
A broker ACK is not placement confirmation. Stop/cancel and recovery remain
owned by the existing basket worker.
"""
import os
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from threading import Event, Lock, Thread

INTERVAL = .28          # 5 starts span at least 1.12 seconds (quota: 4/sec)
MAX_IN_FLIGHT = 2       # Never enqueue an unbounded batch.
WRITE_TIMEOUT = 3.0     # An ambiguous write is never retried.
SNAPSHOT_TIMEOUT = 2.5
MAX_SNAPSHOT_AGE = 1.5


class SubmissionAborted(Exception):
    """The request has not been submitted to the broker."""


def enabled(account):
    # Stage on Demo first. Opt Live in only after measured Demo validation.
    default = 'fast' if account == 'demo' else 'legacy'
    return os.getenv('TOM_' + account.upper() + '_SUBMISSION_MODE',
                     os.getenv('TOM_SUBMISSION_MODE', default)).lower() == 'fast'


class Gate:
    """Pace at the transport boundary, not when futures are enqueued."""
    def __init__(self, allowed, interval=INTERVAL):
        self.allowed = allowed
        self.interval = interval
        self.lock = Lock()
        self.next = 0.0
        self.first = None

    def before_send(self):
        with self.lock:
            while True:
                if not self.allowed():
                    raise SubmissionAborted()
                now = time.monotonic()
                delay = self.next - now
                if delay <= 0:
                    if self.first is None:
                        self.first = now
                    self.next = now + self.interval
                    return
                time.sleep(min(delay, .025))


def dispatch(rows, *, snapshot, validate, send, record, update, stop, cancel,
             timing=None, interval=INTERVAL):
    """Dispatch a validated plan; monitor snapshots independently of writes.

    send(row, before_send, timing) must call before_send immediately before
    network I/O; no automatic retries. Initial scheduled write is synchronous
    so an unsuccessful schedule claim cannot leak any subsequent writes.
    """
    halted, done = Event(), Event()
    last_snapshot = [time.monotonic()]
    reason_lock = Lock()

    def pause(reason):
        with reason_lock:
            if not halted.is_set():
                update(reason=reason)
                halted.set()

    def allowed():
        if halted.is_set() or stop.is_set() or cancel.is_set():
            return False
        if time.monotonic() - last_snapshot[0] > MAX_SNAPSHOT_AGE:
            pause('Account snapshot became stale; further submissions paused.')
            return False
        return True

    def read_state(first=False):
        data = snapshot()
        if done.is_set():
            return
        validate(data, first)
        last_snapshot[0] = time.monotonic()

    # Mandatory freshly checked initial state, same checks as legacy.
    read_state(True)
    gate = Gate(allowed, interval)

    def monitor():
        while not done.is_set():
            try:
                read_state()
            except Exception:
                if not done.is_set():
                    pause('State monitoring unavailable or unrelated instrument detected; further submissions paused.')
                return
            # Production snapshot already has .55 second REST pacing.
            done.wait(.05)

    thread = Thread(target=monitor, name='tom-fast-basket-monitor', daemon=True)
    thread.start()
    results = {}
    pending = {}

    def send_one(index, row, first_timing=None):
        # The transport itself checks the gate just before the signed request.
        try:
            out = send(row, gate.before_send, first_timing)
        except SubmissionAborted:
            raise
        except Exception:
            pause('Submission failed; outcome uncertain; review terminal before retrying.')
            raise
        # Pause at the worker boundary, before the coordinator can queue more.
        if out['state']!='ACK_ONLY' and not (out['state']=='HTTP_ERROR_RECONCILE' and out.get('http') in (400,422)):
            pause('Uncertain or systemic failure; further submissions paused. Monitoring existing trades.')
        return out

    def finish(index, row, out):
        results[index] = {**row, **out}
        started = gate.first
        if timing is not None and timing.dispatched:
            started = timing.started_monotonic
        record([results[i] for i in sorted(results)],
               round(time.monotonic()-started, 3) if started is not None else 0)
        if out['state']=='HTTP_ERROR_RECONCILE' and out.get('http') in (400,422):
            if not halted.is_set():
                update(reason='Order rejected; continuing remaining submissions')
        elif out['state']!='ACK_ONLY':
            pause('Uncertain or systemic failure; further submissions paused. Monitoring existing trades.')

    try:
        # First dispatch stays synchronous to preserve scheduler semantics.
        if rows and allowed():
            try:
                finish(0, rows[0], send_one(0, rows[0], timing))
            except SubmissionAborted:
                if timing and not timing.dispatched:
                    timing.fail('State or basket guard stopped scheduled submission')
                    from order_schedule import ScheduleAborted
                    raise ScheduleAborted()
            except Exception:
                if timing and not timing.dispatched:
                    raise
                pause('Submission failed; outcome uncertain; review terminal before retrying.')
                finish(0, rows[0], {'state':'UNKNOWN_RECONCILE'})
        elif timing and not timing.dispatched:
            timing.fail('State or basket guard stopped scheduled submission')
            from order_schedule import ScheduleAborted
            raise ScheduleAborted()

        with ThreadPoolExecutor(max_workers=MAX_IN_FLIGHT, thread_name_prefix='tom-pending') as pool:
            index = 1
            while pending or (index < len(rows) and allowed()):
                # No new queued work after a guard or failure.
                while index < len(rows) and len(pending) < MAX_IN_FLIGHT and allowed():
                    row = rows[index]
                    future = pool.submit(send_one, index, row)
                    pending[future] = (index, row)
                    index += 1
                if not pending:
                    break
                completed, _ = wait(tuple(pending), timeout=.025, return_when=FIRST_COMPLETED)
                for future in completed:
                    i,row = pending.pop(future)
                    try:
                        out = future.result()
                    except SubmissionAborted:
                        continue
                    except Exception:
                        out = {'state':'UNKNOWN_RECONCILE'}
                    finish(i,row,out)
        # Existing cleanup sees every submitted/ambiguous order; in-flight
        # operations are drained, not re-sent. No additional placement now.
    finally:
        done.set()
        # A concurrent snapshot may still be returning; it never updates state
        # once done is set. Do not block basket cleanup on a slow read.
        thread.join(timeout=.1)
