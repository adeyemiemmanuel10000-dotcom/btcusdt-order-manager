"""Read-after-write basket cleanup for a dedicated trading account."""
import time

def settle(snapshot, write, root, instrument, stop, check, *, sleep=time.sleep, rounds=60):
    """Close open positions before cancelling pending orders on a basket exit.

    Acknowledgement is not execution. Require a fresh snapshot confirming no
    open positions before the first pending cancellation and recheck after
    every write, including late fills. Never repeat uncertain writes blindly.
    A cancel-only request without a basket exit still cancels pending only.
    """
    attempted = set()
    quiet = 0
    for _ in range(rounds):
        s = snapshot()
        check(s)
        if any(r.get('instrument') != instrument for r in s['orders']+s['positions']):
            raise ValueError('Unrelated instrument detected; manual intervention required')
        positions = [('positions',str(r['position_id'])) for r in s['positions']]
        orders = [('orders',str(r['order_id'])) for r in s['orders']]
        # While any position remains open (including ACKed-but-unsettled ones),
        # do not cancel pending orders. Re-evaluate on every snapshot.
        targets = positions if stop.is_set() and positions else orders
        if targets:
            quiet = 0
            fresh = next((target for target in targets if target not in attempted), None)
            if fresh is not None:
                kind,ticket = fresh
                attempted.add(fresh)
                out = write('DELETE',root+'/'+kind+'/'+ticket)
                if out['state'] != 'ACK_ONLY':
                    raise ValueError('Cleanup write uncertain; inspect terminal')
        else:
            quiet += 1
            if quiet >= 5:
                return s
        sleep(.5)
    raise ValueError('Unresolved basket exposure; inspect terminal immediately')

# Faster cancellation uses the same conservative pacing and bounded in-flight
# limit as pending submission. Position-first exit semantics are preserved.
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from threading import Event, Lock, Thread
import os
import fast_submission as fast


def fast_enabled(account):
    # Enable Demo before Live; the Live setting is independent of submission.
    default = 'fast' if account == 'demo' else 'legacy'
    return os.getenv('TOM_' + account.upper() + '_CANCELLATION_MODE', default).lower() == 'fast'


def settle_fast(snapshot, write, fast_write, root, instrument, stop, check,
                *, update=lambda **kwargs: None, sleep=time.sleep, rounds=60,
                interval=fast.INTERVAL, snapshot_timeout=fast.MAX_SNAPSHOT_AGE):
    """Cancel pending tickets with a paced, bounded dispatcher.

    If an exit has been requested, positions still take priority. A fresh
    snapshot monitor prevents new cancellation starts when positions appear,
    data goes stale, or an unrelated instrument is detected. Already sent
    requests are drained, never retried. ACKs must be reconciled in snapshots.
    An ordinary cancel-only request never closes positions unless the existing
    threshold check escalates it to a basket exit.
    """
    attempted = set()
    started = None
    acknowledged = 0

    def checked_snapshot():
        s = snapshot()
        if any(r.get('instrument') != instrument for r in s['orders'] + s['positions']):
            raise ValueError('Unrelated instrument detected; manual intervention required')
        check(s)
        return s

    def is_position_first(s):
        return stop.is_set() and bool(s['positions'])

    def pending_batch(s):
        nonlocal started, acknowledged
        tickets = [str(r['order_id']) for r in s['orders']
                   if ('orders', str(r['order_id'])) not in attempted]
        if not tickets:
            return

        lock = Lock()
        latest = [s, time.monotonic()]
        done, halted = Event(), Event()
        error = []

        def fail(reason):
            with lock:
                if not error:
                    error.append(reason)
                halted.set()

        def allowed():
            with lock:
                if halted.is_set() or done.is_set():
                    return False
                if time.monotonic() - latest[1] > snapshot_timeout:
                    error.append('Account snapshot became stale during cancellation; inspect terminal')
                    halted.set()
                    return False
                return not is_position_first(latest[0])

        gate = fast.Gate(allowed, interval)

        def monitor():
            while not done.is_set():
                try:
                    fresh = checked_snapshot()
                    with lock:
                        if done.is_set():
                            return
                        latest[:] = [fresh, time.monotonic()]
                        # Once a position appears during a basket exit, drain
                        # already-started cancels and go back to position-first.
                        if is_position_first(fresh):
                            halted.set()
                            return
                except Exception:
                    if not done.is_set():
                        fail('Account monitoring unavailable during cancellation; inspect terminal')
                    return
                done.wait(.05)

        watcher = Thread(target=monitor, name='tom-cancel-monitor', daemon=True)
        watcher.start()

        def cancel_one(ticket):
            nonlocal started
            def before_send():
                nonlocal started
                gate.before_send()
                with lock:
                    if halted.is_set() or done.is_set() or is_position_first(latest[0]):
                        raise fast.SubmissionAborted()
                    if not any(str(r['order_id']) == ticket for r in latest[0]['orders']):
                        raise fast.SubmissionAborted()
                    # Mark only at the transport boundary; never retry a
                    # request once the broker may have received it.
                    attempted.add(('orders', ticket))
                    if started is None:
                        started = time.monotonic()
            try:
                out = fast_write('DELETE', root + '/orders/' + ticket, before_send)
            except fast.SubmissionAborted:
                return None
            except Exception:
                fail('Cleanup write uncertain; inspect terminal')
                raise
            if out.get('state') != 'ACK_ONLY':
                fail('Cleanup write uncertain; inspect terminal')
            return out

        try:
            with ThreadPoolExecutor(max_workers=fast.MAX_IN_FLIGHT,
                                    thread_name_prefix='tom-cancel') as pool:
                waiting = {}
                index = 0
                while waiting or (index < len(tickets) and allowed()):
                    while index < len(tickets) and len(waiting) < fast.MAX_IN_FLIGHT and allowed():
                        ticket = tickets[index]
                        waiting[pool.submit(cancel_one, ticket)] = ticket
                        index += 1
                    if not waiting:
                        break
                    completed, _ = wait(tuple(waiting), timeout=.025, return_when=FIRST_COMPLETED)
                    for future in completed:
                        waiting.pop(future)
                        try:
                            result = future.result()
                        except Exception:
                            fail('Cleanup write uncertain; inspect terminal')
                            continue
                        if result is not None and result.get('state') == 'ACK_ONLY':
                            acknowledged += 1
                            update(cancellation_acknowledged=acknowledged,
                                   cancellation_seconds=round(time.monotonic()-started, 3))
        finally:
            done.set()
            # Snapshot reads use a short timeout in the calling engine.
            # Do not let the next phase race against the prior monitor.
            watcher.join()
        if error:
            raise ValueError(error[0])

    quiet = 0
    for _ in range(rounds):
        s = checked_snapshot()
        positions = [('positions', str(r['position_id'])) for r in s['positions']]
        orders = [('orders', str(r['order_id'])) for r in s['orders']]
        targets = positions if is_position_first(s) else orders
        if targets:
            quiet = 0
            if is_position_first(s):
                fresh = next((target for target in positions if target not in attempted), None)
                if fresh is not None:
                    kind, ticket = fresh
                    attempted.add(fresh)
                    out = write('DELETE', root + '/' + kind + '/' + ticket)
                    if out['state'] != 'ACK_ONLY':
                        raise ValueError('Cleanup write uncertain; inspect terminal')
            else:
                pending_batch(s)
        else:
            quiet += 1
            if quiet >= 5:
                if started is not None:
                    update(cancellation_verified_seconds=round(time.monotonic()-started, 3))
                return s
        sleep(.5)
    raise ValueError('Unresolved basket exposure; inspect terminal immediately')
