"""Bounded pending-order cancellation with position-first basket protection.

The existing sequential position-close path stays intact. Only pending-order
DELETEs use the cancellation gate, and an ACK is never treated as proof that
the order disappeared. No retries of uncertain requests.
"""
import os
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from threading import Event, Lock, Thread
from fast_submission import Gate, SubmissionAborted, INTERVAL, MAX_IN_FLIGHT, MAX_SNAPSHOT_AGE


def enabled(account):
    default = 'fast' if account == 'demo' else 'legacy'
    return os.getenv('TOM_' + account.upper() + '_CANCEL_MODE',
                     os.getenv('TOM_CANCEL_MODE',default)).lower() == 'fast'


def settle_fast(snapshot, write, cancel_write, root, instrument, stop, check,
                *, update=lambda **kw:None, interval=INTERVAL, sleep=time.sleep, rounds=60):
    """Cancel orders rapidly, except while a basket exit has open positions.

    snapshot: rate-limited fresh account read; write: original position DELETE;
    cancel_write(path, before_send): pending DELETE with last-moment gate.
    Wait for all started writes to return, re-read snapshots and require the
    existing five quiet observations. A failed write is never sent again.
    """
    attempts=set()
    acked=set()
    uncertain=set()
    quiet=0
    gate=Gate(lambda: False,interval)
    start=None
    last_response=None
    failed=False

    def inspect(s):
        if any(r.get('instrument') != instrument for r in s['orders']+s['positions']):
            raise ValueError('Unrelated instrument detected; manual intervention required')
        check(s)
        return ([str(r['position_id']) for r in s['positions']],
                [str(r['order_id']) for r in s['orders']])

    def wave(initial_positions, initial_orders, targets):
        nonlocal start,last_response,failed
        lock=Lock()
        halted=Event(); done=Event()
        latest={'positions':initial_positions,'orders':set(initial_orders),'at':time.monotonic()}
        errors=[]

        def pause(reason):
            with lock:
                if not halted.is_set():
                    errors.append(reason)
                    halted.set()

        def allowed():
            with lock:
                if halted.is_set() or done.is_set() or (stop.is_set() and latest['positions']):
                    return False
                stale=time.monotonic()-latest['at']>MAX_SNAPSHOT_AGE
            if stale:
                pause('Cancellation paused: account snapshot stale')
                return False
            return True

        gate.allowed=allowed

        def monitor():
            while not done.is_set():
                try:
                    s=snapshot()
                    if done.is_set(): return
                    with lock:
                        if done.is_set(): return
                        positions,orders=inspect(s)
                        latest.update(positions=positions,orders=set(orders),at=time.monotonic())
                except Exception:
                    if not done.is_set(): pause('Cancellation paused: account state unavailable or unrelated instrument detected')
                    return
                done.wait(.05)

        thread=Thread(target=monitor,name='tom-fast-cancel-monitor',daemon=True)
        thread.start()

        def send(ticket):
            nonlocal start
            def before_send():
                nonlocal start
                gate.before_send()
                with lock:
                    if (halted.is_set() or done.is_set() or
                        (stop.is_set() and latest['positions']) or ticket not in latest['orders']):
                        raise SubmissionAborted()
                    attempts.add(('orders',ticket))
                    if start is None: start=time.monotonic()
            try:
                out=cancel_write(root+'/orders/'+ticket,before_send)
            except SubmissionAborted:
                return None
            except Exception:
                out={'state':'UNKNOWN_RECONCILE'}
            if out.get('state')!='ACK_ONLY':
                pause('Cancellation response uncertain or rejected; further cancellations paused')
            return out

        futures={}
        try:
            with ThreadPoolExecutor(max_workers=MAX_IN_FLIGHT,thread_name_prefix='tom-cancel') as pool:
                index=0
                while futures or (index<len(targets) and allowed()):
                    while index<len(targets) and len(futures)<MAX_IN_FLIGHT and allowed():
                        ticket=targets[index];index+=1
                        futures[pool.submit(send,ticket)]=ticket
                    if not futures: break
                    completed,_=wait(tuple(futures),timeout=.025,return_when=FIRST_COMPLETED)
                    for future in completed:
                        ticket=futures.pop(future)
                        try: out=future.result()
                        except Exception: out={'state':'UNKNOWN_RECONCILE'};pause('Cancellation outcome uncertain')
                        if out is None: continue
                        if out.get('state')=='ACK_ONLY':
                            acked.add(ticket)
                        else: uncertain.add(ticket)
                        last_response=time.monotonic()
                        update(cancel_acknowledged=len(acked),cancel_uncertain=len(uncertain),
                               cancellation_seconds=round(time.monotonic()-start,3) if start is not None else 0)
        finally:
            done.set()
            thread.join(timeout=.1)
        if errors:
            failed=True
            update(reason=errors[0]+'; inspect Exness before retrying')

    update(cancel_acknowledged=0,cancel_uncertain=0,cancellation_seconds=None)
    for _ in range(rounds):
        s=snapshot()
        positions,orders=inspect(s)
        # Position closes deliberately use the original sequential writer.
        # If a late fill appears during cancellation, no more DELETEs are
        # started after it is observed; drain already-started requests, then
        # close positions using fresh snapshots before cancelling again.
        if stop.is_set() and positions:
            quiet=0
            fresh=next((ticket for ticket in positions if ('positions',ticket) not in attempts),None)
            if fresh is not None:
                attempts.add(('positions',fresh))
                out=write('DELETE',root+'/positions/'+fresh)
                if out.get('state')!='ACK_ONLY':
                    raise ValueError('Position close uncertain; inspect terminal')
            sleep(.5)
            continue
        if orders:
            quiet=0
            if failed:
                raise ValueError('Pending cancellation uncertain; inspect terminal')
            targets=[ticket for ticket in orders if ('orders',ticket) not in attempts]
            if targets:
                before=len(attempts)
                wave(positions,orders,targets)
                # Re-read immediately, especially if a position appeared.
                if len(attempts)==before: sleep(.5)
                continue
        else:
            quiet+=1
            if quiet>=5:
                # The broker has confirmed absence in five fresh snapshots.
                # Preserve actual cancellation submission duration separately.
                if start is not None and last_response is not None:
                    update(cancellation_seconds=round(last_response-start,3))
                return s
        sleep(.5)
    raise ValueError('Unresolved basket exposure; inspect terminal immediately')
