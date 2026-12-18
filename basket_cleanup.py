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
