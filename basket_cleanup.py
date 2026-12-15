"""Read-after-write basket cleanup for a dedicated trading account."""
import time

def settle(snapshot, write, root, instrument, stop, check, *, sleep=time.sleep, rounds=30):
    """Never repeat an acknowledged or ambiguous DELETE blindly.
    Discover late tickets, require five consecutive clean snapshots.
    Raise on unresolved exposure rather than reporting success.
    """
    attempted=set()
    quiet=0
    for _ in range(rounds):
        s=snapshot()
        check(s)
        if any(r.get('instrument') != instrument for r in s['orders']+s['positions']):
            raise ValueError('Unrelated instrument detected; manual intervention required')
        targets=[('orders',str(r['order_id'])) for r in s['orders']]
        if stop.is_set():
            targets += [('positions',str(r['position_id'])) for r in s['positions']]
        if targets:
            quiet=0
            for kind,ticket in targets:
                key=(kind,ticket)
                if key in attempted:
                    continue
                attempted.add(key)
                out=write('DELETE',root+'/'+kind+'/'+ticket)
                if out['state']!='ACK_ONLY':
                    raise ValueError('Cleanup write uncertain; inspect terminal')
        else:
            quiet+=1
            if quiet>=5:
                return s
        sleep(1)
    raise ValueError('Unresolved basket exposure; inspect terminal immediately')
