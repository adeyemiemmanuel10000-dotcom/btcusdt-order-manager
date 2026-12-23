from decimal import Decimal
from typing import Literal
MAX_ORDERS_PER_SIDE = 20
Multiplier = Literal[1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072, 262144, 524288]
def lot_size(index, multiplier=1):
    if multiplier not in (1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072, 262144, 524288) or not 0 <= index < MAX_ORDERS_PER_SIDE:
        raise ValueError('Invalid lot multiplier or order index')
    return Decimal('.01') * 2**(index//2) * multiplier

def validate_volumes(rows, conditions):
    lo, hi, step = (Decimal(str(conditions[k])) for k in ('volume_min','volume_max','volume_step'))
    if not (0 < lo <= hi and step > 0): raise ValueError('Invalid volume conditions')
    for r in rows:
        v = Decimal(r['volume'])
        if not lo <= v <= hi or (v-lo)%step: raise ValueError('Volume not supported by instrument')


def sniper_lot_size(level):
    if type(level) is not int or not 1 <= level <= 20:
        raise ValueError('Sniper level must be between 1 and 20')
    return Decimal('0.10') * level


def calculate_lot(index, mode='normal', multiplier=1, sniper_level=1):
    if mode == 'normal':
        return lot_size(index, multiplier)
    if mode == 'sniper':
        if not 0 <= index < MAX_ORDERS_PER_SIDE:
            raise ValueError('Invalid order index')
        return sniper_lot_size(sniper_level)
    raise ValueError('Invalid lot mode')

