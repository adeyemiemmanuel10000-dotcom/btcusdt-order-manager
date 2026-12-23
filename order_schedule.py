"""Persistent, one-shot scheduling for TOM's existing pending-order engines."""
import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from threading import Event, Thread

from fastapi import HTTPException, Request
from pydantic import BaseModel, Field

PREPARE_SECONDS = 6
LATE_SECONDS = 3
ACTIVE = ('SCHEDULED', 'PREPARING')


class ScheduleAborted(Exception):
    """No order has been submitted; the scheduled entry was abandoned."""


class ScheduleRequest(BaseModel):
    execute_at: datetime
    config: dict = Field(default_factory=dict)
    confirm: bool = False


class CancelRequest(BaseModel):
    id: str


def now():
    return time.time()


@contextmanager
def db():
    folder = Path(os.getenv('APP_DATA_DIR', '/data'))
    if not folder.is_dir():
        raise OSError('Schedule storage unavailable')
    path = folder / 'tom_order_schedule.sqlite3'
    conn = sqlite3.connect(path, timeout=5)
    conn.row_factory = sqlite3.Row
    try:
        os.chmod(path, 0o600)
        conn.execute('''CREATE TABLE IF NOT EXISTS schedules (
            account TEXT PRIMARY KEY, id TEXT NOT NULL, due REAL NOT NULL,
            config TEXT NOT NULL, status TEXT NOT NULL, reason TEXT NOT NULL,
            submitted REAL
        )''')
        conn.commit()
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


def read(account):
    with db() as conn:
        row = conn.execute('SELECT * FROM schedules WHERE account=?', (account,)).fetchone()
    if not row:
        return None
    result = dict(row)
    result['config'] = json.loads(result['config'])
    return result


def change(account, ident, previous, status, reason='', submitted=None):
    """Compare-and-set: cancellation and first submission are mutually exclusive."""
    with db() as conn:
        return conn.execute('''UPDATE schedules SET status=?,reason=?,submitted=?
            WHERE account=? AND id=? AND status=?''',
            (status, reason, submitted, account, ident, previous)).rowcount == 1


def public(account):
    row = read(account)
    return {'schedule': row, 'server_now': now()}


def create(account, config, execute_at):
    if execute_at.tzinfo is None or execute_at.utcoffset() is None:
        raise HTTPException(422, 'Select an explicit UTC or Nigeria time zone')
    due = execute_at.timestamp()
    if execute_at.microsecond or due < now() + PREPARE_SECONDS + 2 or due > now() + 86400 * 30:
        raise HTTPException(422, 'Choose a whole-second time 8 seconds to 30 days in the future')
    ident = uuid.uuid4().hex
    with db() as conn:
        conn.execute('BEGIN IMMEDIATE')
        row = conn.execute('SELECT status FROM schedules WHERE account=?', (account,)).fetchone()
        if row and row['status'] in ACTIVE:
            raise HTTPException(409, 'Cancel the existing schedule first')
        conn.execute('INSERT OR REPLACE INTO schedules VALUES (?,?,?,?,?,?,NULL)',
            (account, ident, due, config.model_dump_json(), 'SCHEDULED', 'Waiting on server'))
    return public(account)


def cancel_schedule(account, ident):
    if not (change(account, ident, 'SCHEDULED', 'CANCELLED', 'Cancelled before preparation')
            or change(account, ident, 'PREPARING', 'CANCELLED', 'Cancelled before submission')):
        raise HTTPException(409, 'Schedule has already started or changed; check basket status')
    return public(account)


class Timing:
    def __init__(self, account, ident, due):
        self.account, self.id, self.due = account, ident, due
        self.dispatched = False

    def _wait(self, until, stop, cancel):
        while True:
            row = read(self.account)
            if not row or row['id'] != self.id or row['status'] != 'PREPARING':
                raise ScheduleAborted()
            if stop.is_set() or cancel.is_set():
                self.fail('Cancelled by basket controls', 'CANCELLED')
                raise ScheduleAborted()
            delay = until - now()
            if delay <= 0:
                return
            time.sleep(min(delay, .1))

    def before_quote(self, stop, cancel):
        self._wait(self.due - 2, stop, cancel)

    def wait_until_due(self, stop, cancel):
        self._wait(self.due, stop, cancel)

    def before_submit(self, stop, cancel):
        self.wait_until_due(stop, cancel)
        actual = now()
        if actual > self.due + LATE_SECONDS:
            self.fail('Preparation missed the execution window; no order sent', 'MISSED')
            raise ScheduleAborted()
        if not change(self.account, self.id, 'PREPARING', 'DISPATCHED',
                      'Submission started; see basket status for broker responses', actual):
            raise ScheduleAborted()
        self.started_monotonic = time.monotonic()
        self.dispatched = True

    def fail(self, reason, status='FAILED'):
        if not self.dispatched:
            change(self.account, self.id, 'PREPARING', status, reason)


def recover():
    # An interrupted preparation might have reached the broker; never replay it.
    with db() as conn:
        conn.execute("""UPDATE schedules SET status='INTERRUPTED',
            reason='Server restarted during preparation; inspect basket and terminal'
            WHERE status='PREPARING'""")
        conn.execute("""UPDATE schedules SET status='MISSED',
            reason='Server was unavailable at scheduled time; no automatic retry'
            WHERE status='SCHEDULED' AND due<=?""", (now(),))


def tick(starters):
    for account, (model, start) in starters.items():
        row = read(account)
        if not row or row['status'] != 'SCHEDULED' or row['due'] - PREPARE_SECONDS > now():
            continue
        ident, due = row['id'], row['due']
        if now() >= due:
            change(account, ident, 'SCHEDULED', 'MISSED', 'Scheduled time passed; no automatic retry')
            continue
        if not change(account, ident, 'SCHEDULED', 'PREPARING', 'Preparing account and quote'):
            continue
        timing = Timing(account, ident, due)
        try:
            start(model.model_validate(row['config']), timing=timing)
        except Exception:
            timing.fail('Unable to start basket: account busy, disabled, or unavailable')


def install(app, demo, engine, LivePlace):
    starters = {'demo': (demo.Config, demo.start), 'live': (LivePlace, engine.start)}
    stopped = Event()
    thread = None

    def loop():
        while not stopped.is_set():
            try:
                tick(starters)
            except Exception as e:
                print('Schedule polling failed:', type(e).__name__, flush=True)
                stopped.wait(2)
            stopped.wait(.15)

    @app.on_event('startup')
    def startup():
        nonlocal thread
        try:
            recover()
        except Exception as e:
            print('Schedule storage unavailable:', type(e).__name__, flush=True)
            return
        stopped.clear()
        thread = Thread(target=loop, daemon=True, name='tom-order-scheduler')
        thread.start()

    @app.on_event('shutdown')
    def shutdown():
        stopped.set()
        if thread:
            thread.join(timeout=2)

    def checked_mode(account):
        if account not in starters:
            raise HTTPException(404, 'Unknown account')

    @app.get('/schedule/{account}')
    def status(account: str):
        checked_mode(account)
        try:
            return public(account)
        except (OSError, sqlite3.Error):
            raise HTTPException(503, 'Schedule storage unavailable') from None

    @app.post('/schedule/{account}')
    def schedule(account: str, body: ScheduleRequest, req: Request):
        demo.guard(req)
        checked_mode(account)
        if thread is None or not thread.is_alive():
            raise HTTPException(503, 'Schedule worker unavailable')
        if not body.confirm:
            raise HTTPException(400, 'Explicit confirmation required')
        if account == 'live' and not engine.enabled():
            raise HTTPException(403, 'Live execution locked')
        mode = demo if account == 'demo' else engine
        if mode.status()['status'] not in ('IDLE', 'ERROR') or mode.file.exists():
            raise HTTPException(409, 'Existing basket or recovery required')
        if body.config.get('account', account) != account:
            raise HTTPException(422, 'Account mismatch')
        try:
            config = starters[account][0].model_validate({**body.config, 'confirm': True})
            if (config.mode == 'auto' and config.distance is None) or (
                config.mode == 'manual' and (not config.buy_start or not config.sell_start)):
                raise ValueError('Missing entry settings')
        except ValueError:
            raise HTTPException(422, 'Invalid order settings; check entry, lots, SL and TP') from None
        try:
            return create(account, config, body.execute_at)
        except (OSError, sqlite3.Error):
            raise HTTPException(503, 'Schedule storage unavailable') from None

    @app.post('/schedule/{account}/cancel')
    def cancel_route(account: str, body: CancelRequest, req: Request):
        demo.guard(req)
        checked_mode(account)
        try:
            return cancel_schedule(account, body.id)
        except (OSError, sqlite3.Error):
            raise HTTPException(503, 'Schedule storage unavailable') from None
