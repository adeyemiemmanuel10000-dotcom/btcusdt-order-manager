/* Shared schedule controls for the existing Demo and Live dashboards. */
(() => {
  const e = id => document.getElementById(id);
  const panel = e('schedulePanel'), account = panel.dataset.account;
  const url = '/schedule/' + account;
  let record = null, clockOffset = 0, busy = false, reachable = false;
  let clockSynced = false, dateEdited = false, timeEdited = false, timeInitialized = false;
  const active = () => record && ['SCHEDULED', 'PREPARING'].includes(record.status);
  // Mask the time field without requiring a colon key on mobile.
  const timeInput = e('scheduleTime'), dateInput = e('scheduleDate'), zoneInput = e('scheduleZone');
  dateInput.addEventListener('input', () => { dateEdited = true; });
  dateInput.addEventListener('change', () => { dateEdited = true; });
  timeInput.addEventListener('input', event => {
    timeEdited = true;
    const raw = timeInput.value;
    const caret = timeInput.selectionStart ?? raw.length;
    const digits = raw.replace(/[^0-9]/g, '').slice(0, 6);
    const digitCaret = Math.min(raw.slice(0, caret).replace(/[^0-9]/g, '').length, digits.length);
    const deleting = (event.inputType || '').startsWith('delete');
    let formatted = '';
    for (let i = 0; i < digits.length; i++) {
      if (i === 2 || i === 4) formatted += ':';
      formatted += digits[i];
    }
    // Show the next separator immediately after hours and minutes.
    // Omit a trailing separator on deletion so backspace remains usable.
    if (!deleting && (digits.length === 2 || digits.length === 4)) formatted += ':';
    timeInput.value = formatted;
    let position = 0, seen = 0;
    while (position < formatted.length && seen < digitCaret) {
      if (formatted[position] !== ':') seen++;
      position++;
    }
    if (!deleting && formatted[position] === ':') position++;
    timeInput.setSelectionRange(position, position);
  });
  function localTime(ms, offset) {
    return new Date(ms + offset * 3600000).toISOString().slice(0, 19).replace('T', ' ');
  }
  // Use today's date in the selected zone, not the device's calendar zone.
  // Refresh only untouched dates; a manually chosen day is never overwritten.
  function defaultDate() {
    if (!dateEdited) dateInput.value = localTime(Date.now() + clockOffset, Number(zoneInput.value)).slice(0,10);
  }
  function defaultTime(refresh = false) {
    if (timeEdited || (timeInitialized && !refresh)) return;
    const next = localTime(Date.now() + clockOffset + 60000, Number(zoneInput.value));
    // Retain the existing +1 minute suggestion unless it would cross midnight.
    timeInput.value = next.slice(0,10) === dateInput.value ? next.slice(11) : '';
    timeInitialized = true;
  }
  zoneInput.addEventListener('change', () => {
    defaultDate();
    if (!panel.hidden) defaultTime(true);
  });
  function update() {
    const now = Date.now() + clockOffset;
    e('scheduleCancel').disabled = busy || !reachable || !active();
    e('scheduleSave').disabled = busy || !reachable || active();
    e('scheduleStatus').hidden = !record && reachable;
    if (!reachable) {
      e('scheduleStatus').textContent = 'Schedule connection unavailable — verify before retrying.';
      return;
    }
    if (!record) return;
    const r = record, c = r.config;
    const when = localTime(r.due * 1000, 0) + ' UTC / ' + localTime(r.due * 1000, 1) + ' WAT';
    const remaining = Math.max(0, Math.ceil(r.due - now / 1000));
    const hh = String(Math.floor(remaining / 3600)).padStart(2, '0');
    const mm = String(Math.floor(remaining % 3600 / 60)).padStart(2, '0');
    const ss = String(remaining % 60).padStart(2, '0');
    const mode = c.lot_mode === 'sniper' ? 'Sniper ' + c.sniper_level : 'Normal ' + c.multiplier + '×';
    e('scheduleStatus').textContent = [
      r.status, when, c.instrument + ' · ' + c.count + ' buy + ' + c.count + ' sell · ' + mode,
      'Basket SL ' + c.sl + ' / TP ' + c.tp,
      active() ? 'Countdown: ' + hh + ':' + mm + ':' + ss : '',
      r.submitted ? 'Dispatch started: ' + localTime(r.submitted * 1000, 0) + ' UTC' : '',
      r.reason
    ].filter(Boolean).join('\n');
  }
  function receive(data) {
    const previous = record;
    record = data.schedule; clockOffset = Number(data.server_now) * 1000 - Date.now();
    reachable = true;
    if (record && (!previous || previous.id !== record.id)) panel.hidden = false;
    defaultDate();
    if (!panel.hidden) defaultTime(!clockSynced);
    clockSynced = true;
    update();
  }
  async function poll() {
    if (!busy) {
      try {
        const r = await fetch(url, {cache:'no-store'});
        if (!r.ok) throw Error('Unavailable');
        if (!busy) receive(await r.json());
      } catch (_) { reachable = false; update(); }
    }
    setTimeout(poll, 1000);
  }
  e('scheduleToggle').onclick = () => {
    panel.hidden = !panel.hidden;
    if (!panel.hidden) {
      defaultDate();
      defaultTime();
    }
  };
  e('scheduleSave').onclick = async () => {
    if (busy || !reachable || active()) return;
    const symbol = e('instrument').value, date = e('scheduleDate').value, time = e('scheduleTime').value.trim();
    const zone = e('scheduleZone').value;
    const message = e('scheduleMessage');
    if (!symbol || !date || !/^([01]\d|2[0-3]):[0-5]\d:[0-5]\d$/.test(time)) {
      message.textContent = 'Select an instrument, date and time in HH:MM:SS format.'; return;
    }
    const body = draftBody(symbol, currentDraft());
    const executeAt = date + 'T' + time + (zone === '1' ? '+01:00' : '+00:00');
    if (!confirm('Schedule ' + (account === 'live' ? 'REAL MONEY' : 'DEMO') +
      ' pending orders?\n' + symbol + ': ' + body.count + ' per side\n' +
      date + ' ' + time + (zone === '1' ? ' WAT' : ' UTC') +
      '\nSettings are saved now. Orders will be submitted automatically even if you close this page.')) return;
    busy = true; update(); message.textContent = 'Saving…';
    try {
      const r = await fetch(url, {method:'POST', headers:{'Content-Type':'application/json'},
        body:JSON.stringify({execute_at: executeAt, config:body, confirm:true})});
      const data = await r.json();
      if (!r.ok) throw Error(typeof data.detail === 'string' ? data.detail : 'Invalid schedule');
      receive(data); message.textContent = 'Schedule saved.';
    } catch (err) { message.textContent = err.message + ' — verify status before retrying.'; }
    finally { busy = false; update(); }
  };
  e('scheduleCancel').onclick = async () => {
    if (!active() || busy || !confirm('Cancel this scheduled batch before submission?')) return;
    busy = true; update();
    try {
      const r = await fetch(url+'/cancel', {method:'POST', headers:{'Content-Type':'application/json'},
        body:JSON.stringify({id:record.id})});
      const data = await r.json();
      if (!r.ok) throw Error(typeof data.detail === 'string' ? data.detail : 'Cancel request rejected');
      receive(data); e('scheduleMessage').textContent = 'Schedule cancelled.';
    } catch (err) { e('scheduleMessage').textContent = err.message + ' — verify status.'; }
    finally { busy = false; update(); }
  };
  defaultDate();
  poll();
})();
