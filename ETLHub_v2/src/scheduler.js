'use strict';

const formatterCache = new Map();

function getFormatter(timeZone) {
  let fmt = formatterCache.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      weekday: 'short',
      hour12: false,
    });
    formatterCache.set(timeZone, fmt);
  }
  return fmt;
}

function getZonedParts(date, timeZone) {
  const fmt = getFormatter(timeZone);
  const parts = {};
  for (const p of fmt.formatToParts(date)) {
    parts[p.type] = p.value;
  }
  const weekdayMap = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
  const hour = Number(parts.hour) % 24;
  return {
    year: Number(parts.year),
    month: Number(parts.month),
    day: Number(parts.day),
    hour,
    minute: Number(parts.minute),
    second: Number(parts.second),
    dow: weekdayMap[parts.weekday] ?? 0,
    minuteKey: `${parts.year}-${parts.month}-${parts.day} ${String(hour).padStart(2, '0')}:${parts.minute}`,
    hhmm: `${String(hour).padStart(2, '0')}:${parts.minute}`,
  };
}

function parseCronField(field, min, max) {
  const values = new Set();
  const str = String(field || '*').trim();
  for (const token of str.split(',')) {
    const part = token.trim();
    if (!part) continue;
    const [rangePart, stepPart] = part.split('/');
    const step = stepPart ? Math.max(1, parseInt(stepPart, 10)) : 1;

    let start = min;
    let end = max;
    if (rangePart !== '*' && rangePart !== '') {
      if (rangePart.includes('-')) {
        const [a, b] = rangePart.split('-').map((n) => parseInt(n, 10));
        start = Number.isNaN(a) ? min : a;
        end = Number.isNaN(b) ? max : b;
      } else {
        const n = parseInt(rangePart, 10);
        if (!Number.isNaN(n)) {
          start = n;
          end = stepPart ? max : n;
        }
      }
    }
    for (let v = start; v <= end; v += step) {
      if (v >= min && v <= max) values.add(v);
    }
  }
  return values;
}

function matchesCron(expression, parts) {
  const fields = String(expression || '0 * * * *').trim().split(/\s+/);
  if (fields.length < 5) return false;
  const mins = parseCronField(fields[0], 0, 59);
  const hours = parseCronField(fields[1], 0, 23);
  const days = parseCronField(fields[2], 1, 31);
  const months = parseCronField(fields[3], 1, 12);
  // Support 7 as Sunday in cron
  const dowsRaw = parseCronField(fields[4], 0, 7);
  if (dowsRaw.has(7)) dowsRaw.add(0);

  return (
    mins.has(parts.minute) &&
    hours.has(parts.hour) &&
    days.has(parts.day) &&
    months.has(parts.month) &&
    dowsRaw.has(parts.dow)
  );
}

function isWithinActiveHours(activeHours, parts) {
  if (!Array.isArray(activeHours) || activeHours.length !== 2) return true;
  const parseMinutes = (hhmm) => {
    const [h, m] = String(hhmm).split(':').map((x) => parseInt(x, 10));
    if (Number.isNaN(h) || Number.isNaN(m)) return null;
    return h * 60 + m;
  };
  const startMin = parseMinutes(activeHours[0]);
  const endMin = parseMinutes(activeHours[1]);
  if (startMin === null || endMin === null) return true;
  const curMin = parts.hour * 60 + parts.minute;
  if (startMin <= endMin) {
    return curMin >= startMin && curMin <= endMin;
  }
  return curMin >= startMin || curMin <= endMin;
}

class ETLScheduler {
  constructor(configManager, db, executor, logger) {
    this.configManager = configManager;
    this.db = db;
    this.executor = executor;
    this.logger = logger;
    this.timer = null;
    this.intervalNextRun = new Map(); // etlName -> timestamp ms
    this.nextRunCache = new Map(); // etlName -> { iso, ts }
    this.lastMinuteFired = new Map(); // jobKey -> minuteKey
    this.lastCleanupDate = null;
  }

  start() {
    this.resetSchedules();
    if (this.timer) clearInterval(this.timer);
    this.timer = setInterval(() => this._tick(), 1000);
    this.logger.info(`Scheduler iniciado (Zona horaria: ${this.configManager.getTimezone()})`);
  }

  stop() {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  resetSchedules() {
    this.intervalNextRun.clear();
    this.nextRunCache.clear();
    const now = Date.now();
    const etls = this.configManager.config.etls || {};
    for (const [etlName, cfg] of Object.entries(etls)) {
      const sched = cfg.schedule || {};
      if (sched.type === 'interval') {
        const mins = Math.max(1, Number(sched.every_minutes || 1));
        this.intervalNextRun.set(etlName, now + mins * 60 * 1000);
      }
    }
  }

  _tick() {
    const now = new Date();
    const nowMs = now.getTime();
    const tz = this.configManager.getTimezone();
    const parts = getZonedParts(now, tz);

    // Daily cleanup at 03:00
    const todayKey = `${parts.year}-${parts.month}-${parts.day}`;
    if (parts.hour === 3 && parts.minute === 0 && this.lastCleanupDate !== todayKey) {
      this.lastCleanupDate = todayKey;
      try {
        const deleted = this.db.purgeLogs({ days: 30 });
        this.logger.info(`Limpieza diaria automática: ${deleted} registros antiguos eliminados`);
      } catch (err) {
        this.logger.error(`Error en limpieza diaria: ${err.message}`);
      }
    }

    const etls = this.configManager.config.etls || {};
    for (const [etlName, cfg] of Object.entries(etls)) {
      if (!this.db.isEnabled(etlName)) continue;

      const sched = cfg.schedule || {};
      const stype = sched.type || 'interval';

      if (stype === 'interval') {
        const mins = Math.max(1, Number(sched.every_minutes || 1));
        let nextMs = this.intervalNextRun.get(etlName);
        if (!nextMs) {
          nextMs = nowMs + mins * 60 * 1000;
          this.intervalNextRun.set(etlName, nextMs);
        }
        if (nowMs >= nextMs) {
          // Advance next run cleanly without drift
          this.intervalNextRun.set(etlName, nowMs + mins * 60 * 1000);
          if (isWithinActiveHours(sched.active_hours, parts)) {
            this.executor.enqueue(etlName, 'schedule');
          }
        }
      } else if (stype === 'cron') {
        const key = `cron:${etlName}`;
        if (this.lastMinuteFired.get(key) === parts.minuteKey) continue;
        if (matchesCron(sched.expression, parts) && isWithinActiveHours(sched.active_hours, parts)) {
          this.lastMinuteFired.set(key, parts.minuteKey);
          this.executor.enqueue(etlName, 'schedule');
        }
      } else if (stype === 'fixed_times') {
        const times = Array.isArray(sched.times) ? sched.times : [];
        const key = `fixed:${etlName}`;
        if (this.lastMinuteFired.get(key) === parts.minuteKey) continue;
        const normalizedTimes = times.map((t) => {
          const [h, m] = String(t).trim().split(':');
          return `${String(parseInt(h, 10)).padStart(2, '0')}:${String(parseInt(m, 10)).padStart(2, '0')}`;
        });
        if (normalizedTimes.includes(parts.hhmm)) {
          this.lastMinuteFired.set(key, parts.minuteKey);
          this.executor.enqueue(etlName, 'schedule');
        }
      }
    }
  }

  getNextRunIso(etlName) {
    if (!this.db.isEnabled(etlName)) return null;
    const cfg = (this.configManager.config.etls || {})[etlName];
    if (!cfg || !cfg.schedule) return null;
    const sched = cfg.schedule;
    const stype = sched.type || 'interval';
    const tz = this.configManager.getTimezone();

    if (stype === 'interval') {
      const nextMs = this.intervalNextRun.get(etlName);
      if (!nextMs) return null;
      return new Date(nextMs).toISOString();
    }

    const nowMs = Date.now();
    const cached = this.nextRunCache.get(etlName);
    if (cached && cached.ts > nowMs) {
      return cached.iso;
    }

    // Search forward up to 7 days minute-by-minute (cached until it passes)
    const startMs = Math.ceil(nowMs / 60000) * 60000;
    const maxMinutes = stype === 'fixed_times' ? 24 * 60 + 5 : 7 * 24 * 60;

    if (stype === 'fixed_times') {
      const times = (sched.times || []).map((t) => {
        const [h, m] = String(t).trim().split(':');
        return `${String(parseInt(h, 10)).padStart(2, '0')}:${String(parseInt(m, 10)).padStart(2, '0')}`;
      });
      if (!times.length) return null;
      for (let i = 0; i < maxMinutes; i++) {
        const ts = startMs + i * 60000;
        const p = getZonedParts(new Date(ts), tz);
        if (times.includes(p.hhmm)) {
          const iso = new Date(ts).toISOString();
          this.nextRunCache.set(etlName, { iso, ts });
          return iso;
        }
      }
      return null;
    }

    if (stype === 'cron') {
      for (let i = 0; i < maxMinutes; i++) {
        const ts = startMs + i * 60000;
        const p = getZonedParts(new Date(ts), tz);
        if (matchesCron(sched.expression, p) && isWithinActiveHours(sched.active_hours, p)) {
          const iso = new Date(ts).toISOString();
          this.nextRunCache.set(etlName, { iso, ts });
          return iso;
        }
      }
    }
    return null;
  }
}

module.exports = { ETLScheduler, isWithinActiveHours, getZonedParts };
