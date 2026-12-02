'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { DatabaseSync } = require('node:sqlite');

class ETLDatabase {
  constructor(dbPath) {
    this.dbPath = dbPath;
    fs.mkdirSync(path.dirname(dbPath), { recursive: true });
    this.db = new DatabaseSync(dbPath);
    this._configurePragmas();
    this.initDb();
  }

  _configurePragmas() {
    // WAL mode enables concurrent readers and non-blocking writes
    this.db.exec('PRAGMA journal_mode = WAL;');
    this.db.exec('PRAGMA busy_timeout = 5000;');
    this.db.exec('PRAGMA synchronous = NORMAL;');
  }

  initDb() {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS etl_executions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        etl_name TEXT NOT NULL,
        group_name TEXT,
        display_name TEXT,
        py_file TEXT,
        started_at TEXT NOT NULL,
        finished_at TEXT,
        duration_seconds REAL,
        status TEXT NOT NULL,
        error_message TEXT,
        execution_log TEXT,
        records_processed INTEGER DEFAULT 0,
        triggered_by TEXT,
        pid INTEGER
      );

      CREATE TABLE IF NOT EXISTS etl_state (
        etl_name TEXT PRIMARY KEY,
        enabled INTEGER DEFAULT 0,
        save_logs INTEGER DEFAULT 1,
        last_success TEXT,
        last_error TEXT,
        last_status TEXT,
        last_error_message TEXT,
        total_runs INTEGER DEFAULT 0,
        total_errors INTEGER DEFAULT 0,
        avg_duration REAL DEFAULT 0
      );

      CREATE INDEX IF NOT EXISTS idx_exec_etl_name ON etl_executions(etl_name);
      CREATE INDEX IF NOT EXISTS idx_exec_started_at ON etl_executions(started_at);
      CREATE INDEX IF NOT EXISTS idx_exec_status ON etl_executions(status);
    `);

    // Safe migrations for existing DBs from ETLHub v1
    const migrations = [
      'ALTER TABLE etl_executions ADD COLUMN py_file TEXT',
      'ALTER TABLE etl_executions ADD COLUMN execution_log TEXT',
      'ALTER TABLE etl_executions ADD COLUMN pid INTEGER',
      'ALTER TABLE etl_state ADD COLUMN save_logs INTEGER DEFAULT 1',
      'ALTER TABLE etl_state ADD COLUMN last_status TEXT',
      'ALTER TABLE etl_state ADD COLUMN last_error_message TEXT',
    ];
    for (const sql of migrations) {
      try {
        this.db.exec(sql);
      } catch {
        // Column already exists
      }
    }
  }

  recoverStaleRuns() {
    const nowIso = new Date().toISOString();
    const stmt = this.db.prepare(`
      UPDATE etl_executions
      SET status = 'error',
          finished_at = ?,
          error_message = COALESCE(error_message, 'Interrumpido por reinicio del servicio')
      WHERE status IN ('running', 'queued')
    `);
    const res = stmt.run(nowIso);

    this.db.exec(`
      UPDATE etl_state
      SET last_status = 'error',
          last_error = '${nowIso}',
          last_error_message = 'Interrumpido por reinicio del servicio'
      WHERE last_status = 'running'
    `);
    return Number(res.changes || 0);
  }

  syncInitialStates(etlsConfig) {
    const existing = this.getEtlStates();
    for (const [etlName, cfg] of Object.entries(etlsConfig || {})) {
      if (!(etlName in existing)) {
        this.setEnabled(etlName, Boolean(cfg.enabled));
        this.setSaveLogs(etlName, cfg.save_logs !== false);
      }
    }
  }

  logStart(etlName, groupName, displayName, pyFile = '', triggeredBy = 'schedule', pid = null) {
    const startedAt = new Date().toISOString();
    const insertExec = this.db.prepare(`
      INSERT INTO etl_executions
        (etl_name, group_name, display_name, py_file, started_at, status, triggered_by, pid)
      VALUES (?, ?, ?, ?, ?, 'running', ?, ?)
    `);
    const res = insertExec.run(etlName, groupName, displayName, pyFile, startedAt, triggeredBy, pid);
    const executionId = Number(res.lastInsertRowid);

    const upsertState = this.db.prepare(`
      INSERT INTO etl_state (etl_name, total_runs, last_status)
      VALUES (?, 1, 'running')
      ON CONFLICT(etl_name) DO UPDATE SET
        total_runs = total_runs + 1,
        last_status = 'running'
    `);
    upsertState.run(etlName);

    return { executionId, startedAt };
  }

  updatePid(executionId, pid) {
    this.db.prepare('UPDATE etl_executions SET pid = ? WHERE id = ?').run(pid, executionId);
  }

  logEnd(executionId, status, errorMessage = null, executionLog = null, recordsProcessed = 0) {
    const finishedAt = new Date();
    const row = this.db
      .prepare('SELECT etl_name, started_at FROM etl_executions WHERE id = ?')
      .get(executionId);
    if (!row) return null;

    const etlName = row.etl_name;
    const durationSeconds = Math.max(
      0,
      (finishedAt.getTime() - new Date(row.started_at).getTime()) / 1000
    );

    const stateRow = this.db
      .prepare('SELECT save_logs FROM etl_state WHERE etl_name = ?')
      .get(etlName);
    const saveLogs = stateRow && stateRow.save_logs !== null ? Boolean(stateRow.save_logs) : true;
    const logToSave = saveLogs || status === 'error' ? executionLog : null;

    this.db
      .prepare(`
        UPDATE etl_executions
        SET finished_at = ?,
            duration_seconds = ?,
            status = ?,
            error_message = ?,
            execution_log = ?,
            records_processed = ?
        WHERE id = ?
      `)
      .run(
        finishedAt.toISOString(),
        durationSeconds,
        status,
        errorMessage,
        logToSave,
        recordsProcessed,
        executionId
      );

    if (status === 'success') {
      this.db
        .prepare(`
          UPDATE etl_state
          SET last_success = ?,
              last_status = 'success',
              last_error_message = NULL,
              avg_duration = CASE
                WHEN total_runs <= 1 THEN ?
                ELSE (avg_duration * (total_runs - 1) + ?) / total_runs
              END
          WHERE etl_name = ?
        `)
        .run(finishedAt.toISOString(), durationSeconds, durationSeconds, etlName);
    } else if (status === 'error' || status === 'cancelled') {
      this.db
        .prepare(`
          UPDATE etl_state
          SET last_error = ?,
              last_status = ?,
              last_error_message = ?,
              total_errors = total_errors + CASE WHEN ? = 'error' THEN 1 ELSE 0 END
          WHERE etl_name = ?
        `)
        .run(finishedAt.toISOString(), status, errorMessage, status, etlName);
    }

    return {
      executionId,
      etlName,
      status,
      durationSeconds,
      finishedAt: finishedAt.toISOString(),
    };
  }

  getHistory({ etlName = null, status = null, limit = 10, offset = 0, startDate = null, endDate = null } = {}) {
    const conditions = [];
    const params = [];

    if (etlName) {
      conditions.push('etl_name = ?');
      params.push(etlName);
    }
    if (status && status !== 'all') {
      conditions.push('status = ?');
      params.push(status);
    }
    if (startDate) {
      conditions.push("date(started_at, 'localtime') >= date(?)");
      params.push(startDate);
    }
    if (endDate) {
      conditions.push("date(started_at, 'localtime') <= date(?)");
      params.push(endDate);
    }

    const where = conditions.length ? `WHERE ${conditions.join(' AND ')}` : '';
    const totalRow = this.db
      .prepare(`SELECT COUNT(*) as total FROM etl_executions ${where}`)
      .get(...params);

    const rows = this.db
      .prepare(
        `SELECT id, etl_name, group_name, display_name, py_file, started_at, finished_at,
                duration_seconds, status, error_message, records_processed, triggered_by, pid
         FROM etl_executions ${where}
         ORDER BY id DESC
         LIMIT ? OFFSET ?`
      )
      .all(...params, limit, offset);

    return {
      records: rows,
      total: Number(totalRow?.total || 0),
      limit,
      offset,
    };
  }

  getExecutionDetail(executionId) {
    return (
      this.db.prepare('SELECT * FROM etl_executions WHERE id = ?').get(executionId) || null
    );
  }

  getEtlStates() {
    const rows = this.db.prepare('SELECT * FROM etl_state').all();
    const map = {};
    for (const r of rows) {
      map[r.etl_name] = r;
    }
    return map;
  }

  getStats() {
    const row = this.db
      .prepare('SELECT COALESCE(SUM(total_runs), 0) as runs, COALESCE(SUM(total_errors), 0) as errors FROM etl_state')
      .get();
    const todayErrorsRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM etl_executions WHERE status = 'error' AND date(started_at, 'localtime') = date('now', 'localtime')")
      .get();

    const totalRuns = Number(row?.runs || 0);
    const totalErrors = Number(row?.errors || 0);
    const errorsToday = Number(todayErrorsRow?.cnt || 0);
    const successRate = totalRuns > 0 ? ((totalRuns - totalErrors) / totalRuns) * 100 : 100.0;

    return {
      total_runs: totalRuns,
      total_errors: totalErrors,
      errors_today: errorsToday,
      success_rate: Number(successRate.toFixed(1)),
    };
  }

  setEnabled(etlName, enabled) {
    const val = enabled ? 1 : 0;
    this.db
      .prepare(`
        INSERT INTO etl_state (etl_name, enabled)
        VALUES (?, ?)
        ON CONFLICT(etl_name) DO UPDATE SET enabled = ?
      `)
      .run(etlName, val, val);
  }

  isEnabled(etlName) {
    const row = this.db.prepare('SELECT enabled FROM etl_state WHERE etl_name = ?').get(etlName);
    return row ? Boolean(row.enabled) : false;
  }

  setSaveLogs(etlName, saveLogs) {
    const val = saveLogs ? 1 : 0;
    this.db
      .prepare(`
        INSERT INTO etl_state (etl_name, save_logs)
        VALUES (?, ?)
        ON CONFLICT(etl_name) DO UPDATE SET save_logs = ?
      `)
      .run(etlName, val, val);
  }

  shouldSaveLogs(etlName) {
    const row = this.db.prepare('SELECT save_logs FROM etl_state WHERE etl_name = ?').get(etlName);
    return row && row.save_logs !== null ? Boolean(row.save_logs) : true;
  }

  purgeLogs({ days = null, etlName = null } = {}) {
    const conditions = [];
    const params = [];

    if (etlName) {
      conditions.push('etl_name = ?');
      params.push(etlName);
    }
    if (days !== null && days !== undefined && Number(days) > 0) {
      conditions.push("datetime(started_at) < datetime('now', ?)");
      params.push(`-${Number(days)} days`);
    }

    const where = conditions.length ? `WHERE ${conditions.join(' AND ')}` : '';
    const res = this.db.prepare(`DELETE FROM etl_executions ${where}`).run(...params);
    const deleted = Number(res.changes || 0);

    try {
      this.db.exec('PRAGMA wal_checkpoint(TRUNCATE);');
    } catch {
      // ignore
    }
    return deleted;
  }

  close() {
    try {
      this.db.close();
    } catch {
      // ignore
    }
  }
}

module.exports = { ETLDatabase };
