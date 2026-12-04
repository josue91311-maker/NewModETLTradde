'use strict';

const path = require('node:path');
const { spawn, execFile } = require('node:child_process');
const { ROOT_DIR } = require('./config');

const MAX_LOG_BYTES = 512 * 1024; // 512 KB cap per execution log

// Detect errors printed by legacy Python scripts that catch exceptions and still exit with code 0
const SILENT_ERROR_PATTERNS = [
  /Traceback \(most recent call last\):/i,
  /E11000 duplicate key error/i,
  /batch op errors occurred/i,
  /Error en la operaci[oóÃ³]+n:/i,
  /Error en la ejecuci[oóÃ³]+n/i,
  /Error ejecutando/i,
  /Error en ejecutar_tareas:/i,
  /Ocurri[oóÃ³]+ un error:/i,
  /Error de conexi[oóÃ³]+n/i,
  /ServerSelectionTimeoutError/i,
  /OperationFailure/i,
  /pyodbc\.Error/i,
  /❌\s*Error:/i,
];

function detectSilentErrorInLogs(logText) {
  if (!logText) return null;
  const lines = logText.split(/\r?\n/);
  for (const line of lines) {
    for (const pattern of SILENT_ERROR_PATTERNS) {
      if (pattern.test(line)) {
        return line.trim().slice(0, 350);
      }
    }
  }
  return null;
}

class ETLExecutor {
  constructor(configManager, db, eventBus, logger) {
    this.configManager = configManager;
    this.db = db;
    this.eventBus = eventBus;
    this.logger = logger;

    this.runnerScript = path.join(ROOT_DIR, 'runner', 'etl_runner.py');
    this.running = new Map(); // etlName -> RunContext
    this.queued = new Map(); // etlName -> QueueEntry
    this.groupQueues = new Map(); // groupName -> Array<QueueEntry>
    this.groupActiveCounts = new Map(); // groupName -> number
  }

  getGroupLimit(groupName) {
    const groups = this.configManager.config.groups || {};
    const cfg = groups[groupName] || {};
    if (cfg.execution_mode === 'sequential' || cfg.mode === 'sequential') {
      return 1;
    }
    return Math.max(1, Number(cfg.max_concurrent || 5));
  }

  isRunning(etlName) {
    return this.running.has(etlName);
  }

  isQueued(etlName) {
    return this.queued.has(etlName);
  }

  getRunningInfo(etlName) {
    const ctx = this.running.get(etlName);
    if (!ctx) return null;
    return {
      execution_id: ctx.executionId,
      pid: ctx.pid,
      started_at: ctx.startedAt,
      triggered_by: ctx.triggeredBy,
      group: ctx.group,
    };
  }

  getLiveLogs(etlName) {
    const ctx = this.running.get(etlName);
    if (!ctx) return null;
    return {
      execution_id: ctx.executionId,
      pid: ctx.pid,
      started_at: ctx.startedAt,
      status: 'running',
      log: ctx.logBuffer,
    };
  }

  getConcurrencySnapshot() {
    const groups = this.configManager.config.groups || {};
    const snapshot = {};
    for (const [gName, gCfg] of Object.entries(groups)) {
      snapshot[gName] = {
        display_name: gCfg.display_name || gName,
        execution_mode: gCfg.execution_mode || 'parallel',
        max_concurrent: this.getGroupLimit(gName),
        active: this.groupActiveCounts.get(gName) || 0,
        queued: (this.groupQueues.get(gName) || []).length,
      };
    }
    return snapshot;
  }

  enqueue(etlName, triggeredBy = 'schedule') {
    const etlCfg = (this.configManager.config.etls || {})[etlName];
    if (!etlCfg) {
      return { status: 'error', error: `ETL '${etlName}' no encontrado en configuración` };
    }

    if (this.running.has(etlName)) {
      this.logger.info(`[${etlName}] Ya está en ejecución (PID ${this.running.get(etlName).pid}). Saltando.`);
      return { status: 'skipped', reason: 'already_running' };
    }

    if (this.queued.has(etlName)) {
      this.logger.info(`[${etlName}] Ya está en cola. Saltando.`);
      return { status: 'skipped', reason: 'already_queued' };
    }

    const groupName = etlCfg.group || 'default';
    const entry = {
      etlName,
      groupName,
      triggeredBy,
      queuedAt: new Date().toISOString(),
    };

    const active = this.groupActiveCounts.get(groupName) || 0;
    const limit = this.getGroupLimit(groupName);

    if (active < limit) {
      this._launch(entry);
      return { status: 'started', etl_name: etlName };
    }

    // Queue inside group
    if (!this.groupQueues.has(groupName)) {
      this.groupQueues.set(groupName, []);
    }
    this.groupQueues.get(groupName).push(entry);
    this.queued.set(etlName, entry);

    this.logger.info(`[${etlName}] Encolado en grupo '${groupName}' (${active}/${limit} ocupados)`);
    this.eventBus.broadcast('status_change', {
      etl_name: etlName,
      status: 'queued',
      group: groupName,
      triggered_by: triggeredBy,
    });

    return { status: 'queued', etl_name: etlName };
  }

  _launch(entry) {
    const { etlName, groupName, triggeredBy } = entry;
    const etlCfg = (this.configManager.config.etls || {})[etlName];
    if (!etlCfg) return;

    const displayName = etlCfg.display_name || etlName;
    const pyFile = etlCfg.py_file || `${etlCfg.module}.py`;

    const active = this.groupActiveCounts.get(groupName) || 0;
    this.groupActiveCounts.set(groupName, active + 1);

    const { executionId, startedAt } = this.db.logStart(
      etlName,
      groupName,
      displayName,
      pyFile,
      triggeredBy,
      null
    );

    const pythonExe = this.configManager.getPythonExecutable();
    const etlPaths = this.configManager.getResolvedEtlPaths();
    const conns = this.configManager.config.connections || {};
    const mongoMain = conns.mongo_main || conns.mongo_tradde || {};
    const sqlVega = conns.sql_vega || {};

    const childEnv = {
      ...process.env,
      PYTHONUNBUFFERED: '1',
      PYTHONIOENCODING: 'utf-8',
      PYTHONUTF8: '1',
      ETLHUB_PATHS: etlPaths.join(path.delimiter),
      MONGO_URI: mongoMain.uri || process.env.MONGO_URI || '',
      MONGO_DB: mongoMain.database || process.env.MONGO_DB || '',
      SQL_SERVER: sqlVega.server || process.env.SQL_SERVER || '',
      SQL_DATABASE: sqlVega.database || process.env.SQL_DATABASE || '',
      SQL_UID: sqlVega.uid || process.env.SQL_UID || '',
      SQL_PWD: sqlVega.pwd || process.env.SQL_PWD || '',
    };

    const args = [
      '-u',
      this.runnerScript,
      '--config',
      this.configManager.configPath,
      '--etl',
      etlName,
    ];

    const child = spawn(pythonExe, args, {
      cwd: ROOT_DIR,
      env: childEnv,
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    const ctx = {
      etlName,
      group: groupName,
      displayName,
      pyFile,
      triggeredBy,
      executionId,
      startedAt,
      pid: child.pid || null,
      child,
      logBuffer: '',
      truncated: false,
      cancelled: false,
      timedOut: false,
      timeoutHandle: null,
    };

    if (ctx.pid) {
      this.db.updatePid(executionId, ctx.pid);
    }

    this.running.set(etlName, ctx);
    this.logger.info(
      `[${etlName}] Proceso iniciado (PID ${ctx.pid}, Exec #${executionId}, Trigger: ${triggeredBy})`
    );

    this.eventBus.broadcast('status_change', {
      etl_name: etlName,
      execution_id: executionId,
      pid: ctx.pid,
      status: 'running',
      group: groupName,
      triggered_by: triggeredBy,
      started_at: startedAt,
    });

    const appendLog = (stream, chunk) => {
      const text = chunk.toString('utf8');
      if (!ctx.truncated) {
        if (ctx.logBuffer.length + text.length > MAX_LOG_BYTES) {
          ctx.logBuffer +=
            text.slice(0, Math.max(0, MAX_LOG_BYTES - ctx.logBuffer.length)) +
            '\n... [Log truncado al límite de 512 KB] ...\n';
          ctx.truncated = true;
        } else {
          ctx.logBuffer += text;
        }
      }
      this.eventBus.broadcast('log', {
        etl_name: etlName,
        execution_id: executionId,
        stream,
        text,
        ts: new Date().toISOString(),
      });
    };

    child.stdout.on('data', (chunk) => appendLog('stdout', chunk));
    child.stderr.on('data', (chunk) => appendLog('stderr', chunk));

    const timeoutMs = this.configManager.getJobTimeoutMs();
    ctx.timeoutHandle = setTimeout(() => {
      if (this.running.has(etlName)) {
        ctx.timedOut = true;
        appendLog('stderr', `\n[ETLHub] Timeout alcanzado (${Math.round(timeoutMs / 60000)} min). Terminando proceso PID ${ctx.pid}...\n`);
        this._killProcessTree(ctx.pid);
      }
    }, timeoutMs);

    child.on('error', (err) => {
      appendLog('stderr', `\n[ETLHub] Error al lanzar proceso Python: ${err.message}\n`);
      this._finalize(ctx, 1, `Error al lanzar proceso Python: ${err.message}`);
    });

    child.on('close', (code, signal) => {
      let errMsg = null;
      if (ctx.cancelled) {
        errMsg = 'Cancelado manualmente por el usuario';
      } else if (ctx.timedOut) {
        errMsg = `Timeout excedido (${Math.round(timeoutMs / 60000)} min)`;
      } else if (code !== 0) {
        // Extract last meaningful error line from buffer
        const lines = ctx.logBuffer.trim().split(/\r?\n/).filter(Boolean);
        const lastLine = lines.length ? lines[lines.length - 1] : '';
        errMsg = lastLine
          ? `Código de salida ${code ?? signal}: ${lastLine.slice(0, 300)}`
          : `Proceso terminó con código ${code ?? signal}`;
      } else {
        // Even with exit code 0, check for swallowed errors printed by legacy scripts
        const silentErr = detectSilentErrorInLogs(ctx.logBuffer);
        if (silentErr) {
          errMsg = `Error detectado en salida: ${silentErr}`;
        }
      }
      this._finalize(ctx, code, errMsg);
    });
  }

  _finalize(ctx, exitCode, errorMessage) {
    if (!this.running.has(ctx.etlName)) return; // Already finalized
    if (ctx.timeoutHandle) clearTimeout(ctx.timeoutHandle);

    this.running.delete(ctx.etlName);

    const curActive = this.groupActiveCounts.get(ctx.group) || 1;
    this.groupActiveCounts.set(ctx.group, Math.max(0, curActive - 1));

    let finalStatus = 'success';
    if (ctx.cancelled) {
      finalStatus = 'cancelled';
    } else if (exitCode !== 0 || errorMessage) {
      finalStatus = 'error';
    }

    const result = this.db.logEnd(
      ctx.executionId,
      finalStatus,
      errorMessage,
      ctx.logBuffer,
      0
    );

    this.logger.info(
      `[${ctx.etlName}] Finalizado con estado '${finalStatus}' en ${result ? result.durationSeconds.toFixed(2) : '?'}s (Exec #${ctx.executionId})`
    );

    this.eventBus.broadcast('status_change', {
      etl_name: ctx.etlName,
      execution_id: ctx.executionId,
      status: finalStatus,
      duration_seconds: result?.durationSeconds ?? 0,
      error_message: errorMessage,
      group: ctx.group,
    });

    // Dequeue next job in this group if any
    this._drainGroupQueue(ctx.group);
  }

  _drainGroupQueue(groupName) {
    const queue = this.groupQueues.get(groupName);
    if (!queue || queue.length === 0) return;

    const limit = this.getGroupLimit(groupName);
    while ((this.groupActiveCounts.get(groupName) || 0) < limit && queue.length > 0) {
      const nextEntry = queue.shift();
      this.queued.delete(nextEntry.etlName);
      this._launch(nextEntry);
    }
  }

  cancel(etlName) {
    // 1. If queued, simply remove from queue
    if (this.queued.has(etlName)) {
      const entry = this.queued.get(etlName);
      this.queued.delete(etlName);
      const q = this.groupQueues.get(entry.groupName);
      if (q) {
        const idx = q.findIndex((e) => e.etlName === etlName);
        if (idx !== -1) q.splice(idx, 1);
      }
      this.eventBus.broadcast('status_change', {
        etl_name: etlName,
        status: 'cancelled',
        group: entry.groupName,
      });
      return { status: 'cancelled', was: 'queued' };
    }

    // 2. If running, kill process tree
    const ctx = this.running.get(etlName);
    if (!ctx) {
      return { status: 'not_running' };
    }

    ctx.cancelled = true;
    this.logger.info(`[${etlName}] Solicitando cancelación de proceso PID ${ctx.pid}...`);
    this._killProcessTree(ctx.pid);
    return { status: 'cancelling', pid: ctx.pid };
  }

  _killProcessTree(pid) {
    if (!pid) return;
    if (process.platform === 'win32') {
      execFile('taskkill', ['/PID', String(pid), '/T', '/F'], () => {
        // ignore errors if process already exited
      });
    } else {
      try {
        process.kill(-pid, 'SIGTERM');
      } catch {
        try {
          process.kill(pid, 'SIGKILL');
        } catch {
          // ignore
        }
      }
    }
  }

  stopAll() {
    this.queued.clear();
    this.groupQueues.clear();
    for (const ctx of this.running.values()) {
      ctx.cancelled = true;
      this._killProcessTree(ctx.pid);
    }
  }
}

module.exports = { ETLExecutor };
