'use strict';

const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const express = require('express');

const { ConfigManager, ROOT_DIR } = require('./config');
const { ETLDatabase } = require('./db');
const { EventBus } = require('./events');
const { ETLExecutor } = require('./executor');
const { ETLScheduler } = require('./scheduler');

function createLogger(logFilePath) {
  fs.mkdirSync(path.dirname(logFilePath), { recursive: true });
  const write = (level, msg) => {
    const line = `${new Date().toISOString()} [${level}] ${msg}`;
    if (level === 'ERROR') {
      console.error(line);
    } else {
      console.log(line);
    }
    try {
      fs.appendFileSync(logFilePath, line + '\n', 'utf8');
    } catch {
      // ignore file write errors
    }
  };
  return {
    info: (m) => write('INFO', m),
    warn: (m) => write('WARN', m),
    error: (m) => write('ERROR', m),
  };
}

function formatUptime(startTimeMs) {
  const sec = Math.max(0, Math.floor((Date.now() - startTimeMs) / 1000));
  const days = Math.floor(sec / 86400);
  const hours = Math.floor((sec % 86400) / 3600);
  const mins = Math.floor((sec % 3600) / 60);
  return `${days}d ${hours}h ${mins}m`;
}

function parseCliArgs() {
  const args = process.argv.slice(2);
  let configPath = null;
  let portOverride = null;
  for (let i = 0; i < args.length; i++) {
    if ((args[i] === '--config' || args[i] === '-c') && args[i + 1]) {
      configPath = args[++i];
    } else if ((args[i] === '--port' || args[i] === '-p') && args[i + 1]) {
      portOverride = parseInt(args[++i], 10);
    }
  }
  return { configPath, portOverride };
}

function main() {
  const { configPath, portOverride } = parseCliArgs();
  const configManager = new ConfigManager(configPath);
  if (portOverride && !Number.isNaN(portOverride)) {
    configManager.config.server.port = portOverride;
  }

  const logger = createLogger(configManager.getLogFile());
  const startTimeMs = Date.now();

  const db = new ETLDatabase(configManager.getDbPath());
  const recovered = db.recoverStaleRuns();
  if (recovered > 0) {
    logger.warn(`Recuperación de inicio: ${recovered} ejecuciones marcadas como interrumpidas`);
  }
  db.syncInitialStates(configManager.config.etls);

  const eventBus = new EventBus();
  const executor = new ETLExecutor(configManager, db, eventBus, logger);
  const scheduler = new ETLScheduler(configManager, db, executor, logger);
  scheduler.start();

  const app = express();
  app.use(express.json({ limit: '2mb' }));
  app.use(express.static(path.join(ROOT_DIR, 'public')));

  // ------------------------------------------------------------------
  // SSE Real-Time Events
  // ------------------------------------------------------------------
  app.get('/api/events', (req, res) => {
    eventBus.addSseClient(req, res);
  });

  // ------------------------------------------------------------------
  // Status Endpoint
  // ------------------------------------------------------------------
  app.get('/api/status', (req, res) => {
    try {
      const config = configManager.config;
      const etlsConfig = config.etls || {};
      const states = db.getEtlStates();

      const etlsData = {};
      let enabledCount = 0;
      let runningCount = 0;
      let queuedCount = 0;

      for (const [etlName, eConf] of Object.entries(etlsConfig)) {
        const state = states[etlName] || {};
        const isRunning = executor.isRunning(etlName);
        const isQueued = executor.isQueued(etlName);
        const enabled = etlName in states ? Boolean(state.enabled) : Boolean(eConf.enabled);
        const saveLogs =
          etlName in states && state.save_logs !== null
            ? Boolean(state.save_logs)
            : eConf.save_logs !== false;

        if (enabled) enabledCount++;
        if (isRunning) runningCount++;
        if (isQueued) queuedCount++;

        const runInfo = executor.getRunningInfo(etlName);
        let lastStatus = state.last_status || (state.last_success ? 'success' : 'idle');
        if (isRunning) lastStatus = 'running';
        else if (isQueued) lastStatus = 'queued';

        etlsData[etlName] = {
          display_name: eConf.display_name || etlName,
          py_file: eConf.py_file || `${eConf.module}.py`,
          group: eConf.group || 'default',
          enabled,
          save_logs: saveLogs,
          is_running: isRunning,
          is_queued: isQueued,
          pid: runInfo?.pid || null,
          current_execution_id: runInfo?.execution_id || null,
          current_started_at: runInfo?.started_at || null,
          schedule_desc: configManager.getScheduleDescription(etlName),
          schedule_config: eConf.schedule || {},
          next_run: scheduler.getNextRunIso(etlName),
          last_run: state.last_success || state.last_error || null,
          last_duration: state.avg_duration || null,
          last_status: lastStatus,
          last_error_message: state.last_error_message || null,
          total_runs: Number(state.total_runs || 0),
          total_errors: Number(state.total_errors || 0),
        };
      }

      const dbStats = db.getStats();
      const conns = config.connections || {};
      const mongoMain = conns.mongo_main || conns.mongo_tradde || {};
      const memUsage = process.memoryUsage();

      res.json({
        etls: etlsData,
        groups: executor.getConcurrencySnapshot(),
        stats: {
          total_etls: Object.keys(etlsConfig).length,
          enabled_etls: enabledCount,
          running_now: runningCount,
          queued_now: queuedCount,
          errors_today: dbStats.errors_today,
          total_errors: dbStats.total_errors,
          total_executions: dbStats.total_runs,
          success_rate: dbStats.success_rate,
          uptime: formatUptime(startTimeMs),
        },
        system: {
          engine: `Node.js ${process.version} (Procesos Aislados)`,
          platform: `${os.type()} ${os.arch()}`,
          hub_memory_mb: Math.round(memUsage.rss / (1024 * 1024)),
          cpu_cores: os.cpus().length,
          timezone: configManager.getTimezone(),
          current_time: new Date().toISOString(),
          config_file: configManager.configPath,
          mongo_uri: mongoMain.uri || 'mongodb://192.168.2.49:27020',
          mongo_database: mongoMain.database || 'tradde-mixtos',
          server_port: config.server?.port || 6789,
          sse_clients: eventBus.clients.size,
        },
      });
    } catch (err) {
      logger.error(`Error en /api/status: ${err.stack || err.message}`);
      res.status(500).json({ error: err.message });
    }
  });

  // ------------------------------------------------------------------
  // Live Logs & Execution Controls
  // ------------------------------------------------------------------
  app.get('/api/live_logs/:etl_name', (req, res) => {
    const data = executor.getLiveLogs(req.params.etl_name);
    if (!data) {
      return res.json({ status: 'idle', log: '' });
    }
    res.json(data);
  });

  app.post('/api/execute/:etl_name', (req, res) => {
    const etlName = req.params.etl_name;
    const result = executor.enqueue(etlName, 'manual');
    if (result.status === 'error') {
      return res.status(404).json(result);
    }
    res.json(result);
  });

  app.post('/api/cancel/:etl_name', (req, res) => {
    const result = executor.cancel(req.params.etl_name);
    res.json(result);
  });

  // ------------------------------------------------------------------
  // Group Batch Operations
  // ------------------------------------------------------------------
  app.post('/api/group/:group_name/execute', (req, res) => {
    const groupName = req.params.group_name;
    const etls = configManager.config.etls || {};
    const triggered = [];
    for (const [etlName, cfg] of Object.entries(etls)) {
      if ((cfg.group || 'default') === groupName && db.isEnabled(etlName)) {
        const r = executor.enqueue(etlName, 'manual');
        triggered.push({ etl_name: etlName, ...r });
      }
    }
    res.json({ status: 'success', group: groupName, triggered });
  });

  app.post('/api/group/:group_name/toggle', (req, res) => {
    const groupName = req.params.group_name;
    const enabled = Boolean(req.body?.enabled);
    const etls = configManager.config.etls || {};
    let count = 0;
    for (const [etlName, cfg] of Object.entries(etls)) {
      if ((cfg.group || 'default') === groupName) {
        db.setEnabled(etlName, enabled);
        cfg.enabled = enabled;
        count++;
      }
    }
    configManager.save();
    eventBus.broadcast('status_change', { group: groupName, batch_toggle: enabled });
    res.json({ status: 'success', group: groupName, enabled, count });
  });

  app.post('/api/group/:group_name/concurrency', (req, res) => {
    const groupName = req.params.group_name;
    const groups = configManager.config.groups || {};
    if (!groups[groupName]) {
      return res.status(404).json({ error: 'Grupo no encontrado' });
    }
    const mode = req.body?.execution_mode === 'sequential' ? 'sequential' : 'parallel';
    const maxConcurrent = Math.max(1, Math.min(50, parseInt(req.body?.max_concurrent, 10) || 1));
    groups[groupName].execution_mode = mode;
    groups[groupName].max_concurrent = mode === 'sequential' ? 1 : maxConcurrent;
    configManager.save();
    eventBus.broadcast('status_change', { group: groupName, concurrency_updated: true });
    res.json({ status: 'success', group: groups[groupName] });
  });

  // ------------------------------------------------------------------
  // Toggle ETL / Save Logs / Schedule
  // ------------------------------------------------------------------
  app.post('/api/toggle/:etl_name', (req, res) => {
    const etlName = req.params.etl_name;
    const etls = configManager.config.etls || {};
    if (!etls[etlName]) {
      return res.status(404).json({ error: 'ETL no encontrado' });
    }
    const newState = !db.isEnabled(etlName);
    db.setEnabled(etlName, newState);
    etls[etlName].enabled = newState;
    configManager.save();
    eventBus.broadcast('status_change', { etl_name: etlName, enabled: newState });
    res.json({ status: 'success', enabled: newState });
  });

  app.post('/api/toggle_logs/:etl_name', (req, res) => {
    const etlName = req.params.etl_name;
    const saveLogs = Boolean(req.body?.save_logs);
    db.setSaveLogs(etlName, saveLogs);
    const etls = configManager.config.etls || {};
    if (etls[etlName]) {
      etls[etlName].save_logs = saveLogs;
      configManager.save();
    }
    res.json({ status: 'success', save_logs: saveLogs });
  });

  app.post('/api/update_schedule/:etl_name', (req, res) => {
    const etlName = req.params.etl_name;
    const newSchedule = req.body;
    if (!newSchedule || !newSchedule.type) {
      return res.status(400).json({ error: 'Payload de horario inválido' });
    }
    const etls = configManager.config.etls || {};
    if (!etls[etlName]) {
      return res.status(404).json({ error: 'ETL no encontrado' });
    }
    etls[etlName].schedule = newSchedule;
    configManager.save();
    scheduler.resetSchedules();
    eventBus.broadcast('status_change', { etl_name: etlName, schedule_updated: true });
    res.json({ status: 'success', message: `Horario actualizado para ${etlName}` });
  });

  // ------------------------------------------------------------------
  // Global Config & Connections
  // ------------------------------------------------------------------
  app.get('/api/get_global_config', (req, res) => {
    const config = configManager.config;
    const conns = config.connections || {};
    const mongoMain = conns.mongo_main || conns.mongo_tradde || {};
    const connectionsSummary = Object.entries(conns).map(([name, c]) => ({
      name,
      type: c.uri ? 'MongoDB' : 'SQL Server',
      target: c.uri || `${c.server}`,
      database: c.database || '-',
      pool: c.max_pool || c.pool_size || '-',
    }));
    res.json({
      mongo_uri: mongoMain.uri || 'mongodb://192.168.2.49:27020',
      mongo_database: mongoMain.database || 'tradde-mixtos',
      server_port: config.server?.port || 6789,
      job_timeout_minutes: config.server?.job_timeout_minutes || 60,
      connections: connectionsSummary,
    });
  });

  app.post('/api/update_global_config', (req, res) => {
    try {
      const { mongo_uri, mongo_database, server_port, job_timeout_minutes } = req.body || {};
      const config = configManager.config;
      const oldPort = Number(config.server?.port || 6789);

      config.connections = config.connections || {};
      config.connections.mongo_main = {
        uri: mongo_uri,
        database: mongo_database,
        max_pool: 25,
      };
      if (config.connections.mongo_tradde) {
        config.connections.mongo_tradde.uri = mongo_uri;
        config.connections.mongo_tradde.database = mongo_database;
      }
      if (config.connections.mongo_nestle) {
        config.connections.mongo_nestle.uri = mongo_uri;
      }

      config.server = config.server || {};
      if (server_port) {
        config.server.port = parseInt(server_port, 10);
      }
      if (job_timeout_minutes) {
        config.server.job_timeout_minutes = Math.max(1, parseInt(job_timeout_minutes, 10));
      }

      configManager.save();
      const portChanged = server_port ? parseInt(server_port, 10) !== oldPort : false;
      eventBus.broadcast('status_change', { config_updated: true });
      res.json({ status: 'success', port_changed: portChanged });
    } catch (err) {
      logger.error(`Error actualizando configuración global: ${err.message}`);
      res.status(500).json({ error: err.message });
    }
  });

  // ------------------------------------------------------------------
  // History & Purge
  // ------------------------------------------------------------------
  app.get('/api/history', (req, res) => {
    try {
      const limit = Math.max(1, Math.min(200, parseInt(req.query.limit, 10) || 10));
      const page = Math.max(1, parseInt(req.query.page, 10) || 1);
      const offset =
        req.query.offset !== undefined ? Math.max(0, parseInt(req.query.offset, 10) || 0) : (page - 1) * limit;
      const etlName = req.query.etl_name || null;
      const status = req.query.status || null;
      const startDate = req.query.start_date || null;
      const endDate = req.query.end_date || null;
      const rawList = String(req.query.raw_list || 'false').toLowerCase() === 'true';

      const result = db.getHistory({ etlName, status, limit, offset, startDate, endDate });
      if (rawList) {
        return res.json(result.records);
      }
      res.json(result);
    } catch (err) {
      logger.error(`Error en /api/history: ${err.message}`);
      res.status(500).json({ records: [], total: 0, limit: 10, offset: 0, error: err.message });
    }
  });

  app.get('/api/history_detail/:exec_id', (req, res) => {
    const id = parseInt(req.params.exec_id, 10);
    if (Number.isNaN(id)) return res.status(400).json({ error: 'ID inválido' });
    const detail = db.getExecutionDetail(id);
    if (!detail) return res.status(404).json({ error: 'Registro no encontrado' });
    res.json(detail);
  });

  app.post('/api/purge_logs', (req, res) => {
    try {
      const { days, etl_name } = req.body || {};
      const deleted = db.purgeLogs({
        days: days !== undefined && days !== null ? parseInt(days, 10) : null,
        etlName: etl_name || null,
      });
      eventBus.broadcast('status_change', { purged: true });
      res.json({ status: 'success', deleted_records: deleted });
    } catch (err) {
      logger.error(`Error purgando logs: ${err.message}`);
      res.status(500).json({ error: err.message });
    }
  });

  // ------------------------------------------------------------------
  // Hot Reload Config
  // ------------------------------------------------------------------
  app.post('/api/reload', (req, res) => {
    try {
      configManager.load();
      db.syncInitialStates(configManager.config.etls);
      scheduler.resetSchedules();
      logger.info('Configuración YAML recargada en caliente sin interrumpir procesos activos.');
      eventBus.broadcast('status_change', { reloaded: true });
      res.json({ status: 'success', message: 'Configuración recargada' });
    } catch (err) {
      logger.error(`Error recargando configuración: ${err.message}`);
      res.status(500).json({ error: err.message });
    }
  });

  // ------------------------------------------------------------------
  // Start Server
  // ------------------------------------------------------------------
  const host = configManager.config.server?.host || '0.0.0.0';
  const port = Number(configManager.config.server?.port || 6789);

  const server = app.listen(port, host, () => {
    console.log(`
╔══════════════════════════════════════════════════════════╗
║              ETL Hub v2 - Motor de Procesos              ║
║       Node.js ${process.version} | Aislamiento OS | Tiempo Real       ║
╚══════════════════════════════════════════════════════════╝
  Dashboard: http://localhost:${port}
  Config:    ${configManager.configPath}
  DB:        ${configManager.getDbPath()} (SQLite WAL)
  ETLs:      ${Object.keys(configManager.config.etls || {}).length} configurados
  Grupos:    ${Object.keys(configManager.config.groups || {}).length} definidos
`);
    logger.info(`ETL Hub v2 iniciado en http://${host}:${port}`);
  });

  const shutdown = () => {
    logger.info('Deteniendo ETL Hub v2...');
    scheduler.stop();
    executor.stopAll();
    eventBus.closeAll();
    server.close(() => {
      db.close();
      logger.info('ETL Hub v2 detenido limpiamente.');
      process.exit(0);
    });
    setTimeout(() => process.exit(0), 3000).unref();
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main();
