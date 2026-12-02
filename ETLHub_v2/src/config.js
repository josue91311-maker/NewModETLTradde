'use strict';

const fs = require('node:fs');
const path = require('node:path');
const yaml = require('js-yaml');

const ROOT_DIR = path.resolve(__dirname, '..');

class ConfigManager {
  constructor(configPath) {
    this.configPath = path.resolve(configPath || path.join(ROOT_DIR, 'etl_config.yaml'));
    this.config = {};
    this.load();
  }

  load() {
    if (!fs.existsSync(this.configPath)) {
      throw new Error(`Archivo de configuración no encontrado: ${this.configPath}`);
    }
    const raw = fs.readFileSync(this.configPath, 'utf8');
    this.config = yaml.load(raw) || {};
    this.config.server = this.config.server || {};
    this.config.connections = this.config.connections || {};
    this.config.groups = this.config.groups || {};
    this.config.etls = this.config.etls || {};
    this.config.etl_paths = this.config.etl_paths || [];
    return this.config;
  }

  save() {
    const dumped = yaml.dump(this.config, {
      noRefs: true,
      lineWidth: 120,
      sortKeys: false,
    });
    fs.writeFileSync(this.configPath, dumped, 'utf8');
    return true;
  }

  getResolvedEtlPaths() {
    const baseDir = path.dirname(this.configPath);
    const parentDir = path.resolve(baseDir, '..');
    const resolved = [];
    const seen = new Set();

    const addIfExists = (p) => {
      const full = path.resolve(p);
      if (fs.existsSync(full) && !seen.has(full)) {
        seen.add(full);
        resolved.push(full);
      }
    };

    for (const p of this.config.etl_paths || []) {
      if (path.isAbsolute(p)) {
        addIfExists(p);
      } else {
        const local = path.resolve(baseDir, p);
        if (fs.existsSync(local)) {
          addIfExists(local);
        } else {
          // Fallback to parent directory (e.g. when etl_config uses 'jobs/...' from parent)
          addIfExists(path.resolve(parentDir, p));
        }
      }
    }

    // Also include parent root so `etl_base.py` / `connection_pool.py` can be imported if needed
    addIfExists(parentDir);
    return resolved;
  }

  getDbPath() {
    const rel = this.config.server.db_path || 'data/etl_hub.db';
    return path.isAbsolute(rel) ? rel : path.resolve(ROOT_DIR, rel);
  }

  getLogFile() {
    const rel = this.config.server.log_file || 'logs/etl_hub.log';
    return path.isAbsolute(rel) ? rel : path.resolve(ROOT_DIR, rel);
  }

  getPythonExecutable() {
    return this.config.server.python_executable || 'python';
  }

  getTimezone() {
    return this.config.server.timezone || 'America/Lima';
  }

  getJobTimeoutMs() {
    const mins = Number(this.config.server.job_timeout_minutes || 60);
    return Math.max(1, mins) * 60 * 1000;
  }

  getScheduleDescription(etlName) {
    const etl = this.config.etls[etlName];
    if (!etl || !etl.schedule) return 'Manual';
    return ConfigManager.buildScheduleDescription(etl.schedule);
  }

  static buildScheduleDescription(scheduleCfg = {}) {
    const stype = scheduleCfg.type || 'interval';
    const active = scheduleCfg.active_hours;
    const hoursStr = Array.isArray(active) && active.length === 2 ? ` (${active[0]} - ${active[1]})` : '';

    if (stype === 'interval') {
      const mins = scheduleCfg.every_minutes || 1;
      return `Cada ${mins} min${hoursStr}`;
    }
    if (stype === 'cron') {
      return `Cron: ${scheduleCfg.expression || '?'}${hoursStr}`;
    }
    if (stype === 'fixed_times') {
      const times = scheduleCfg.times || [];
      if (!times.length) return 'Horas fijas (no definidas)';
      if (times.length <= 3) return `Fijo: ${times.join(', ')}`;
      return `Fijo: ${times.slice(0, 3).join(', ')}... (+${times.length - 3})`;
    }
    return 'Manual';
  }
}

module.exports = { ConfigManager, ROOT_DIR };
