'use strict';

let globalEtls = {};
let globalGroups = {};
let currentGroupFilter = 'all';
let currentStatusFilter = 'all';

let historyPage = 1;
const historyPageSize = 10;

let jobHistoryEtl = null;
let jobHistoryPage = 1;
const jobHistoryPageSize = 10;

let monitoredEtl = null;
let monitoredStartedAt = null;
let monitoredFinished = false;
let sse = null;

// ------------------------------------------------------------------
// Utilities
// ------------------------------------------------------------------
function esc(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function toast(msg, type = 'info') {
  const stack = document.getElementById('toast-stack');
  const el = document.createElement('div');
  el.className = `toast ${type}`;
  el.textContent = msg;
  stack.appendChild(el);
  setTimeout(() => {
    el.style.opacity = '0';
    el.style.transition = 'opacity 0.25s';
    setTimeout(() => el.remove(), 260);
  }, 3800);
}

function openModal(id) {
  document.getElementById(id)?.classList.add('open');
}

function closeModal(id) {
  document.getElementById(id)?.classList.remove('open');
  if (id === 'liveMonitorModal') {
    monitoredEtl = null;
    monitoredStartedAt = null;
  }
}

document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') {
    document.querySelectorAll('.modal-backdrop.open').forEach((m) => closeModal(m.id));
  }
});

function formatDatetime(iso) {
  if (!iso) return '-';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const pad = (n) => String(n).padStart(2, '0');
  return `${pad(d.getDate())}/${pad(d.getMonth() + 1)}/${d.getFullYear()} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function formatDuration(sec) {
  if (sec === null || sec === undefined) return '-';
  const s = Number(sec);
  if (Number.isNaN(s)) return '-';
  if (s < 60) return `${s.toFixed(1)}s`;
  const m = Math.floor(s / 60);
  const r = Math.floor(s % 60);
  return `${m}m ${r}s`;
}

function formatElapsed(startedIso) {
  if (!startedIso) return '00:00';
  const diff = Math.max(0, Math.floor((Date.now() - new Date(startedIso).getTime()) / 1000));
  const mm = String(Math.floor(diff / 60)).padStart(2, '0');
  const ss = String(diff % 60).padStart(2, '0');
  return `${mm}:${ss}`;
}

function formatCountdown(nextIso) {
  if (!nextIso) return '';
  const diff = Math.floor((new Date(nextIso).getTime() - Date.now()) / 1000);
  if (diff <= 0) return 'Pronto...';
  if (diff < 60) return `En ${diff}s`;
  if (diff < 3600) {
    const m = Math.floor(diff / 60);
    const s = diff % 60;
    return `En ${m}m ${s}s`;
  }
  const h = Math.floor(diff / 3600);
  const m = Math.floor((diff % 3600) / 60);
  return `En ${h}h ${m}m`;
}

function todayStr() {
  const d = new Date();
  const pad = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

function copyText(elementId) {
  const text = document.getElementById(elementId)?.textContent || '';
  navigator.clipboard?.writeText(text).then(
    () => toast('Texto copiado al portapapeles', 'success'),
    () => toast('No se pudo copiar', 'error')
  );
}

// ------------------------------------------------------------------
// Theme
// ------------------------------------------------------------------
function initTheme() {
  const saved = localStorage.getItem('etlhub_theme') || 'dark';
  if (saved === 'light') {
    document.body.classList.add('light');
    document.getElementById('theme-btn').textContent = '🌙';
  } else {
    document.body.classList.remove('light');
    document.getElementById('theme-btn').textContent = '☀';
  }
}

function toggleTheme() {
  const isLight = document.body.classList.toggle('light');
  localStorage.setItem('etlhub_theme', isLight ? 'light' : 'dark');
  document.getElementById('theme-btn').textContent = isLight ? '🌙' : '☀';
}

// ------------------------------------------------------------------
// SSE Real-Time Connection
// ------------------------------------------------------------------
function connectSSE() {
  const badge = document.getElementById('sse-badge');
  const label = document.getElementById('sse-label');

  if (sse) sse.close();
  sse = new EventSource('/api/events');

  sse.addEventListener('connected', () => {
    badge.classList.remove('disconnected');
    label.textContent = 'En Vivo';
  });

  sse.addEventListener('status_change', (e) => {
    const payload = JSON.parse(e.data || '{}');
    fetchStatus();
    loadHistory(historyPage);

    if (monitoredEtl && payload.etl_name === monitoredEtl) {
      if (payload.status === 'running') {
        monitoredFinished = false;
        monitoredStartedAt = payload.started_at || new Date().toISOString();
        document.getElementById('live-pid-badge').textContent = `PID: ${payload.pid || '--'}`;
        updateLiveModalState('running');
      } else if (['success', 'error', 'cancelled'].includes(payload.status)) {
        monitoredFinished = true;
        updateLiveModalState(payload.status, payload.duration_seconds, payload.error_message);
      }
    }
  });

  sse.addEventListener('log', (e) => {
    const payload = JSON.parse(e.data || '{}');
    if (monitoredEtl && payload.etl_name === monitoredEtl) {
      const box = document.getElementById('live-log-console');
      if (box.dataset.placeholder === '1') {
        box.textContent = '';
        box.dataset.placeholder = '0';
      }
      box.textContent += payload.text || '';
      if (document.getElementById('live-autoscroll')?.checked) {
        box.scrollTop = box.scrollHeight;
      }
    }
  });

  sse.onerror = () => {
    badge.classList.add('disconnected');
    label.textContent = 'Reconectando...';
  };
}

// ------------------------------------------------------------------
// Fetch Status & Render Dashboard
// ------------------------------------------------------------------
async function fetchStatus() {
  try {
    const res = await fetch('/api/status');
    const data = await res.json();

    globalEtls = data.etls || {};
    globalGroups = data.groups || {};

    // KPIs
    document.getElementById('stat-total').textContent = data.stats.total_etls;
    document.getElementById('stat-active').textContent = data.stats.enabled_etls;
    document.getElementById('stat-running').textContent = data.stats.running_now;
    document.getElementById('stat-queued').textContent = data.stats.queued_now;
    document.getElementById('stat-errors').textContent = data.stats.errors_today;
    document.getElementById('stat-rate').textContent = `${data.stats.success_rate}%`;
    document.getElementById('stat-executions').textContent = data.stats.total_executions;
    document.getElementById('stat-uptime').textContent = data.stats.uptime;

    if (data.system) {
      document.getElementById('engine-subtitle').textContent =
        `${data.system.engine} • ${data.system.cpu_cores} núcleos • TZ ${data.system.timezone}`;
      document.getElementById('stat-memory').textContent = `RAM Hub: ${data.system.hub_memory_mb} MB`;
      document.getElementById('banner-mongo-db').textContent = data.system.mongo_database;
      document.getElementById('banner-mongo-uri').textContent = data.system.mongo_uri.replace('mongodb://', '');
      document.getElementById('banner-server-port').textContent = `:${data.system.server_port}`;
    }

    syncGroupFilterButtons();
    syncHistoryEtlDropdown();
    renderActiveStrip();
    renderGroupCards();
    renderETLs();
  } catch (err) {
    console.error('Error fetching status:', err);
  }
}

function syncGroupFilterButtons() {
  const container = document.getElementById('group-filters');
  const existing = new Set([...container.querySelectorAll('button')].map((b) => b.dataset.group));
  for (const [key, g] of Object.entries(globalGroups)) {
    if (!existing.has(key)) {
      const btn = document.createElement('button');
      btn.className = 'pill';
      btn.dataset.group = key;
      btn.textContent = g.display_name || key;
      btn.onclick = () => filterGroup(key);
      container.appendChild(btn);
    }
  }
}

function syncHistoryEtlDropdown() {
  const sel = document.getElementById('history-etl-filter');
  const currentVal = sel.value;
  const keys = Object.keys(globalEtls).sort();
  if (sel.options.length - 1 === keys.length) return;
  sel.innerHTML = '<option value="">Todos los ETLs</option>';
  for (const k of keys) {
    const opt = document.createElement('option');
    opt.value = k;
    opt.textContent = globalEtls[k].display_name || k;
    sel.appendChild(opt);
  }
  sel.value = currentVal;
}

function renderActiveStrip() {
  const strip = document.getElementById('active-strip');
  const chips = document.getElementById('active-chips');
  const activeList = Object.entries(globalEtls).filter(([, e]) => e.is_running || e.is_queued);

  if (!activeList.length) {
    strip.classList.remove('visible');
    chips.innerHTML = '';
    return;
  }

  strip.classList.add('visible');
  chips.innerHTML = activeList
    .map(([name, e]) => {
      const isRun = e.is_running;
      return `
        <div class="active-chip">
          <span class="status-dot ${isRun ? 'dot-running' : 'dot-queued'}"></span>
          <strong>${esc(e.display_name)}</strong>
          ${isRun ? `<span class="pid-tag">PID ${e.pid || '--'}</span>` : '<span class="badge badge-queued">En cola</span>'}
          ${isRun ? `<span class="mono-tag live-elapsed" data-start="${esc(e.current_started_at)}">${formatElapsed(e.current_started_at)}</span>` : ''}
          ${isRun ? `<button class="btn btn-xs btn-primary" onclick="openLiveMonitor('${esc(name)}')">👁 Consola</button>` : ''}
          <button class="btn btn-xs btn-outline-danger" onclick="cancelETL('${esc(name)}')">⏹ Detener</button>
        </div>
      `;
    })
    .join('');
}

function renderGroupCards() {
  const grid = document.getElementById('groups-grid');
  const entries = Object.entries(globalGroups);
  if (!entries.length) {
    grid.innerHTML = '';
    return;
  }

  grid.innerHTML = entries
    .map(([key, g]) => {
      const pct = Math.min(100, Math.round((g.active / Math.max(1, g.max_concurrent)) * 100));
      const modeLabel = g.execution_mode === 'sequential' ? 'Secuencial (1)' : `Paralelo (máx ${g.max_concurrent})`;
      return `
        <div class="group-card">
          <div class="group-card-top">
            <div class="group-title">📁 ${esc(g.display_name)}</div>
            <button class="btn btn-xs" onclick="openGroupConcurrencyModal('${esc(key)}')" title="Configurar concurrencia">
              ⚡ ${esc(modeLabel)}
            </button>
          </div>
          <div class="group-bar-track">
            <div class="group-bar-fill" style="width: ${pct}%;"></div>
          </div>
          <div class="group-meta">
            <span>Activos: <strong>${g.active} / ${g.max_concurrent}</strong></span>
            <span>En cola: <strong>${g.queued}</strong></span>
          </div>
          <div class="group-actions">
            <button class="btn btn-xs btn-outline-success" onclick="executeGroup('${esc(key)}')">▶ Ejecutar Activos</button>
            <button class="btn btn-xs" onclick="toggleGroup('${esc(key)}', true)">Activar Todos</button>
            <button class="btn btn-xs" onclick="toggleGroup('${esc(key)}', false)">Pausar Todos</button>
          </div>
        </div>
      `;
    })
    .join('');
}

function renderETLs() {
  const tbody = document.getElementById('etl-body');
  const query = (document.getElementById('etl-search')?.value || '').trim().toLowerCase();

  const grouped = {};
  for (const [name, info] of Object.entries(globalEtls)) {
    if (currentGroupFilter !== 'all' && info.group !== currentGroupFilter) continue;

    if (currentStatusFilter === 'enabled' && !info.enabled) continue;
    if (currentStatusFilter === 'disabled' && info.enabled) continue;
    if (currentStatusFilter === 'running' && !info.is_running && !info.is_queued) continue;
    if (currentStatusFilter === 'error' && info.last_status !== 'error') continue;

    if (query) {
      const hay = `${name} ${info.display_name} ${info.py_file} ${info.group}`.toLowerCase();
      if (!hay.includes(query)) continue;
    }

    const g = info.group || 'default';
    if (!grouped[g]) grouped[g] = [];
    grouped[g].push({ name, ...info });
  }

  const groupKeys = Object.keys(grouped).sort();
  if (!groupKeys.length) {
    tbody.innerHTML = '<tr><td colspan="7" class="empty-cell">No se encontraron procesos ETL con los filtros actuales.</td></tr>';
    return;
  }

  const rowsHtml = [];
  for (const gKey of groupKeys) {
    const gInfo = globalGroups[gKey];
    const gTitle = gInfo?.display_name || gKey;
    rowsHtml.push(`
      <tr class="group-divider">
        <td colspan="7">📁 ${esc(gTitle)} (${grouped[gKey].length})</td>
      </tr>
    `);

    for (const etl of grouped[gKey]) {
      const rowCls = etl.is_running
        ? 'row-running'
        : etl.is_queued
        ? 'row-queued'
        : !etl.enabled
        ? 'row-disabled'
        : '';

      const statusBadge = getStatusBadge(etl);
      const resultBadge = getResultBadge(etl);
      const nextRunHtml = etl.next_run
        ? `<div class="next-run" data-next="${esc(etl.next_run)}">Próx: ${formatCountdown(etl.next_run)}</div>`
        : '<div class="next-run">Sin programación activa</div>';

      const primaryAction = etl.is_running
        ? `<button class="btn btn-xs btn-primary" onclick="openLiveMonitor('${esc(etl.name)}')">👁 Consola</button>
           <button class="btn btn-xs btn-danger" onclick="cancelETL('${esc(etl.name)}')">⏹</button>`
        : etl.is_queued
        ? `<button class="btn btn-xs btn-outline-danger" onclick="cancelETL('${esc(etl.name)}')">⏹ Quitar</button>`
        : `<button class="btn btn-xs btn-success" onclick="runETL('${esc(etl.name)}')">▶ Ejecutar</button>`;

      rowsHtml.push(`
        <tr class="${rowCls}">
          <td>
            ${statusBadge}
            ${etl.is_running && etl.pid ? `<div class="mono-tag" style="margin-top:4px;font-size:10.5px;">PID ${etl.pid} • <span class="live-elapsed" data-start="${esc(etl.current_started_at)}">${formatElapsed(etl.current_started_at)}</span></div>` : ''}
          </td>
          <td>
            <div style="font-weight: 700;">${esc(etl.display_name)}</div>
            <span class="mono-tag">${esc(etl.py_file)}</span>
          </td>
          <td>
            <div>
              <span class="sched-tag">${esc(etl.schedule_desc)}</span>
              <button class="btn btn-ghost btn-xs" onclick="openScheduleModal('${esc(etl.name)}')" title="Editar horario">✎</button>
            </div>
            ${nextRunHtml}
          </td>
          <td>
            <div style="font-size: 12.5px; font-weight: 600;">${formatDatetime(etl.last_run)}</div>
            <div style="display:flex; gap:6px; align-items:center; margin-top:4px; flex-wrap:wrap;">
              ${resultBadge}
              <button class="btn btn-xs" onclick="openJobHistoryModal('${esc(etl.name)}')">🕒 ${etl.total_runs}</button>
            </div>
          </td>
          <td style="font-family: var(--mono); font-size: 12px;">${formatDuration(etl.last_duration)}</td>
          <td style="text-align: center;">
            <label class="switch" title="Guardar logs en base de datos">
              <input type="checkbox" ${etl.save_logs ? 'checked' : ''} onchange="toggleSaveLogs('${esc(etl.name)}', this.checked)" />
              <span class="slider"></span>
            </label>
          </td>
          <td>
            <div class="actions-cell">
              ${primaryAction}
              <button class="btn btn-xs ${etl.enabled ? 'btn-outline-warning' : 'btn-outline-success'}" onclick="toggleETL('${esc(etl.name)}')">
                ${etl.enabled ? '⏸ Pausar' : '▶ Activar'}
              </button>
              <button class="btn btn-xs" onclick="openScheduleModal('${esc(etl.name)}')" title="Editar horario">🕒</button>
            </div>
          </td>
        </tr>
      `);
    }
  }

  tbody.innerHTML = rowsHtml.join('');
}

function getStatusBadge(etl) {
  if (etl.is_running) return '<span class="badge badge-running"><span class="dot-live"></span> Ejecutando</span>';
  if (etl.is_queued) return '<span class="badge badge-queued">⏳ En Cola</span>';
  if (!etl.enabled) return '<span class="badge badge-disabled">Pausado</span>';
  if (etl.last_status === 'error') return '<span class="badge badge-error">Error</span>';
  if (etl.last_status === 'cancelled') return '<span class="badge badge-cancelled">Cancelado</span>';
  return '<span class="badge badge-idle">Listo</span>';
}

function getResultBadge(etl) {
  if (etl.is_running) return '<span class="badge badge-running">En curso</span>';
  if (etl.last_status === 'success') return '<span class="badge badge-success">✓ Éxito</span>';
  if (etl.last_status === 'error') {
    return `<button class="btn btn-xs btn-outline-danger" onclick="showErrorModal('${esc(etl.name)}')">✕ Error</button>`;
  }
  if (etl.last_status === 'cancelled') return '<span class="badge badge-cancelled">⏹ Cancelado</span>';
  return '<span class="badge badge-disabled">Sin ejecutar</span>';
}

// ------------------------------------------------------------------
// Filters
// ------------------------------------------------------------------
function filterGroup(group) {
  currentGroupFilter = group;
  document.querySelectorAll('#group-filters .pill').forEach((b) => {
    b.classList.toggle('active', b.dataset.group === group);
  });
  renderETLs();
}

function filterStatus(status) {
  currentStatusFilter = status;
  document.querySelectorAll('#status-filters .pill').forEach((b) => {
    b.classList.toggle('active', b.dataset.status === status);
  });
  renderETLs();
}

// ------------------------------------------------------------------
// Actions: Execute, Cancel, Toggle, Group Batch
// ------------------------------------------------------------------
async function runETL(name) {
  const etl = globalEtls[name] || {};
  if (!confirm(`¿Ejecutar ahora "${etl.display_name || name}"?`)) return;

  openLiveMonitor(name, true);
  try {
    const res = await fetch(`/api/execute/${encodeURIComponent(name)}`, { method: 'POST' });
    const data = await res.json();
    if (!res.ok) {
      toast(data.error || 'No se pudo iniciar', 'error');
    } else if (data.status === 'queued') {
      toast(`${etl.display_name || name} puesto en cola`, 'warning');
    } else {
      toast(`Ejecutando ${etl.display_name || name}`, 'success');
    }
    fetchStatus();
  } catch (err) {
    toast('Error de conexión al ejecutar ETL', 'error');
  }
}

async function cancelETL(name) {
  const etl = globalEtls[name] || {};
  if (!confirm(`¿Detener/cancelar el proceso "${etl.display_name || name}"?`)) return;
  try {
    const res = await fetch(`/api/cancel/${encodeURIComponent(name)}`, { method: 'POST' });
    const data = await res.json();
    toast(`Cancelación enviada (${data.status})`, 'warning');
    fetchStatus();
  } catch {
    toast('Error al cancelar proceso', 'error');
  }
}

async function cancelMonitoredETL() {
  if (!monitoredEtl) return;
  await cancelETL(monitoredEtl);
}

async function toggleETL(name) {
  try {
    const res = await fetch(`/api/toggle/${encodeURIComponent(name)}`, { method: 'POST' });
    const data = await res.json();
    if (res.ok) {
      toast(`${name}: ${data.enabled ? 'Activado' : 'Pausado'}`, data.enabled ? 'success' : 'warning');
      fetchStatus();
    }
  } catch {
    toast('Error al cambiar estado', 'error');
  }
}

async function toggleSaveLogs(name, saveLogs) {
  try {
    await fetch(`/api/toggle_logs/${encodeURIComponent(name)}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ save_logs: saveLogs }),
    });
    toast(`Logs ${saveLogs ? 'activados' : 'desactivados'} para ${name}`, 'info');
  } catch {
    toast('Error al actualizar preferencia de logs', 'error');
  }
}

async function executeGroup(groupKey) {
  if (!confirm(`¿Ejecutar todos los ETLs activos del grupo "${globalGroups[groupKey]?.display_name || groupKey}"?`)) return;
  try {
    const res = await fetch(`/api/group/${encodeURIComponent(groupKey)}/execute`, { method: 'POST' });
    const data = await res.json();
    toast(`Grupo iniciado: ${data.triggered?.length || 0} procesos enviados`, 'success');
    fetchStatus();
  } catch {
    toast('Error al ejecutar grupo', 'error');
  }
}

async function toggleGroup(groupKey, enabled) {
  try {
    const res = await fetch(`/api/group/${encodeURIComponent(groupKey)}/toggle`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ enabled }),
    });
    const data = await res.json();
    toast(`${data.count} ETLs ${enabled ? 'activados' : 'pausados'} en ${groupKey}`, enabled ? 'success' : 'warning');
    fetchStatus();
  } catch {
    toast('Error al modificar grupo', 'error');
  }
}

// ------------------------------------------------------------------
// Live Console Monitor
// ------------------------------------------------------------------
async function openLiveMonitor(etlName, isNew = false) {
  const etl = globalEtls[etlName] || {};
  monitoredEtl = etlName;
  monitoredFinished = false;
  monitoredStartedAt = etl.current_started_at || new Date().toISOString();

  document.getElementById('live-etl-title').textContent = etl.display_name || etlName;
  document.getElementById('live-py-badge').textContent = etl.py_file || `${etlName}.py`;
  document.getElementById('live-group-badge').textContent = etl.group || 'default';
  document.getElementById('live-pid-badge').textContent = `PID: ${etl.pid || '--'}`;
  document.getElementById('live-timer-display').textContent = formatElapsed(monitoredStartedAt);

  const box = document.getElementById('live-log-console');
  box.textContent = 'Conectando a salida del proceso en tiempo real...\n';
  box.dataset.placeholder = '1';

  updateLiveModalState('running');
  openModal('liveMonitorModal');

  if (!isNew) {
    try {
      const res = await fetch(`/api/live_logs/${encodeURIComponent(etlName)}`);
      const data = await res.json();
      if (data.status === 'running') {
        monitoredStartedAt = data.started_at || monitoredStartedAt;
        document.getElementById('live-pid-badge').textContent = `PID: ${data.pid || '--'}`;
        if (data.log) {
          box.textContent = data.log;
          box.dataset.placeholder = '0';
          box.scrollTop = box.scrollHeight;
        }
      }
    } catch {
      // ignore
    }
  }
}

function updateLiveModalState(status, durationSec = null, errorMsg = null) {
  const badge = document.getElementById('live-status-badge');
  const sub = document.getElementById('live-subtext');
  const cancelBtn = document.getElementById('live-cancel-btn');

  if (status === 'running') {
    badge.className = 'badge badge-running';
    badge.innerHTML = '<span class="dot-live"></span> Ejecutando en vivo';
    sub.textContent = 'Transmitiendo salida stdout/stderr en tiempo real...';
    cancelBtn.style.display = 'inline-flex';
  } else if (status === 'success') {
    badge.className = 'badge badge-success';
    badge.textContent = '✓ Completado exitosamente';
    sub.textContent = `Duración total: ${formatDuration(durationSec)}`;
    cancelBtn.style.display = 'none';
  } else if (status === 'cancelled') {
    badge.className = 'badge badge-cancelled';
    badge.textContent = '⏹ Proceso Cancelado';
    sub.textContent = errorMsg || 'Detenido por el usuario';
    cancelBtn.style.display = 'none';
  } else {
    badge.className = 'badge badge-error';
    badge.textContent = '✕ Error en la Ejecución';
    sub.textContent = errorMsg || 'Revisa la consola para ver el detalle del error.';
    cancelBtn.style.display = 'none';
  }
}

// ------------------------------------------------------------------
// History
// ------------------------------------------------------------------
function setHistoryFilterToday() {
  const t = todayStr();
  document.getElementById('history-start-date').value = t;
  document.getElementById('history-end-date').value = t;
  loadHistory(1);
}

function setHistoryFilterDays(days) {
  const end = new Date();
  const start = new Date(Date.now() - (days - 1) * 86400000);
  const fmt = (d) => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
  document.getElementById('history-start-date').value = fmt(start);
  document.getElementById('history-end-date').value = fmt(end);
  loadHistory(1);
}

function clearHistoryDateFilter() {
  document.getElementById('history-start-date').value = '';
  document.getElementById('history-end-date').value = '';
  loadHistory(1);
}

async function loadHistory(page = 1) {
  historyPage = page;
  const startDate = document.getElementById('history-start-date')?.value || '';
  const endDate = document.getElementById('history-end-date')?.value || '';
  const etlName = document.getElementById('history-etl-filter')?.value || '';
  const status = document.getElementById('history-status-filter')?.value || 'all';

  let url = `/api/history?limit=${historyPageSize}&page=${historyPage}`;
  if (startDate) url += `&start_date=${encodeURIComponent(startDate)}`;
  if (endDate) url += `&end_date=${encodeURIComponent(endDate)}`;
  if (etlName) url += `&etl_name=${encodeURIComponent(etlName)}`;
  if (status && status !== 'all') url += `&status=${encodeURIComponent(status)}`;

  try {
    const res = await fetch(url);
    const data = await res.json();
    const records = data.records || [];
    const total = Number(data.total || 0);

    document.getElementById('history-total-info').textContent = `Total de registros: ${total}`;
    const tbody = document.getElementById('history-body');

    if (!records.length) {
      tbody.innerHTML = '<tr><td colspan="8" class="empty-cell">No se encontraron ejecuciones para el filtro seleccionado.</td></tr>';
      renderPagination('history-pagination', 'history-page-info', total, historyPage, historyPageSize, loadHistory);
      return;
    }

    tbody.innerHTML = records
      .map((row) => {
        const badge = formatHistoryStatus(row.status);
        return `
          <tr>
            <td style="font-size:12px; font-weight:600; white-space:nowrap;">${formatDatetime(row.started_at)}</td>
            <td>
              <div style="font-weight:600;">${esc(row.display_name || row.etl_name)}</div>
              ${row.py_file ? `<span class="mono-tag">${esc(row.py_file)}</span>` : ''}
            </td>
            <td style="font-size:12px; color: var(--text-muted);">${esc(row.group_name || '-')}</td>
            <td>${badge}</td>
            <td style="font-family:var(--mono); font-size:12px;">${formatDuration(row.duration_seconds)}</td>
            <td><span class="mono-tag">${esc(row.triggered_by || 'schedule')}</span></td>
            <td style="font-family:var(--mono); font-size:11.5px; color:var(--text-muted);">${row.pid || '-'}</td>
            <td style="text-align:center;">
              <button class="btn btn-xs" onclick="showHistoryDetail(${row.id})">📄 Ver Log</button>
            </td>
          </tr>
        `;
      })
      .join('');

    renderPagination('history-pagination', 'history-page-info', total, historyPage, historyPageSize, loadHistory);
  } catch (err) {
    console.error('Error loading history:', err);
  }
}

function formatHistoryStatus(st) {
  if (st === 'success') return '<span class="badge badge-success">✓ Éxito</span>';
  if (st === 'running') return '<span class="badge badge-running"><span class="dot-live"></span> Ejecutando</span>';
  if (st === 'cancelled') return '<span class="badge badge-cancelled">⏹ Cancelado</span>';
  return '<span class="badge badge-error">✕ Error</span>';
}

function renderPagination(ulId, infoId, total, currentPage, pageSize, onPageClick) {
  const totalPages = Math.max(1, Math.ceil(total / pageSize));
  const startItem = total === 0 ? 0 : (currentPage - 1) * pageSize + 1;
  const endItem = Math.min(total, currentPage * pageSize);
  document.getElementById(infoId).textContent =
    `Mostrando ${startItem}-${endItem} de ${total} • Página ${currentPage} de ${totalPages}`;

  const container = document.getElementById(ulId);
  container.innerHTML = '';
  if (totalPages <= 1) return;

  const mkBtn = (label, page, disabled, active = false) => {
    const b = document.createElement('button');
    b.className = `btn btn-xs ${active ? 'btn-primary' : ''}`;
    b.textContent = label;
    b.disabled = disabled;
    if (!disabled) b.onclick = () => onPageClick(page);
    return b;
  };

  container.appendChild(mkBtn('« Ant', currentPage - 1, currentPage <= 1));
  let s = Math.max(1, currentPage - 2);
  let e = Math.min(totalPages, s + 4);
  if (e - s < 4) s = Math.max(1, e - 4);
  for (let p = s; p <= e; p++) {
    container.appendChild(mkBtn(String(p), p, false, p === currentPage));
  }
  container.appendChild(mkBtn('Sig »', currentPage + 1, currentPage >= totalPages));
}

// ------------------------------------------------------------------
// Per-Job History Modal
// ------------------------------------------------------------------
function openJobHistoryModal(etlName) {
  jobHistoryEtl = etlName;
  const etl = globalEtls[etlName] || {};
  document.getElementById('job-history-subtitle').textContent =
    `${etl.display_name || etlName} (${etl.py_file || etlName}) • Grupo: ${etl.group || 'default'}`;
  const t = todayStr();
  document.getElementById('job-modal-start-date').value = t;
  document.getElementById('job-modal-end-date').value = t;
  openModal('jobHistoryModal');
  loadJobHistory(1);
}

function setJobModalFilterToday() {
  const t = todayStr();
  document.getElementById('job-modal-start-date').value = t;
  document.getElementById('job-modal-end-date').value = t;
  loadJobHistory(1);
}

function clearJobModalDateFilter() {
  document.getElementById('job-modal-start-date').value = '';
  document.getElementById('job-modal-end-date').value = '';
  loadJobHistory(1);
}

async function loadJobHistory(page = 1) {
  if (!jobHistoryEtl) return;
  jobHistoryPage = page;
  const startDate = document.getElementById('job-modal-start-date').value;
  const endDate = document.getElementById('job-modal-end-date').value;
  let url = `/api/history?etl_name=${encodeURIComponent(jobHistoryEtl)}&limit=${jobHistoryPageSize}&page=${jobHistoryPage}`;
  if (startDate) url += `&start_date=${encodeURIComponent(startDate)}`;
  if (endDate) url += `&end_date=${encodeURIComponent(endDate)}`;

  const tbody = document.getElementById('job-history-body');
  try {
    const res = await fetch(url);
    const data = await res.json();
    const records = data.records || [];
    const total = Number(data.total || 0);

    if (!records.length) {
      tbody.innerHTML = '<tr><td colspan="6" class="empty-cell">No hay ejecuciones para las fechas seleccionadas.</td></tr>';
      renderPagination('job-history-pagination', 'job-history-page-info', 0, 1, jobHistoryPageSize, loadJobHistory);
      return;
    }

    tbody.innerHTML = records
      .map((row) => `
        <tr>
          <td style="font-size:12px; font-weight:600;">${formatDatetime(row.started_at)}</td>
          <td>${formatHistoryStatus(row.status)}</td>
          <td style="font-family:var(--mono); font-size:12px;">${formatDuration(row.duration_seconds)}</td>
          <td><span class="mono-tag">${esc(row.triggered_by || 'schedule')}</span></td>
          <td style="font-size:12px; color:${row.error_message ? 'var(--danger)' : 'var(--text-muted)'}; max-width:340px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">
            ${esc(row.error_message || 'OK')}
          </td>
          <td style="text-align:center;">
            <button class="btn btn-xs btn-primary" onclick="showHistoryDetail(${row.id})">📄 Log</button>
          </td>
        </tr>
      `)
      .join('');

    renderPagination('job-history-pagination', 'job-history-page-info', total, jobHistoryPage, jobHistoryPageSize, loadJobHistory);
  } catch {
    tbody.innerHTML = '<tr><td colspan="6" class="empty-cell">Error cargando historial</td></tr>';
  }
}

async function purgeJobLogsQuick() {
  if (!jobHistoryEtl) return;
  if (!confirm(`¿Eliminar permanentemente todos los logs de "${jobHistoryEtl}"?`)) return;
  const res = await fetch('/api/purge_logs', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ days: 0, etl_name: jobHistoryEtl }),
  });
  const data = await res.json();
  if (res.ok) {
    toast(`Eliminados ${data.deleted_records} registros`, 'success');
    loadJobHistory(1);
    loadHistory(historyPage);
    fetchStatus();
  }
}

// ------------------------------------------------------------------
// Log Detail & Error Modal
// ------------------------------------------------------------------
async function showHistoryDetail(execId) {
  try {
    const res = await fetch(`/api/history_detail/${execId}`);
    const data = await res.json();
    document.getElementById('log-etl-title').textContent = `${data.display_name || data.etl_name} (${data.py_file || ''})`;
    document.getElementById('log-execution-time').textContent =
      `Ejecución #${data.id} • Iniciado: ${formatDatetime(data.started_at)} • Duración: ${formatDuration(data.duration_seconds)}`;
    let content = data.execution_log || '';
    if (data.error_message) {
      content += `\n--- ERROR REGISTRADO ---\n${data.error_message}`;
    }
    if (!content.trim()) {
      content = 'No se capturó salida de log (la opción de guardar logs estaba desactivada o no generó texto).';
    }
    document.getElementById('log-content-box').textContent = content;
    openModal('logModal');
  } catch {
    toast('No se pudo cargar el detalle del log', 'error');
  }
}

function showErrorModal(etlName) {
  const etl = globalEtls[etlName];
  if (!etl) return;
  document.getElementById('log-etl-title').textContent = `Último Error — ${etl.display_name}`;
  document.getElementById('log-execution-time').textContent = `Fecha: ${formatDatetime(etl.last_run)}`;
  document.getElementById('log-content-box').textContent = etl.last_error_message || 'Error desconocido';
  openModal('logModal');
}

// ------------------------------------------------------------------
// Schedule Editor
// ------------------------------------------------------------------
function openScheduleModal(etlName) {
  const etl = globalEtls[etlName];
  if (!etl) return;
  document.getElementById('edit-etl-name').value = etlName;
  document.getElementById('edit-display-name').textContent = `${etl.display_name} (${etl.py_file})`;

  const sched = etl.schedule_config || {};
  const stype = sched.type || 'interval';
  document.getElementById('schedule-type').value = stype;

  if (stype === 'interval') {
    document.getElementById('sched-minutes').value = sched.every_minutes || 5;
    if (Array.isArray(sched.active_hours) && sched.active_hours.length === 2) {
      document.getElementById('sched-start-time').value = sched.active_hours[0];
      document.getElementById('sched-end-time').value = sched.active_hours[1];
    }
  } else if (stype === 'fixed_times') {
    document.getElementById('sched-fixed-times').value = (sched.times || []).join(', ');
  } else if (stype === 'cron') {
    document.getElementById('sched-cron-expr').value = sched.expression || '0 * * * *';
  }
  onScheduleTypeChange();
  openModal('scheduleModal');
}

function onScheduleTypeChange() {
  const t = document.getElementById('schedule-type').value;
  document.getElementById('section-interval').style.display = t === 'interval' ? 'block' : 'none';
  document.getElementById('section-fixed').style.display = t === 'fixed_times' ? 'block' : 'none';
  document.getElementById('section-cron').style.display = t === 'cron' ? 'block' : 'none';
}

async function saveSchedule() {
  const etlName = document.getElementById('edit-etl-name').value;
  const stype = document.getElementById('schedule-type').value;
  const payload = { type: stype };

  if (stype === 'interval') {
    payload.every_minutes = parseInt(document.getElementById('sched-minutes').value, 10) || 5;
    payload.active_hours = [
      document.getElementById('sched-start-time').value || '05:00',
      document.getElementById('sched-end-time').value || '21:00',
    ];
  } else if (stype === 'fixed_times') {
    payload.times = document.getElementById('sched-fixed-times').value
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean);
  } else if (stype === 'cron') {
    payload.expression = document.getElementById('sched-cron-expr').value.trim() || '0 * * * *';
  }

  const res = await fetch(`/api/update_schedule/${encodeURIComponent(etlName)}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  if (res.ok) {
    closeModal('scheduleModal');
    toast('Horario actualizado correctamente', 'success');
    fetchStatus();
  } else {
    toast('Error al guardar horario', 'error');
  }
}

// ------------------------------------------------------------------
// Global Config & Group Concurrency
// ------------------------------------------------------------------
async function openGlobalConfigModal() {
  try {
    const res = await fetch('/api/get_global_config');
    const data = await res.json();
    document.getElementById('cfg-mongo-uri').value = data.mongo_uri || '';
    document.getElementById('cfg-mongo-db').value = data.mongo_database || '';
    document.getElementById('cfg-server-port').value = data.server_port || 6789;
    document.getElementById('cfg-timeout-mins').value = data.job_timeout_minutes || 60;

    const tbody = document.getElementById('cfg-connections-body');
    tbody.innerHTML = (data.connections || [])
      .map((c) => `
        <tr>
          <td><strong>${esc(c.name)}</strong></td>
          <td><span class="badge ${c.type === 'MongoDB' ? 'badge-success' : 'badge-idle'}">${esc(c.type)}</span></td>
          <td style="font-family:var(--mono); font-size:12px;">${esc(c.target)}</td>
          <td style="font-family:var(--mono); font-size:12px;">${esc(c.database)}</td>
          <td>${esc(c.pool)}</td>
        </tr>
      `)
      .join('');
    openModal('globalConfigModal');
  } catch {
    toast('Error cargando configuración global', 'error');
  }
}

async function saveGlobalConfig() {
  const mongo_uri = document.getElementById('cfg-mongo-uri').value.trim();
  const mongo_database = document.getElementById('cfg-mongo-db').value.trim();
  const server_port = parseInt(document.getElementById('cfg-server-port').value, 10) || 6789;
  const job_timeout_minutes = parseInt(document.getElementById('cfg-timeout-mins').value, 10) || 60;

  if (!mongo_uri || !mongo_database) {
    toast('Completa la URI y base de datos de MongoDB', 'warning');
    return;
  }

  const res = await fetch('/api/update_global_config', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ mongo_uri, mongo_database, server_port, job_timeout_minutes }),
  });
  const data = await res.json();
  if (res.ok) {
    closeModal('globalConfigModal');
    toast(
      data.port_changed
        ? `Guardado. Reinicia el servicio para usar el puerto ${server_port}.`
        : 'Configuración guardada correctamente',
      'success'
    );
    fetchStatus();
  } else {
    toast(data.error || 'Error al guardar', 'error');
  }
}

function openGroupConcurrencyModal(groupKey) {
  const g = globalGroups[groupKey];
  if (!g) return;
  document.getElementById('conc-group-key').value = groupKey;
  document.getElementById('conc-group-name').textContent = g.display_name || groupKey;
  document.getElementById('conc-mode').value = g.execution_mode === 'sequential' ? 'sequential' : 'parallel';
  document.getElementById('conc-max').value = g.max_concurrent || 5;
  onConcModeChange();
  openModal('groupConcurrencyModal');
}

function onConcModeChange() {
  const mode = document.getElementById('conc-mode').value;
  document.getElementById('conc-max-wrap').style.display = mode === 'parallel' ? 'block' : 'none';
}

async function saveGroupConcurrency() {
  const key = document.getElementById('conc-group-key').value;
  const execution_mode = document.getElementById('conc-mode').value;
  const max_concurrent = parseInt(document.getElementById('conc-max').value, 10) || 1;

  const res = await fetch(`/api/group/${encodeURIComponent(key)}/concurrency`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ execution_mode, max_concurrent }),
  });
  if (res.ok) {
    closeModal('groupConcurrencyModal');
    toast('Concurrencia del grupo actualizada', 'success');
    fetchStatus();
  } else {
    toast('Error al actualizar concurrencia', 'error');
  }
}

// ------------------------------------------------------------------
// Purge & Reload
// ------------------------------------------------------------------
function openPurgeModal() {
  openModal('purgeModal');
}

async function executePurge() {
  const sel = document.querySelector('input[name="purgeOption"]:checked');
  if (!sel) return;
  const days = parseInt(sel.value, 10);
  const msg = days === 0 ? '¿Eliminar TODO el historial de ejecuciones?' : `¿Eliminar logs de más de ${days} días?`;
  if (!confirm(msg)) return;

  const res = await fetch('/api/purge_logs', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ days }),
  });
  const data = await res.json();
  if (res.ok) {
    closeModal('purgeModal');
    toast(`Purga completada: ${data.deleted_records} registros eliminados`, 'success');
    loadHistory(1);
    fetchStatus();
  }
}

async function purgeAllLogsQuick() {
  if (!confirm('¿Estás seguro de vaciar TODO el historial de ejecuciones?')) return;
  const res = await fetch('/api/purge_logs', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ days: 0 }),
  });
  const data = await res.json();
  if (res.ok) {
    toast(`Historial vaciado (${data.deleted_records} registros)`, 'success');
    loadHistory(1);
    fetchStatus();
  }
}

async function reloadConfig() {
  const res = await fetch('/api/reload', { method: 'POST' });
  if (res.ok) {
    toast('Configuración YAML recargada en caliente', 'success');
    fetchStatus();
  } else {
    toast('Error al recargar configuración', 'error');
  }
}

// ------------------------------------------------------------------
// 1-Second UI Tick (Elapsed Timers & Next-Run Countdowns)
// ------------------------------------------------------------------
setInterval(() => {
  document.querySelectorAll('.live-elapsed').forEach((el) => {
    el.textContent = formatElapsed(el.dataset.start);
  });
  document.querySelectorAll('.next-run[data-next]').forEach((el) => {
    el.textContent = `Próx: ${formatCountdown(el.dataset.next)}`;
  });
  if (monitoredEtl && !monitoredFinished && monitoredStartedAt) {
    document.getElementById('live-timer-display').textContent = formatElapsed(monitoredStartedAt);
  }
}, 1000);

// ------------------------------------------------------------------
// Init
// ------------------------------------------------------------------
initTheme();
document.getElementById('history-start-date').value = todayStr();
document.getElementById('history-end-date').value = todayStr();
connectSSE();
fetchStatus();
loadHistory(1);

// Gentle fallback sync (SSE handles instant updates)
setInterval(fetchStatus, 10000);
setInterval(() => loadHistory(historyPage), 30000);
