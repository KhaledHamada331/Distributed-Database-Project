/* ── Config ───────────────────────────────────────────────── */
const API = '/api';
const getToken = () => document.getElementById('client-token').value.trim();

const headers = () => ({
  'Content-Type': 'application/json',
  'X-Client-Token': getToken()
});

/* ── Tab routing ──────────────────────────────────────────── */
const titles = { dashboard:'Dashboard', tables:'Tables', data:'Data', shards:'Shard Map', logs:'System Logs' };

document.querySelectorAll('.nav-item').forEach(btn => {
  btn.addEventListener('click', () => {
    const tab = btn.dataset.tab;
    document.querySelectorAll('.nav-item').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
    btn.classList.add('active');
    document.getElementById('tab-' + tab).classList.add('active');
    document.getElementById('page-title').textContent = titles[tab];
    if (tab === 'dashboard') refresh();
    if (tab === 'tables')    loadTables();
    if (tab === 'shards')    loadShards();
    if (tab === 'logs')      loadLogs();
  });
});

/* ── Toast ────────────────────────────────────────────────── */
let toastTimer;
function toast(msg, type = 'ok') {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.className = `toast show ${type}`;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.remove('show'), 3000);
}

/* ── Result boxes ─────────────────────────────────────────── */
function showResult(id, msg, ok) {
  const el = document.getElementById(id);
  el.textContent = msg;
  el.className = 'result-box ' + (ok ? 'ok' : 'err');
}

/* ── API call helper ──────────────────────────────────────── */
async function api(path, method = 'GET', body = null) {
  const opts = { method, headers: headers() };
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(API + path, opts);
  const text = await res.text();
  let data;
  try { data = JSON.parse(text); } catch { data = text; }
  return { ok: res.ok, status: res.status, data };
}

/* ── Connection indicator ─────────────────────────────────── */
async function checkConnection() {
  const dot = document.getElementById('conn-dot');
  const lbl = document.getElementById('conn-label');
  try {
    const r = await fetch(API + '/status', { headers: headers() });
    if (r.ok) {
      dot.className = 'status-dot ok';
      lbl.textContent = 'Connected';
    } else {
      dot.className = 'status-dot err';
      lbl.textContent = 'Auth error';
    }
  } catch {
    dot.className = 'status-dot err';
    lbl.textContent = 'Disconnected';
  }
}

/* ── Dashboard ────────────────────────────────────────────── */
async function refresh() {
  await checkConnection();
  const { ok, data } = await api('/status');
  if (!ok) return;
  const nodes = data.nodes || [];
  const tables = data.tables || [];
  const healthy = nodes.filter(n => n.status === 'healthy').length;
  const offline  = nodes.filter(n => n.status === 'offline').length;
  const shards   = tables.reduce((acc, t) => acc + (t.shard_count || 0), 0);

  document.getElementById('stat-healthy').textContent = healthy;
  document.getElementById('stat-offline').textContent = offline;
  document.getElementById('stat-tables').textContent  = tables.length;
  document.getElementById('stat-shards').textContent  = shards;

  const grid = document.getElementById('node-grid');
  grid.innerHTML = nodes.map(n => `
    <div class="node-card ${n.status}">
      <div class="node-id">${n.node_id}</div>
      <div class="node-url">${n.url}</div>
      <span class="node-status ${n.status}">${n.status}</span>
      <div style="font-size:10px;color:var(--text-dim);margin-top:6px">${n.role} · checked ${fmtTime(n.last_checked)}</div>
    </div>`).join('');
}

function fmtTime(ts) {
  if (!ts) return '—';
  try { return new Date(ts).toLocaleTimeString(); } catch { return ts; }
}

/* ── Tables ───────────────────────────────────────────────── */
let colCount = 0;

function addColumn() {
  colCount++;
  const id = `col-${colCount}`;
  const div = document.createElement('div');
  div.className = 'col-row';
  div.id = id;
  div.innerHTML = `
    <input class="input" id="${id}-name" placeholder="Column name"/>
    <input class="input" id="${id}-type" placeholder="Type e.g. VARCHAR(255), INT, TEXT"/>
    <button class="btn btn-outline btn-icon" onclick="document.getElementById('${id}').remove()">✕</button>`;
  document.getElementById('col-list').appendChild(div);
}

async function createTable() {
  const name   = document.getElementById('tbl-name').value.trim();
  const shards = parseInt(document.getElementById('tbl-shards').value) || 3;
  if (!name) { showResult('tbl-result', 'Table name is required', false); return; }

  const columns = [];
  document.querySelectorAll('[id^="col-"]').forEach(row => {
    if (row.classList.contains('col-row')) {
      const n = row.querySelector('[id$="-name"]')?.value.trim();
      const t = row.querySelector('[id$="-type"]')?.value.trim();
      if (n && t) columns.push({ name: n, type: t });
    }
  });
  if (columns.length === 0) { showResult('tbl-result', 'Add at least one column', false); return; }

  const { ok, data } = await api('/create_table', 'POST', { table_name: name, columns, shard_count: shards });
  if (ok) {
    showResult('tbl-result', `✓ Table "${name}" created with ${columns.length} columns, ${shards} shards`, true);
    toast(`Table "${name}" created!`);
    document.getElementById('col-list').innerHTML = '';
    document.getElementById('tbl-name').value = '';
  } else {
    showResult('tbl-result', `✗ ${data}`, false);
  }
}

let tableToDrop = null;

function dropTable() {
  const name = document.getElementById('drop-tbl-name').value.trim();
  if (!name) { showResult('drop-tbl-result', 'Table name is required', false); return; }
  
  tableToDrop = name;
  document.getElementById('confirm-text').innerHTML = `Are you sure you want to drop the table <b>${name}</b>?<br/>This action cannot be undone.`;
  document.getElementById('confirm-modal').classList.add('show');
}

// Modal event listeners
document.getElementById('modal-cancel').addEventListener('click', () => {
  tableToDrop = null;
  document.getElementById('confirm-modal').classList.remove('show');
});

document.getElementById('modal-confirm').addEventListener('click', async () => {
  if (!tableToDrop) return;
  const name = tableToDrop;
  tableToDrop = null;
  document.getElementById('confirm-modal').classList.remove('show');

  const { ok, data } = await api('/drop_table', 'POST', { table_name: name });
  if (ok) {
    showResult('drop-tbl-result', `✓ Table "${name}" dropped successfully`, true);
    toast(`Table "${name}" dropped!`, 'err');
    document.getElementById('drop-tbl-name').value = '';
    loadTables();
  } else {
    showResult('drop-tbl-result', `✗ ${data}`, false);
  }
});

async function loadTables() {
  const { ok, data } = await api('/status');
  if (!ok) return;
  const tables = data.tables || [];
  const el = document.getElementById('tables-list');
  if (tables.length === 0) { el.innerHTML = '<p style="color:var(--text-dim)">No tables yet.</p>'; return; }
  el.innerHTML = tables.map(t => `
    <div class="tdef-card">
      <div class="tdef-name">▦ ${t.table_name}</div>
      <div class="tdef-meta">Shards: ${t.shard_count} · Primary key: ${t.primary_key} · Created: ${fmtTime(t.created_at)}</div>
      <div>${(t.columns||[]).map(c => `<span class="col-badge">${c.name} <span style="color:var(--primary)">${c.type}</span></span>`).join('')}</div>
    </div>`).join('');
}

/* ── Data CRUD ────────────────────────────────────────────── */
async function insertRecord() {
  const table  = document.getElementById('ins-table').value.trim();
  const key    = document.getElementById('ins-key').value.trim();
  const raw    = document.getElementById('ins-values').value.trim();
  if (!table || !key || !raw) { showResult('ins-result', 'All fields required', false); return; }
  let values;
  try { values = JSON.parse(raw); } catch { showResult('ins-result', 'Invalid JSON', false); return; }
  const { ok, data } = await api('/insert', 'POST', { table_name: table, key, values });
  if (ok) { showResult('ins-result', `✓ Record inserted (key=${key})`, true); toast('Record inserted'); }
  else     showResult('ins-result', `✗ ${data}`, false);
}

async function queryRecords() {
  const table  = document.getElementById('qry-table').value.trim();
  const key    = document.getElementById('qry-key').value.trim();
  const filter = document.getElementById('qry-filter').value.trim();
  if (!table) return;
  const body = { table_name: table };
  if (key)    body.key    = key;
  if (filter) body.filter = filter;
  const { ok, data } = await api('/query', 'POST', body);
  const el = document.getElementById('qry-result');
  if (!ok) { el.innerHTML = `<div class="result-box err" style="display:block">✗ ${data}</div>`; return; }
  const rows = Array.isArray(data) ? data : [];
  if (rows.length === 0) { el.innerHTML = '<p style="color:var(--text-dim);margin-top:10px">No results.</p>'; return; }
  const cols = Object.keys(rows[0]);
  el.innerHTML = `<table>
    <thead><tr>${cols.map(c=>`<th>${c}</th>`).join('')}</tr></thead>
    <tbody>${rows.map(r=>`<tr>${cols.map(c=>`<td>${r[c]??'—'}</td>`).join('')}</tr>`).join('')}</tbody>
  </table>`;
}

async function updateRecord() {
  const table  = document.getElementById('upd-table').value.trim();
  const key    = document.getElementById('upd-key').value.trim();
  const raw    = document.getElementById('upd-values').value.trim();
  if (!table || !key || !raw) { showResult('upd-result', 'All fields required', false); return; }
  let values;
  try { values = JSON.parse(raw); } catch { showResult('upd-result', 'Invalid JSON', false); return; }
  const { ok, data } = await api('/update', 'PUT', { table_name: table, key, values });
  if (ok) { showResult('upd-result', `✓ Record updated (key=${key})`, true); toast('Record updated'); }
  else     showResult('upd-result', `✗ ${data}`, false);
}

async function deleteRecord() {
  const table = document.getElementById('del-table').value.trim();
  const key   = document.getElementById('del-key').value.trim();
  if (!table || !key) { showResult('del-result', 'Table and key required', false); return; }
  const { ok, data } = await api('/delete', 'DELETE', { table_name: table, key });
  if (ok) { showResult('del-result', `✓ Record deleted (key=${key})`, true); toast('Record deleted', 'err'); }
  else     showResult('del-result', `✗ ${data}`, false);
}

/* ── Shards ───────────────────────────────────────────────── */
async function loadShards() {
  const { ok, data } = await api('/status');
  if (!ok) return;
  const tables = data.tables || [];
  const el = document.getElementById('shard-view');
  if (tables.length === 0) { el.innerHTML = '<p style="color:var(--text-dim)">No tables yet.</p>'; return; }

  // For each table simulate shard chips (master returns shard_count but not detailed mapping here)
  el.innerHTML = tables.map(t => {
    const nodeColors = ['#6c63ff','#22d3a5','#f87171','#fbbf24','#67e8f9'];
    const shards = Array.from({length: t.shard_count}, (_, i) => {
      const nodeIdx = i % 3;
      const repIdx  = (i + 1) % 3;
      const nodeNames = ['slave1','slave2','slave3'];
      return `<div class="shard-chip">
        <div class="shard-id">Shard ${i}</div>
        <div class="shard-node" style="color:${nodeColors[nodeIdx % nodeColors.length]}">${nodeNames[nodeIdx]}</div>
        <div class="shard-rep">↩ ${nodeNames[repIdx]}</div>
      </div>`;
    }).join('');
    return `<div class="shard-table">
      <h3>▦ ${t.table_name} — ${t.shard_count} shards</h3>
      <div class="shard-grid">${shards}</div>
    </div>`;
  }).join('');
}

/* ── Logs ─────────────────────────────────────────────────── */
async function loadLogs() {
  const limit = document.getElementById('log-limit')?.value || 50;
  const { ok, data } = await api(`/logs?limit=${limit}`);
  const el = document.getElementById('log-list');
  if (!ok) { el.innerHTML = `<div class="result-box err" style="display:block">✗ ${data}</div>`; return; }
  const logs = Array.isArray(data) ? data : [];
  if (logs.length === 0) { el.innerHTML = '<p style="color:var(--text-dim)">No log entries yet.</p>'; return; }
  el.innerHTML = logs.map(l => `
    <div class="log-entry">
      <span class="log-ts">${fmtTime(l.created_at)}</span>
      <span class="log-event ${l.event_type}">${l.event_type}</span>
      <span class="log-table">${l.table_name || '—'}</span>
      <span class="log-node">${l.node_id || '—'}</span>
      <span class="log-detail">${l.detail || ''}</span>
    </div>`).join('');
}

/* ── Init ─────────────────────────────────────────────────── */
refresh();
setInterval(refresh, 10000); // auto-refresh dashboard every 10s
