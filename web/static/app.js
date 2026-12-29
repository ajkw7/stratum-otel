(() => {
  const SERVICE_COLORS = [
    '#38bdf8', '#818cf8', '#34d399', '#fbbf24',
    '#f472b6', '#fb923c', '#2dd4bf', '#a78bfa',
  ];

  const state = {
    activeTab: 'traces',
    selectedTraceId: null,
    selectedSpanId: null,
    autoRefreshTimer: null,
    serviceColorMap: new Map(),
    flameData: null,
    flameZoomId: 0,
  };

  const FLAME_PALETTE = [
    '#fb923c', '#f59e0b', '#f97316', '#ef4444',
    '#f472b6', '#ec4899', '#38bdf8', '#22d3ee',
    '#34d399', '#4ade80', '#a78bfa', '#fbbf24',
  ];

  // Stands for the frames left out of the middle of a deep stack.
  const TRUNCATED_FRAME = '[truncated]';

  function svcColor(name) {
    if (!state.serviceColorMap.has(name)) {
      const idx = state.serviceColorMap.size % SERVICE_COLORS.length;
      state.serviceColorMap.set(name, SERVICE_COLORS[idx]);
    }
    return state.serviceColorMap.get(name);
  }

  function esc(str) {
    return String(str ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function fmtMs(ns) {
    const ms = Number(ns || 0) / 1e6;
    if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
    if (ms >= 10) return `${ms.toFixed(1)} ms`;
    return `${ms.toFixed(2)} ms`;
  }

  function fmtBytes(bytes) {
    const b = Number(bytes || 0);
    if (b >= 1048576) return `${(b / 1048576).toFixed(2)} MB`;
    if (b >= 1024) return `${(b / 1024).toFixed(1)} KB`;
    return `${b} B`;
  }

  function fmtProfileValue(val, unit) {
    const v = Number(val || 0);
    const u = String(unit || '').toLowerCase();
    if (u === 'nanoseconds' || u === 'ns') return fmtMs(v);
    if (u === 'bytes' || u === 'b') return fmtBytes(v);
    if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`;
    if (v >= 1e3) return `${(v / 1e3).toFixed(1)}K`;
    return `${v}`;
  }

  function flameColor(name) {
    const s = String(name || '');
    if (s === TRUNCATED_FRAME) return '#64748b';
    const cut = s.indexOf('/') >= 0 ? s.slice(0, s.lastIndexOf('/') + 1) : (s.indexOf('.') >= 0 ? s.slice(0, s.indexOf('.')) : s);
    let h = 2166136261;
    for (let i = 0; i < cut.length; i++) {
      h ^= cut.charCodeAt(i);
      h = Math.imul(h, 16777619);
    }
    return FLAME_PALETTE[Math.abs(h) % FLAME_PALETTE.length];
  }

  function fmtTime(ns) {
    if (!ns) return '—';
    const d = new Date(Number(ns) / 1e6);
    return d.toLocaleTimeString([], { hour12: false });
  }

  function timeRangeBounds() {
    const val = document.getElementById('timeRange').value;
    if (val === 'all') return {};
    const nowNs = Date.now() * 1e6;
    const map = { '15m': 15 * 60, '1h': 3600, '6h': 6 * 3600, '24h': 24 * 3600 };
    const secs = map[val] || 3600;
    return {
      start_ns: Math.floor(nowNs - secs * 1e9),
      end_ns: Math.floor(nowNs + 60 * 1e9),
    };
  }

  let toastTimer = null;
  function showToast(msg, isError = false) {
    const el = document.getElementById('toast');
    el.textContent = msg;
    el.className = isError ? 'toast error' : 'toast';
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => el.classList.add('hidden'), 3200);
  }

  async function apiGet(path) {
    const resp = await fetch(path);
    if (!resp.ok) {
      const txt = await resp.text();
      throw new Error(txt || `HTTP ${resp.status}`);
    }
    return resp.json();
  }

  async function apiPost(path, body = {}) {
    const resp = await fetch(path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    if (!resp.ok) {
      const txt = await resp.text();
      throw new Error(txt || `HTTP ${resp.status}`);
    }
    return resp.json();
  }

  async function apiPut(path, body = {}) {
    const resp = await fetch(path, {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    if (!resp.ok) {
      const txt = await resp.text();
      throw new Error(txt || `HTTP ${resp.status}`);
    }
    return resp.json();
  }

  function switchTab(tab) {
    state.activeTab = tab;
    document.querySelectorAll('.nav-tab').forEach((btn) => {
      btn.classList.toggle('active', btn.dataset.tab === tab);
    });
    document.querySelectorAll('.tab-panel').forEach((panel) => {
      panel.classList.toggle('active', panel.id === `tab-${tab}`);
    });
    refreshActiveTab();
  }

  async function refreshClusterBadge() {
    const pill = document.getElementById('clusterStatusPill');
    const txt = document.getElementById('clusterStatusText');
    try {
      const cs = await apiGet('/api/v1/cluster/status');
      pill.classList.remove('offline');
      txt.textContent = `${cs.node_id} · ${cs.healthy_count}/${cs.total_count} healthy`;
    } catch {
      pill.classList.add('offline');
      txt.textContent = 'Offline';
    }
  }

  async function loadTraces() {
    const params = new URLSearchParams();
    const bounds = timeRangeBounds();
    if (bounds.start_ns) params.set('start_ns', bounds.start_ns);
    if (bounds.end_ns) params.set('end_ns', bounds.end_ns);

    const svc = document.getElementById('filterService').value.trim();
    const op = document.getElementById('filterSpanName').value.trim();
    const status = document.getElementById('filterStatus').value;
    const minDur = document.getElementById('filterMinDur').value.trim();
    const attr = document.getElementById('filterAttr').value.trim();
    const traceId = document.getElementById('filterTraceID').value.trim();

    if (svc) params.set('service', svc);
    if (op) params.set('span_name', op);
    if (status) params.set('status', status);
    if (minDur) params.set('min_duration_ms', minDur);
    if (attr) params.set('attr', attr);
    if (traceId) params.set('trace_id', traceId);
    params.set('limit', '100');

    const res = await apiGet(`/api/v1/traces?${params.toString()}`);
    const traces = res.traces || [];
    const maxDur = traces.reduce((m, t) => Math.max(m, t.duration_ns || 0), 1);
    const errCount = traces.filter((t) => t.has_error).length;

    document.getElementById('kpiTraceCount').textContent = traces.length;
    document.getElementById('kpiTraceErrors').textContent = errCount;
    document.getElementById('kpiTraceMaxDur').textContent = traces.length ? fmtMs(maxDur) : '0 ms';
    document.getElementById('kpiTraceNodes').textContent = (res.nodes_queried || []).length || 1;
    document.getElementById('traceListMeta').textContent = `${traces.length} traces`;

    const tbody = document.getElementById('tracesTableBody');
    if (!traces.length) {
      tbody.innerHTML = '<tr><td colspan="6" class="empty-state">No traces match your filter. Click <b>Generate Demo</b> to ingest sample telemetry.</td></tr>';
      return;
    }

    tbody.innerHTML = traces.map((t) => {
      const pct = Math.max(4, Math.round(((t.duration_ns || 0) / maxDur) * 100));
      const svcs = (t.services || []).slice(0, 3).map((s) => `<span class="badge">${esc(s)}</span>`).join('');
      const more = (t.services || []).length > 3 ? `<span class="badge">+${t.services.length - 3}</span>` : '';
      const policy = t.sampling_policy ? `<span class="badge badge-policy">${esc(t.sampling_policy)}</span>` : '';
      const errBadge = t.has_error ? '<span class="badge badge-err">ERR</span>' : '';
      const selected = state.selectedTraceId === t.trace_id ? 'selected' : '';
      return `
        <tr data-trace-id="${esc(t.trace_id)}" class="${selected}">
          <td>
            <div style="font-weight:600">${esc(t.root_span_name || 'root')} ${errBadge}</div>
            <div class="muted mono">${esc(t.root_service)} · ${esc(t.trace_id.slice(0, 12))}…</div>
          </td>
          <td><div class="badge-row">${svcs}${more}</div></td>
          <td>${t.span_count}${t.error_count ? ` <span class="kpi-err">(${t.error_count})</span>` : ''}</td>
          <td>${policy}</td>
          <td>
            <div class="dur-bar-wrap">
              <div class="dur-track"><div class="dur-fill ${t.has_error ? 'err' : ''}" style="width:${pct}%"></div></div>
              <span class="mono">${fmtMs(t.duration_ns)}</span>
            </div>
          </td>
          <td class="mono muted">${fmtTime(t.start_time_unix_nano)}</td>
        </tr>`;
    }).join('');

    tbody.querySelectorAll('tr[data-trace-id]').forEach((row) => {
      row.addEventListener('click', () => {
        state.selectedTraceId = row.dataset.traceId;
        state.selectedSpanId = null;
        tbody.querySelectorAll('tr').forEach((r) => r.classList.remove('selected'));
        row.classList.add('selected');
        loadTraceDetail(state.selectedTraceId);
      });
    });

    if (!state.selectedTraceId && traces.length) {
      state.selectedTraceId = traces[0].trace_id;
      loadTraceDetail(traces[0].trace_id);
      const firstRow = tbody.querySelector('tr');
      if (firstRow) firstRow.classList.add('selected');
    }
  }

  async function loadTraceDetail(traceId) {
    const wfTitle = document.getElementById('wfTitle');
    const wfSub = document.getElementById('wfSubtitle');
    const wfBadges = document.getElementById('wfBadges');
    const wfBody = document.getElementById('waterfallBody');
    const insp = document.getElementById('spanInspector');

    try {
      const detail = await apiGet(`/api/v1/traces/${encodeURIComponent(traceId)}`);
      const spans = detail.spans || [];
      wfTitle.textContent = `${detail.trace_id}`;
      wfSub.textContent = `${spans.length} spans · ${fmtMs(detail.total_duration_ns)} total · services: ${(detail.services || []).join(', ')}`;
      wfBadges.innerHTML = (detail.services || [])
        .map((s) => `<span class="badge" style="border-color:${svcColor(s)};color:${svcColor(s)}">${esc(s)}</span>`)
        .join('');

      const startNs = detail.start_time_unix_nano || 0;
      const totalNs = Math.max(1, detail.total_duration_ns || 1);

      wfBody.innerHTML = spans.map((item) => {
        const sp = item.span;
        const leftPct = Math.max(0, Math.min(99, ((sp.start_time_unix_nano - startNs) / totalNs) * 100));
        const widthPct = Math.max(1.2, Math.min(100 - leftPct, (sp.duration_ns / totalNs) * 100));
        const isErr = sp.status_code === 'ERROR';
        const color = isErr ? '#f87171' : svcColor(sp.service_name);
        const pad = Math.min(item.depth || 0, 8) * 12;
        const selected = state.selectedSpanId === sp.span_id ? 'selected' : '';
        return `
          <div class="wf-row ${selected}" data-span-id="${esc(sp.span_id)}">
            <div class="wf-label" style="padding-left:${pad}px" title="${esc(sp.service_name)}: ${esc(sp.name)}">
              <span class="wf-svc" style="color:${color}">${esc(sp.service_name)}</span>${esc(sp.name)}
            </div>
            <div class="wf-track">
              <div class="wf-bar" style="left:${leftPct}%;width:${widthPct}%;background:${color}"></div>
            </div>
            <div class="wf-dur">${fmtMs(sp.duration_ns)}</div>
          </div>`;
      }).join('');

      wfBody.querySelectorAll('.wf-row').forEach((row) => {
        row.addEventListener('click', () => {
          state.selectedSpanId = row.dataset.spanId;
          wfBody.querySelectorAll('.wf-row').forEach((r) => r.classList.remove('selected'));
          row.classList.add('selected');
          const match = spans.find((x) => x.span.span_id === state.selectedSpanId);
          if (match) renderSpanInspector(match.span);
        });
      });

      const activeSpan = spans.find((x) => x.span.span_id === state.selectedSpanId) || spans[0];
      if (activeSpan) {
        renderSpanInspector(activeSpan.span);
      } else {
        insp.classList.add('hidden');
      }
    } catch (err) {
      wfBody.innerHTML = `<div class="empty-state">Failed to load trace: ${esc(err.message)}</div>`;
      insp.classList.add('hidden');
    }
  }

  function renderKvTable(title, obj) {
    const entries = Object.entries(obj || {});
    if (!entries.length) {
      return `<div><div class="subhead">${esc(title)}</div><div class="muted">None</div></div>`;
    }
    const rows = entries.map(([k, v]) => `<tr><td>${esc(k)}</td><td>${esc(v)}</td></tr>`).join('');
    return `<div><div class="subhead">${esc(title)}</div><table class="kv-table">${rows}</table></div>`;
  }

  function renderSpanInspector(sp) {
    const insp = document.getElementById('spanInspector');
    insp.classList.remove('hidden');
    const errPill = sp.status_code === 'ERROR'
      ? `<span class="badge badge-err">ERROR ${esc(sp.status_message || '')}</span>`
      : `<span class="badge badge-ok">${esc(sp.status_code || 'OK')}</span>`;

    let eventsHtml = '';
    if (sp.events && sp.events.length) {
      eventsHtml = `<div class="subhead">Events (${sp.events.length})</div>` +
        sp.events.map((ev) => `
          <div style="margin-bottom:6px;padding:6px;background:var(--bg);border-radius:6px;border:1px solid var(--border)">
            <div><b>${esc(ev.name)}</b> <span class="muted mono">${fmtTime(ev.time_unix_nano)}</span></div>
            <table class="kv-table">${Object.entries(ev.attributes || {}).map(([k, v]) => `<tr><td>${esc(k)}</td><td>${esc(v)}</td></tr>`).join('')}</table>
          </div>`).join('');
    }

    let linksHtml = '';
    if (sp.links && sp.links.length) {
      linksHtml = `<div class="subhead">Links (${sp.links.length})</div>` +
        sp.links.map((l) => renderKvTable(`Trace ${l.trace_id}, span ${l.span_id}`, l.attributes)).join('');
    }

    insp.innerHTML = `
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:8px">
        <div><strong>${esc(sp.service_name)}</strong> — <span class="mono">${esc(sp.name)}</span></div>
        <div class="badge-row">
          ${errPill}<span class="badge">${esc(sp.kind || 'INTERNAL')}</span><span class="badge">${fmtMs(sp.duration_ns)}</span><span class="badge mono">${esc(sp.span_id)}</span>
          ${sp.trace_id ? `<button class="btn btn-sm btn-accent" type="button" id="btnViewTraceProfiles">View Profiles</button>` : ''}
        </div>
      </div>
      <div class="inspector-grid">
        ${renderKvTable('Span Attributes', sp.span_attrs)}
        ${renderKvTable('Resource Attributes', sp.resource_attrs)}
      </div>
      ${eventsHtml}
      ${linksHtml}
    `;

    const viewProfBtn = document.getElementById('btnViewTraceProfiles');
    if (viewProfBtn && sp.trace_id) {
      viewProfBtn.addEventListener('click', () => {
        document.getElementById('profileTraceID').value = sp.trace_id;
        document.getElementById('profileService').value = '';
        state.flameZoomId = 0;
        switchTab('profiles');
      });
    }
  }

  async function loadLogs() {
    const params = new URLSearchParams(timeRangeBounds());
    const fields = { service: 'logService', min_severity: 'logSeverity', q: 'logText', trace_id: 'logTraceID' };
    for (const [key, id] of Object.entries(fields)) {
      const val = document.getElementById(id).value.trim();
      if (val) params.set(key, val);
    }
    const res = await apiGet(`/api/v1/logs?${params.toString()}`);
    const logs = res.logs || [];
    document.getElementById('logListMeta').textContent = `${logs.length} newest records`;
    document.getElementById('logsTableBody').innerHTML = logs.length
      ? logs.map((r) => {
        const cls = r.severity_number >= 17 ? 'badge-err' : r.severity_number >= 13 ? 'badge-warn' : '';
        const attrs = Object.entries(r.attributes || {}).map(([k, v]) => `${k}=${v}`).join(' ');
        return `
        <tr>
          <td class="mono">${fmtTime(r.timestamp_unix_nano)}</td>
          <td><span class="badge ${cls}">${esc(r.severity_text || r.severity_number || '—')}</span></td>
          <td>${esc(r.service_name)}</td>
          <td class="mono">${esc(r.body || r.event_name)}<div class="muted">${esc(attrs)}</div></td>
          <td class="mono">${esc(r.trace_id)}</td>
        </tr>`;
      }).join('')
      : '<tr><td colspan="5" class="empty-state">No log records in the selected time range.</td></tr>';
  }

  async function loadProfileTypes() {
    const sel = document.getElementById('profileTypeSelect');
    const prev = sel.value;
    const res = await apiGet('/api/v1/profiles/types');
    const types = res.profile_types || [];
    if (!types.length) {
      sel.innerHTML = '<option value="">(no profiles yet)</option>';
      return;
    }
    // A type may come in several units, which cannot be added up, so an option names both. The first
    // one is what the server takes by default.
    const values = types.map((t) => JSON.stringify([t.profile_type, t.unit]));
    sel.innerHTML = types
      .map((t, i) => `<option value="${esc(values[i])}">${esc(t.profile_type)}${t.unit ? ` (${esc(t.unit)})` : ''}</option>`)
      .join('');
    if (values.includes(prev)) {
      sel.value = prev;
    }
  }

  async function loadProfiles() {
    await loadProfileTypes();
    const params = new URLSearchParams(timeRangeBounds());
    const [pt, unit] = JSON.parse(document.getElementById('profileTypeSelect').value || '[]');
    const svc = document.getElementById('profileService').value.trim();
    const flt = document.getElementById('profileFilter').value.trim();
    const traceId = document.getElementById('profileTraceID').value.trim();
    if (pt) params.set('profile_type', pt);
    if (unit) params.set('unit', unit);
    if (svc) params.set('service', svc);
    if (flt) params.set('q', flt);
    if (traceId) params.set('trace_id', traceId);

    const exportLink = document.getElementById('btnExportProfilesArrow');
    if (exportLink) {
      const qs = params.toString();
      exportLink.href = qs ? `/api/v1/export/profiles.arrow?${qs}` : '/api/v1/export/profiles.arrow';
    }

    const res = await apiGet(`/api/v1/profiles/flamegraph?${params.toString()}`);
    state.flameData = res;
    if (!res.nodes || state.flameZoomId >= res.nodes.length) {
      state.flameZoomId = 0;
    }
    renderProfileKPIs(res);
    renderFlamegraph();
    renderTopFunctions(res);
  }

  function renderProfileKPIs(res) {
    const unit = res.unit || '';
    document.getElementById('kpiProfTotal').textContent = res.total_value ? fmtProfileValue(res.total_value, unit) : '—';
    document.getElementById('kpiProfSamples').textContent = String(res.sample_count || 0);
    document.getElementById('kpiProfDepth').textContent = String(res.max_depth || 0);
    const hot = (res.top_functions || [])[0];
    const hotEl = document.getElementById('kpiProfHot');
    hotEl.textContent = hot ? hot.name : '—';
    hotEl.title = hot ? `${hot.name} (${fmtProfileValue(hot.self, unit)})` : '';
  }

  function buildParentMap(nodes) {
    const parents = new Int32Array(nodes.length).fill(-1);
    for (let i = 0; i < nodes.length; i++) {
      const kids = nodes[i].children || [];
      for (let j = 0; j < kids.length; j++) {
        const cid = kids[j];
        if (cid > 0 && cid < nodes.length) parents[cid] = i;
      }
    }
    return parents;
  }

  function computeAncestors(parents, zoomId) {
    const chain = [];
    let cur = zoomId;
    for (let guard = 0; cur >= 0 && guard <= 256; guard++) {
      chain.push(cur);
      if (cur === 0) break;
      cur = parents[cur];
    }
    chain.reverse();
    return chain;
  }

  function computeFlameLayout(nodes, zoomId, needle) {
    const parents = buildParentMap(nodes);
    const chain = computeAncestors(parents, zoomId);
    const zoomNode = nodes[zoomId] || nodes[0];
    const baseTotal = Math.max(1, zoomNode.total || 0);
    const bars = [];
    const maxLevels = chain.length;

    for (let i = 0; i < chain.length - 1; i++) {
      const n = nodes[chain[i]];
      bars.push({ node: n, left: 0, width: 100, row: i, ancestor: true, matched: false });
    }

    let matchedTotal = 0;
    const stack = [{ id: zoomId, left: 0, width: 100, row: maxLevels - 1, ancMatched: false }];
    let maxRow = maxLevels - 1;
    const maxSteps = Math.max(nodes.length * 2, 16);

    for (let step = 0; stack.length > 0 && step < maxSteps; step++) {
      const item = stack.pop();
      const n = nodes[item.id];
      if (!n) continue;
      if (item.row > maxRow) maxRow = item.row;

      const isMatch = !!needle && n.name.toLowerCase().includes(needle);
      if (isMatch && !item.ancMatched) matchedTotal += n.total || 0;
      bars.push({ node: n, left: item.left, width: item.width, row: item.row, ancestor: false, matched: isMatch });

      const kids = n.children || [];
      let cursor = item.left;
      const nextItems = [];
      for (let j = 0; j < kids.length; j++) {
        const cid = kids[j];
        const child = nodes[cid];
        if (!child || !child.total) continue;
        const w = (child.total / baseTotal) * 100;
        if (w >= 0.08) {
          nextItems.push({ id: cid, left: cursor, width: w, row: item.row + 1, ancMatched: item.ancMatched || isMatch });
        }
        cursor += w;
      }
      for (let j = nextItems.length - 1; j >= 0; j--) {
        stack.push(nextItems[j]);
      }
    }
    return { bars, maxRow, chain, matchedPct: needle ? Math.min(100, (matchedTotal / baseTotal) * 100) : 0 };
  }

  function renderFlamegraph() {
    const res = state.flameData;
    const container = document.getElementById('flamegraphContainer');
    const detailBar = document.getElementById('flameDetailBar');
    const badge = document.getElementById('profileMatchBadge');
    const resetBtn = document.getElementById('btnFlameResetZoom');
    const crumbEl = document.getElementById('flameBreadcrumb');

    if (!res || !res.nodes || res.nodes.length <= 1 || !res.total_value) {
      container.innerHTML = '<div class="empty-state">No profile samples match the current filter. Click <b>Generate Demo</b> or <b>Upload .pprof</b>.</div>';
      document.getElementById('flameMeta').textContent = '0 frames';
      crumbEl.textContent = 'all';
      resetBtn.classList.add('hidden');
      badge.classList.add('hidden');
      return;
    }

    const needle = document.getElementById('profileHighlight').value.trim().toLowerCase();
    const zoomId = state.flameZoomId < res.nodes.length ? state.flameZoomId : 0;
    const { bars, maxRow, chain, matchedPct } = computeFlameLayout(res.nodes, zoomId, needle);
    const unit = res.unit || '';
    const rootTotal = Math.max(1, res.total_value);

    document.getElementById('flameTitle').textContent =
      `Flamegraph — ${res.profile_type || 'profile'}${unit ? ` (${unit})` : ''}`;
    document.getElementById('flameMeta').textContent =
      `${res.nodes.length - 1} frames · ${(res.nodes_queried || []).length || 1} node(s)`;
    crumbEl.textContent = chain.map((id) => res.nodes[id]?.name || '').join(' › ');
    resetBtn.classList.toggle('hidden', zoomId === 0);

    if (needle) {
      badge.textContent = `${matchedPct.toFixed(1)}% matched`;
      badge.classList.remove('hidden');
    } else {
      badge.classList.add('hidden');
    }

    const rowHeight = 25;
    const totalH = (maxRow + 1) * rowHeight + 4;
    const html = bars.map((b) => {
      const n = b.node;
      const cls = ['flame-bar'];
      if (b.ancestor) cls.push('ancestor');
      if (needle) cls.push(b.matched ? 'matched' : 'dimmed');
      const bg = n.id === 0 ? '#64748b' : flameColor(n.name);
      const label = b.width >= 3.2 ? esc(n.name) : '';
      return `<div class="${cls.join(' ')}" data-node-id="${n.id}" style="left:${b.left.toFixed(3)}%;width:${Math.max(0.15, b.width).toFixed(3)}%;top:${b.row * rowHeight}px;background:${bg}">${label}</div>`;
    }).join('');

    container.innerHTML = `<div class="flame-canvas" style="height:${totalH}px">${html}</div>`;

    container.querySelectorAll('.flame-bar').forEach((el) => {
      const nid = Number(el.dataset.nodeId);
      const node = res.nodes[nid];
      if (!node) return;
      el.addEventListener('mouseenter', () => {
        const totPct = ((node.total / rootTotal) * 100).toFixed(2);
        const selfPct = ((node.self / rootTotal) * 100).toFixed(2);
        const name = node.name === TRUNCATED_FRAME ? `${node.name} (frames left out of deep stacks)` : node.name;
        detailBar.textContent = `${name} · total ${fmtProfileValue(node.total, unit)} (${totPct}%) · self ${fmtProfileValue(node.self, unit)} (${selfPct}%) · ${node.count} samples`;
      });
      el.addEventListener('click', () => {
        state.flameZoomId = nid;
        renderFlamegraph();
      });
    });
  }

  function renderTopFunctions(res) {
    const tbody = document.getElementById('topFunctionsBody');
    const fns = (res && res.top_functions) || [];
    const unit = (res && res.unit) || '';
    const total = Math.max(1, (res && res.total_value) || 1);
    if (!fns.length) {
      tbody.innerHTML = '<tr><td colspan="6" class="empty-state">No functions recorded.</td></tr>';
      return;
    }
    tbody.innerHTML = fns.map((f) => `
      <tr data-fn-name="${esc(f.name)}">
        <td class="mono">${esc(f.name)}</td>
        <td class="mono">${fmtProfileValue(f.self, unit)}</td>
        <td class="mono">${((f.self / total) * 100).toFixed(2)}%</td>
        <td class="mono">${fmtProfileValue(f.total, unit)}</td>
        <td class="mono">${((f.total / total) * 100).toFixed(2)}%</td>
        <td class="mono">${f.count}</td>
      </tr>`).join('');

    tbody.querySelectorAll('tr[data-fn-name]').forEach((row) => {
      row.addEventListener('click', () => {
        document.getElementById('profileHighlight').value = row.dataset.fnName;
        renderFlamegraph();
      });
    });
  }

  async function uploadPprofFile(file) {
    if (!file) return;
    const svc = document.getElementById('profileService').value.trim();
    const traceId = document.getElementById('profileTraceID').value.trim();
    const params = new URLSearchParams();
    if (svc) params.set('service', svc);
    if (traceId) params.set('trace_id', traceId);
    const headers = {};
    if (file.name.toLowerCase().endsWith('.txt')) {
      headers['Content-Type'] = 'text/plain';
    }
    const qs = params.toString();
    const resp = await fetch(`/api/v1/profiles/pprof${qs ? `?${qs}` : ''}`, {
      method: 'POST',
      headers,
      body: await file.arrayBuffer(),
    });
    if (!resp.ok) {
      const txt = await resp.text();
      throw new Error(txt || `HTTP ${resp.status}`);
    }
    const res = await resp.json();
    showToast(`Ingested ${res.accepted_samples || 0} samples (${(res.profile_types || []).join(', ') || 'pprof'})`);
    state.flameZoomId = 0;
    await loadProfiles();
  }

  async function loadMetricNames() {
    const sel = document.getElementById('metricNameSelect');
    const prev = sel.value;
    const res = await apiGet('/api/v1/metrics/names');
    const metrics = res.metrics || [];
    if (!metrics.length) {
      sel.innerHTML = '<option value="">(no metrics yet)</option>';
      return;
    }
    sel.innerHTML = metrics.map((m) => `<option value="${esc(m.name)}">${esc(m.name)} (${esc(m.type)})</option>`).join('');
    if (prev && metrics.some((m) => m.name === prev)) {
      sel.value = prev;
    }
  }

  async function loadMetricQuery() {
    await loadMetricNames();
    const name = document.getElementById('metricNameSelect').value;
    const container = document.getElementById('metricChartContainer');
    const legend = document.getElementById('metricLegend');
    if (!name) {
      container.innerHTML = '<div class="empty-state">No metrics ingested yet. Click <b>Generate Demo</b> to emit metrics.</div>';
      legend.innerHTML = '';
      return;
    }

    const params = new URLSearchParams({
      name,
      agg: document.getElementById('metricAgg').value,
      step: document.getElementById('metricStep').value,
      group_by: document.getElementById('metricGroupBy').value.trim(),
    });
    const svc = document.getElementById('metricService').value.trim();
    if (svc) params.set('service', svc);
    const bounds = timeRangeBounds();
    if (bounds.start_ns) params.set('start_ns', bounds.start_ns);
    if (bounds.end_ns) params.set('end_ns', bounds.end_ns);

    const res = await apiGet(`/api/v1/metrics/query?${params.toString()}`);
    const series = res.series || [];
    document.getElementById('metricChartTitle').textContent = `${name} (${res.aggregation})`;
    document.getElementById('kpiMetricSeries').textContent = series.length;
    document.getElementById('kpiMetricUnit').textContent = res.unit || '—';

    let allPts = [];
    let latestVals = [];
    for (const s of series) {
      if (s.points && s.points.length) {
        allPts = allPts.concat(s.points);
        latestVals.push(s.points[s.points.length - 1].value);
      }
    }
    if (!allPts.length) {
      document.getElementById('kpiMetricLatest').textContent = '—';
      document.getElementById('kpiMetricMax').textContent = '—';
      container.innerHTML = '<div class="empty-state">No data points in selected time range.</div>';
      legend.innerHTML = '';
      return;
    }

    const avgLatest = latestVals.reduce((a, b) => a + b, 0) / latestVals.length;
    const peak = Math.max(...allPts.map((p) => p.value));
    document.getElementById('kpiMetricLatest').textContent = avgLatest.toFixed(2);
    document.getElementById('kpiMetricMax').textContent = peak.toFixed(2);

    renderLineChart(container, legend, series);
  }

  function renderLineChart(container, legend, series) {
    const W = 900, H = 280, padL = 56, padR = 20, padT = 16, padB = 34;
    let minT = Infinity, maxT = -Infinity, minV = 0, maxV = -Infinity;
    for (const s of series) {
      for (const p of s.points || []) {
        if (p.timestamp_ns < minT) minT = p.timestamp_ns;
        if (p.timestamp_ns > maxT) maxT = p.timestamp_ns;
        if (p.value > maxV) maxV = p.value;
      }
    }
    if (minT === maxT) maxT = minT + 15e9;
    if (maxV <= minV) maxV = minV + 1;
    maxV *= 1.12;

    const xOf = (t) => padL + ((t - minT) / (maxT - minT)) * (W - padL - padR);
    const yOf = (v) => padT + (1 - (v - minV) / (maxV - minV)) * (H - padT - padB);

    let grid = '';
    for (let i = 0; i <= 4; i++) {
      const val = minV + (i / 4) * (maxV - minV);
      const y = yOf(val);
      grid += `<line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="#25324a" stroke-dasharray="3 3"/>`;
      grid += `<text x="${padL - 8}" y="${y + 4}" text-anchor="end" fill="#8ea0bd" font-size="10">${val.toFixed(1)}</text>`;
    }
    for (let i = 0; i <= 4; i++) {
      const t = minT + (i / 4) * (maxT - minT);
      const x = xOf(t);
      grid += `<text x="${x}" y="${H - 10}" text-anchor="middle" fill="#8ea0bd" font-size="10">${fmtTime(t)}</text>`;
    }

    let paths = '';
    let legendHtml = '';
    series.forEach((s, idx) => {
      const color = SERVICE_COLORS[idx % SERVICE_COLORS.length];
      legendHtml += `<div class="legend-item"><span class="legend-swatch" style="background:${color}"></span>${esc(s.label)}</div>`;
      const pts = s.points || [];
      if (!pts.length) return;
      const d = pts.map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(p.timestamp_ns).toFixed(1)},${yOf(p.value).toFixed(1)}`).join(' ');
      paths += `<path d="${d}" fill="none" stroke="${color}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>`;
      pts.forEach((p) => {
        paths += `<circle cx="${xOf(p.timestamp_ns).toFixed(1)}" cy="${yOf(p.value).toFixed(1)}" r="3" fill="${color}"><title>${esc(s.label)} @ ${fmtTime(p.timestamp_ns)}: ${p.value.toFixed(2)}</title></circle>`;
      });
    });

    legend.innerHTML = legendHtml;
    container.innerHTML = `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block">${grid}${paths}</svg>`;
  }

  async function loadServices() {
    const bounds = timeRangeBounds();
    const params = new URLSearchParams();
    if (bounds.start_ns) params.set('start_ns', bounds.start_ns);
    if (bounds.end_ns) params.set('end_ns', bounds.end_ns);
    const res = await apiGet(`/api/v1/services?${params.toString()}`);
    const services = res.services || [];
    const edges = res.edges || [];

    const tbody = document.getElementById('servicesTableBody');
    if (!services.length) {
      tbody.innerHTML = '<tr><td colspan="8" class="empty-state">No service data yet.</td></tr>';
    } else {
      tbody.innerHTML = services.map((s) => `
        <tr>
          <td><span class="badge" style="border-color:${svcColor(s.service_name)};color:${svcColor(s.service_name)}">${esc(s.service_name)}</span></td>
          <td class="mono">${s.request_count}</td>
          <td class="mono ${s.error_count ? 'kpi-err' : ''}">${s.error_count}</td>
          <td class="mono">${(s.error_rate * 100).toFixed(1)}%</td>
          <td class="mono">${s.avg_ms.toFixed(2)}</td>
          <td class="mono">${s.p50_ms.toFixed(2)}</td>
          <td class="mono">${s.p95_ms.toFixed(2)}</td>
          <td class="mono">${s.p99_ms.toFixed(2)}</td>
        </tr>`).join('');
    }

    renderServiceGraph(services, edges);
  }

  function renderServiceGraph(services, edges) {
    const el = document.getElementById('serviceGraph');
    if (!services.length) {
      el.innerHTML = '<div class="empty-state">No service edges observed yet.</div>';
      return;
    }
    const W = 880, H = 280;
    const cx = W / 2, cy = H / 2;
    const rx = Math.min(340, W * 0.37), ry = Math.min(100, H * 0.34);
    const pos = new Map();
    services.forEach((s, i) => {
      const ang = (i / services.length) * Math.PI * 2 - Math.PI / 2;
      pos.set(s.service_name, {
        x: cx + Math.cos(ang) * rx,
        y: cy + Math.sin(ang) * ry,
      });
    });

    const defs = `<defs><marker id="arrow" viewBox="0 0 10 10" refX="26" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#64748b"/></marker></defs>`;
    let edgeSvg = '';
    edges.forEach((e) => {
      const a = pos.get(e.source);
      const b = pos.get(e.target);
      if (!a || !b) return;
      const stroke = e.error_rate > 0.05 ? '#f87171' : '#64748b';
      const mx = (a.x + b.x) / 2, my = (a.y + b.y) / 2;
      edgeSvg += `<line x1="${a.x}" y1="${a.y}" x2="${b.x}" y2="${b.y}" stroke="${stroke}" stroke-width="1.8" marker-end="url(#arrow)" opacity="0.85"/>`;
      edgeSvg += `<text x="${mx}" y="${my - 4}" text-anchor="middle" fill="#94a3b8" font-size="10">${e.call_count}</text>`;
    });

    let nodeSvg = '';
    services.forEach((s) => {
      const p = pos.get(s.service_name);
      const c = svcColor(s.service_name);
      nodeSvg += `
        <g transform="translate(${p.x},${p.y})">
          <rect x="-64" y="-19" width="128" height="38" rx="8" fill="#0b101a" stroke="${c}" stroke-width="1.8"/>
          <text x="0" y="-2" text-anchor="middle" fill="#e6edf7" font-size="11" font-weight="600">${esc(s.service_name)}</text>
          <text x="0" y="12" text-anchor="middle" fill="#8ea0bd" font-size="9">${s.request_count} req · p95 ${s.p95_ms.toFixed(0)}ms</text>
        </g>`;
    });

    el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block">${defs}${edgeSvg}${nodeSvg}</svg>`;
  }

  async function loadClusterAndStorage() {
    const [sampler, cluster, storage] = await Promise.all([
      apiGet('/api/v1/sampler/stats'),
      apiGet('/api/v1/cluster/status'),
      apiGet('/api/v1/storage/stats'),
    ]);

    document.getElementById('samplerBufferedMeta').textContent = `${sampler.active_buffered_traces || 0} buffered`;
    const maxFunnel = Math.max(1, sampler.traces_received || 1);
    document.getElementById('samplerFunnel').innerHTML = [
      ['Received', sampler.traces_received || 0, '#818cf8'],
      ['Evaluated', sampler.traces_evaluated || 0, '#38bdf8'],
      ['Kept', sampler.traces_kept || 0, '#34d399'],
      ['Dropped', sampler.traces_dropped || 0, '#f87171'],
    ].map(([label, val, col]) => `
      <div class="bar-row">
        <span>${label}</span>
        <div class="bar-track"><div class="bar-fill" style="width:${Math.max(2, (val / maxFunnel) * 100)}%;background:${col}"></div></div>
        <span class="mono" style="text-align:right">${val}</span>
      </div>`).join('');

    const hits = Object.entries(sampler.policy_hits || {});
    const maxHit = Math.max(1, ...hits.map(([, v]) => v));
    document.getElementById('policyHits').innerHTML = hits.length
      ? hits.map(([k, v]) => `
          <div class="bar-row">
            <span class="mono">${esc(k)}</span>
            <div class="bar-track"><div class="bar-fill" style="width:${(v / maxHit) * 100}%;background:#38bdf8"></div></div>
            <span class="mono" style="text-align:right">${v}</span>
          </div>`).join('')
      : '<div class="muted">No policy decisions recorded yet.</div>';

    const cfg = sampler.config || {};
    document.getElementById('polError').checked = !!cfg.error_policy;
    document.getElementById('polLatencyMs').value = cfg.latency_threshold_ms ?? 500;
    document.getElementById('polProbRate').value = cfg.probabilistic_rate ?? 0.15;
    document.getElementById('polWaitSec').value = cfg.decision_wait ? (cfg.decision_wait / 1e9) : 3;
    document.getElementById('polRateLimit').value = cfg.rate_limit_per_sec ?? 0;

    document.getElementById('clusterCountersMeta').textContent =
      `Local: ${cluster.local_spans || 0} · Forwarded: ${cluster.forwarded_spans || 0} · Recv Fwd: ${cluster.received_forwarded_spans || 0} · Fwd Errors: ${cluster.forward_errors || 0}`;
    document.getElementById('clusterNodesGrid').innerHTML = (cluster.nodes || []).map((n) => `
      <div class="node-card ${n.is_self ? 'self' : ''}">
        <div class="node-title">
          <span>${esc(n.id)}</span>
          <span class="badge ${n.healthy ? 'badge-ok' : 'badge-err'}">${n.healthy ? 'healthy' : 'unhealthy'}</span>
        </div>
        <div class="muted mono" style="margin-top:4px">${esc(n.http_addr || '(local)')}</div>
        <div class="muted" style="margin-top:6px">Virtual ring tokens: <b>${n.tokens || 0}</b> ${n.is_self ? '<span class="badge badge-policy">self</span>' : ''}</div>
      </div>`).join('');

    const segs = storage.segments || [];
    document.getElementById('storageStatsMeta').textContent = `${segs.length} segments on disk`;
    document.getElementById('kpiStoreTraces').textContent = `${storage.trace_rows_disk || 0} / ${storage.trace_rows_buffered || 0}`;
    document.getElementById('kpiStoreMetrics').textContent = `${storage.metric_rows_disk || 0} / ${storage.metric_rows_buffered || 0}`;
    document.getElementById('kpiStoreLogs').textContent = `${storage.log_rows_disk || 0} / ${storage.log_rows_buffered || 0}`;
    document.getElementById('kpiStoreProfiles').textContent = `${storage.profile_rows_disk || 0} / ${storage.profile_rows_buffered || 0}`;
    document.getElementById('kpiStoreBytes').textContent = fmtBytes(storage.total_disk_bytes || 0);
    document.getElementById('kpiStoreComp').textContent = storage.compression || 'snappy';

    const segBody = document.getElementById('segmentsTableBody');
    if (!segs.length) {
      segBody.innerHTML = '<tr><td colspan="6" class="empty-state">No Parquet segments flushed yet. Click <b>Flush Parquet</b> in the header.</td></tr>';
    } else {
      const kindBadge = { traces: 'badge-policy', metrics: 'badge-warn', logs: 'badge-log', profiles: 'badge-profile' };
      segBody.innerHTML = segs.map((s) => `
        <tr>
          <td><span class="badge ${kindBadge[s.kind] || 'badge-warn'}">${esc(s.kind)}</span></td>
          <td class="mono">${esc(s.rel_path)}</td>
          <td class="mono">${s.row_count}</td>
          <td class="mono">${fmtBytes(s.size_bytes)}</td>
          <td>${(s.services || []).slice(0, 3).map((x) => `<span class="badge">${esc(x)}</span>`).join(' ')}</td>
          <td><a class="btn btn-sm btn-ghost" href="/api/v1/export/parquet?file=${encodeURIComponent(s.rel_path)}">Download</a></td>
        </tr>`).join('');
    }
  }

  async function refreshActiveTab() {
    refreshClusterBadge();
    try {
      if (state.activeTab === 'traces') await loadTraces();
      else if (state.activeTab === 'metrics') await loadMetricQuery();
      else if (state.activeTab === 'logs') await loadLogs();
      else if (state.activeTab === 'profiles') await loadProfiles();
      else if (state.activeTab === 'services') await loadServices();
      else if (state.activeTab === 'cluster') await loadClusterAndStorage();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  function bindEvents() {
    document.querySelectorAll('.nav-tab').forEach((btn) => {
      btn.addEventListener('click', () => switchTab(btn.dataset.tab));
    });
    document.getElementById('timeRange').addEventListener('change', refreshActiveTab);

    document.getElementById('traceFilterForm').addEventListener('submit', (e) => {
      e.preventDefault();
      state.selectedTraceId = null;
      loadTraces().catch((err) => showToast(err.message, true));
    });
    document.getElementById('btnResetTraceFilters').addEventListener('click', () => {
      ['filterService', 'filterSpanName', 'filterStatus', 'filterMinDur', 'filterAttr', 'filterTraceID'].forEach((id) => {
        document.getElementById(id).value = '';
      });
      state.selectedTraceId = null;
      loadTraces().catch((err) => showToast(err.message, true));
    });

    document.getElementById('metricFilterForm').addEventListener('submit', (e) => {
      e.preventDefault();
      loadMetricQuery().catch((err) => showToast(err.message, true));
    });

    document.getElementById('logFilterForm').addEventListener('submit', (e) => {
      e.preventDefault();
      loadLogs().catch((err) => showToast(err.message, true));
    });

    document.getElementById('profileFilterForm').addEventListener('submit', (e) => {
      e.preventDefault();
      state.flameZoomId = 0;
      loadProfiles().catch((err) => showToast(err.message, true));
    });
    document.getElementById('profileTypeSelect').addEventListener('change', () => {
      state.flameZoomId = 0;
      loadProfiles().catch((err) => showToast(err.message, true));
    });
    document.getElementById('profileHighlight').addEventListener('input', () => {
      renderFlamegraph();
    });
    document.getElementById('btnFlameResetZoom').addEventListener('click', () => {
      state.flameZoomId = 0;
      renderFlamegraph();
    });
    document.getElementById('btnUploadPprof').addEventListener('click', () => {
      document.getElementById('pprofFileInput').click();
    });
    document.getElementById('pprofFileInput').addEventListener('change', (e) => {
      const file = e.target.files && e.target.files[0];
      e.target.value = '';
      if (file) {
        uploadPprofFile(file).catch((err) => showToast(err.message, true));
      }
    });

    document.getElementById('policyForm').addEventListener('submit', async (e) => {
      e.preventDefault();
      try {
        await apiPut('/api/v1/sampler/policies', {
          error_policy: document.getElementById('polError').checked,
          latency_threshold_ms: Number(document.getElementById('polLatencyMs').value || 0),
          probabilistic_rate: Number(document.getElementById('polProbRate').value || 0),
          decision_wait: Math.round(Number(document.getElementById('polWaitSec').value || 3) * 1e9),
          rate_limit_per_sec: Number(document.getElementById('polRateLimit').value || 0),
        });
        showToast('Sampling policies updated');
        loadClusterAndStorage();
      } catch (err) {
        showToast(err.message, true);
      }
    });

    document.getElementById('btnDemo').addEventListener('click', async () => {
      try {
        const res = await apiPost('/api/v1/demo/generate', { traces: 24, flush_now: true });
        showToast(`Generated ${res.spans_generated} spans, ${res.metrics_generated} metrics & ${res.profiles_generated || 0} profiles`);
        setTimeout(refreshActiveTab, 120);
      } catch (err) {
        showToast(err.message, true);
      }
    });

    document.getElementById('btnFlush').addEventListener('click', async () => {
      try {
        const res = await apiPost('/api/v1/storage/flush', {});
        showToast(`Flushed ${res.flushed_trace_rows || 0} traces, ${res.flushed_metric_rows || 0} metrics, ${res.flushed_log_rows || 0} logs & ${res.flushed_profile_rows || 0} profiles`);
        refreshActiveTab();
      } catch (err) {
        showToast(err.message, true);
      }
    });

    document.getElementById('btnAutoRefresh').addEventListener('click', (e) => {
      if (state.autoRefreshTimer) {
        clearInterval(state.autoRefreshTimer);
        state.autoRefreshTimer = null;
        e.target.textContent = 'Auto: Off';
      } else {
        state.autoRefreshTimer = setInterval(refreshActiveTab, 4000);
        e.target.textContent = 'Auto: 4s';
      }
    });
  }

  bindEvents();
  refreshActiveTab();
})();
