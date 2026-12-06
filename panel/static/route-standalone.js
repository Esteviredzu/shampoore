/* Standalone route editor: Exit is required, Relay is mandatory for
   transports with Caps.Relay and hidden for external (SaaS) transports. */
(function () {
  function nonMultiKinds() {
    return (ROUTE_TRANSPORT_KINDS || []).filter(k => !k.multi);
  }

  function pickDefaultRelay(relays, exitID) {
    if (!relays.length) return 0;
    if (relays.some(n => n.id === exitID)) return exitID;
    return relays[0].id;
  }

  function nodeOptions(nodes, selected, emptyLabel) {
    const opts = nodes.map(n => `<option value="${n.id}" ${Number(selected) === n.id ? 'selected' : ''}>${esc(n.name)}</option>`).join('');
    return opts || `<option value="0">${esc(emptyLabel)}</option>`;
  }

  function transportOptions(kind) {
    return nonMultiKinds().map(k => `<option value="${escAttr(k.value)}" ${k.value === kind ? 'selected' : ''}>${esc(k.label)}</option>`).join('');
  }

  /* Multi routes reference already configured single routes instead of
     duplicating transports, domains and secrets inside the parent. */
  function subRouteByID(id) {
    return (fleet.routes || []).find(r => r.id === Number(id)) || null;
  }

  function selectedSubRoutes(draft) {
    return (draft.sub_route_ids || []).map(subRouteByID).filter(Boolean);
  }

  function multiExitID(draft) {
    const first = selectedSubRoutes(draft)[0];
    return first ? first.exit_node_id : 0;
  }

  function routeTopology(route) {
    if (route.topology) return route.topology;
    const nodeName = (id) => (fleet.nodes.find(n => n.id === Number(id)) || {}).name || '—';
    const label = (transportKindInfo(route.transport_type) || {}).label || route.transport_type;
    return transportSupportsRelay(route.transport_type)
      ? `${label} via ${nodeName(route.relay_node_id)} → ${nodeName(route.exit_node_id)}`
      : `${label} → ${nodeName(route.exit_node_id)}`;
  }

  function subRouteChoicesHTML(draft, editID) {
    /* A single route may be reused by several multi-routes (for example a
       bond and a flowmux over the same tunnels): each parent gets its own
       isolated namespace (route-<parent>-<child>), so reuse is safe. */
    const candidates = (fleet.routes || []).filter(r =>
      !isMultiKind(r.transport_type) && r.id !== editID);
    if (!candidates.length) return `<div class="hint">${esc(t('routes.noSubRoutes'))}</div>`;
    const selected = new Set((draft.sub_route_ids || []).map(Number));
    const exitID = multiExitID(draft);
    return candidates.map(r => {
      const checked = selected.has(r.id);
      const mismatch = !!(exitID && r.exit_node_id !== exitID && !checked);
      const disabled = !checked && (!r.enabled || mismatch);
      const parents = (r.multi_parents || [])
        .filter(p => Number(p.id) !== Number(editID))
        .map(p => p.name)
        .filter(Boolean);
      const parentHint = parents.length
        ? ' · ' + t('routes.usedByMulti').replace('{names}', parents.join(', '))
        : '';
      return `<label class="check-row route-choice">
        <input type="checkbox" ${checked ? 'checked' : ''} ${disabled ? 'disabled' : ''}
          onchange="fleetRouteToggleSubRoute(${r.id}, this.checked)">
        <span class="transport-chip">${esc(transportLabel(r.transport_type))}</span>
        <strong>${esc(r.name)}</strong>
        <span class="table-sub">${esc(routeTopology(r))}${r.enabled ? '' : ' · ' + esc(t('routes.childDisabled'))}${esc(parentHint)}</span>
      </label>`;
    }).join('');
  }

  function routeFieldHTML(kind, values, callback) {
    const fields = transportFields(kind).filter(f => !f.internal);
    if (!fields.length) return '';
    const call = typeof callback === 'function' ? callback : (k, v) => `${callback}(${k}, ${v})`;
    const one = (f) => {
      const rawValue = values && values[f.key] != null ? values[f.key] : '';
      const isDomain = f.key === transportDomainField(kind);
      const value = isDomain ? normalizeDomainValue(kind, rawValue) : rawValue;
      const key = `'${escAttr(f.key)}'`;
      if (f.type === 'bool') {
        return `<label class="check-row"><input type="checkbox" ${value ? 'checked' : ''} onchange="${call(key, 'this.checked')}"> ${esc(f.label || f.key)}</label>`;
      }
      const type = f.type === 'password' ? 'password' : (f.type === 'number' ? 'number' : 'text');
      const secret = secretSpecForField(kind, f.key);
      const regenerate = secret
        ? `<button type="button" class="icon-btn secret-gen" title="${escAttr(t('nodes.regenerate'))}"
             onclick="${call(key, `regenerateTransportSecret('${escAttr(kind)}', '${escAttr(f.key)}')`)}">🎲</button>`
        : '';
      const blur = isDomain
        ? ` onblur="${call(key, `normalizeDomainValue('${escAttr(kind)}', this.value)`)}; this.value = normalizeDomainValue('${escAttr(kind)}', this.value)"`
        : '';
      // Advanced fields live behind a spoiler and never block the create
      // button: only fields visible on the main screen are marked required.
      const requiredMark = f.required && !f.advanced ? ' *' : '';
      return `<div class="field"><label>${esc(f.label || f.key)}${requiredMark}</label>
        <span class="secret-field__control">
        <input type="${type}" class="input" value="${escAttr(value)}" placeholder="${escAttr(f.placeholder || '')}"
          oninput="${call(key, "this.type === 'number' ? Number(this.value) || 0 : this.value")}"${blur}>
        ${regenerate}
        </span>
        ${f.hint ? `<div class="hint">${esc(f.hint)}</div>` : ''}</div>`;
    };
    const basic = fields.filter(f => !f.advanced).map(one).join('');
    const advanced = fields.filter(f => f.advanced).map(one).join('');
    return basic + (advanced ? `<details><summary>${esc(t('dialog.advancedOptions'))}</summary>${advanced}</details>` : '');
  }

  function topologyDraft(draft) {
    const relayName = (id) => (fleet.nodes.find(n => n.id === Number(id)) || {}).name || '—';
    if (draft.mode === 'multi') {
      const exitName = relayName(multiExitID(draft) || draft.exit_node_id);
      const parts = selectedSubRoutes(draft).map(route => {
        const label = (transportKindInfo(route.transport_type) || {}).label || route.transport_type;
        return route.relay_node_id ? `[${label} via ${relayName(route.relay_node_id)}]` : `[${label}]`;
      });
      return `Client → ${parts.join(' + ') || '—'} → ${exitName}`;
    }
    const exitName = relayName(draft.exit_node_id);
    const label = (transportKindInfo(draft.transport_type) || {}).label || draft.transport_type;
    return transportSupportsRelay(draft.transport_type)
      ? `Client → [${relayName(draft.relay_node_id)}] → ${exitName}`
      : `Client → [${label}] → ${exitName}`;
  }

  window.openRouteModalStandalone = function (route) {
    const editID = route ? route.id : null;
    const relays = fleet.nodes.filter(n => n.is_relay);
    const exits = fleet.nodes.filter(n => n.is_exit);
    const isMulti = !!route && isMultiKind(route.transport_type);
    const initialKind = route && !isMultiKind(route.transport_type)
      ? route.transport_type : ((nonMultiKinds()[0] || {}).value || '');
    const initialTransport = route && route.transport ? JSON.parse(JSON.stringify(route.transport)) : {};
    const initialSubRoutes = isMulti && route && Array.isArray(route.sub_route_ids)
      ? route.sub_route_ids.map(Number).filter(id => id > 0)
      : [];
    const draft = {
      mode: isMulti ? 'multi' : 'single',
      name: route ? route.name : '',
      exit_node_id: route ? route.exit_node_id : (exits[0] ? exits[0].id : 0),
      relay_node_id: route ? (route.relay_node_id || 0) : 0,
      transport_type: initialKind,
      transport: route ? withTransportSecrets(initialKind, initialTransport) : newTransportValues(initialKind),
      sub_route_ids: initialSubRoutes,
      multi_strategy: route && route.multi_strategy ? route.multi_strategy : defaultMultiStrategy(primaryMultiKind()),
      enabled: route ? !!route.enabled : true
    };
    if (isMulti) {
      draft.exit_node_id = multiExitID(draft) || draft.exit_node_id;
    }
    if (!draft.relay_node_id && !isMulti && transportSupportsRelay(draft.transport_type)) {
      draft.relay_node_id = pickDefaultRelay(relays, draft.exit_node_id);
    }
    fleet.routeDraft = draft;
    fleet.routeEditID = editID;

    const dialog = openModal({
      title: editID ? `${t('actions.edit')}: ${route.name}` : t('routes.add'),
      actions: [
        { label: t('actions.cancel'), kind: 'text', onClick: closeModal },
        { label: editID ? t('actions.save') : t('actions.create'), kind: 'filled', onClick: submit }
      ]
    });

    function body() {
      const multi = draft.mode === 'multi';
      const withRelay = transportSupportsRelay(draft.transport_type);
      const exitID = multi ? multiExitID(draft) : draft.exit_node_id;
      const exitLabel = exitID
        ? ((fleet.nodes.find(n => n.id === Number(exitID)) || {}).name || '—')
        : '—';
      return `<div class="form-group">
        <div class="field"><label>${esc(t('routes.name'))}</label><input type="text" id="r-name" value="${escAttr(draft.name)}" oninput="fleetRouteDraftSet('name', this.value)"></div>
        <div class="field"><label>${esc(t('routes.mode'))}</label>
          <div class="segmented">
            <button type="button" class="segmented__btn ${multi ? '' : 'active'}" onclick="fleetRouteSetMode('single')">${esc(t('routes.modeSingle'))}</button>
            <button type="button" class="segmented__btn ${multi ? 'active' : ''}" onclick="fleetRouteSetMode('multi')">${esc(t('routes.modeMulti'))}</button>
          </div>
        </div>
        ${multi ? `
          <div class="field"><label>${esc(t('routes.multiStrategy'))}</label>
            <select onchange="fleetRouteSetStrategy(this.value)">${multiStrategies(primaryMultiKind()).map(s => `<option value="${escAttr(s.id)}" ${s.id === draft.multi_strategy ? 'selected' : ''}>${esc(s.label || s.id)}</option>`).join('')}</select>
          </div>
          <div class="field"><label>${esc(t('routes.subRoutes'))}</label>
            <div class="hint">${esc(t('routes.multiHint'))}</div>
            <div class="route-choice-list">${subRouteChoicesHTML(draft, editID)}</div>
          </div>
          <div class="field"><label>${esc(t('routes.exit'))}</label>
            <div class="hint">${esc(exitLabel)}</div>
          </div>` : `
          <div class="field"><label>${esc(t('routes.exit'))}</label>
            <select id="r-exit" onchange="fleetRouteSetExit(this.value)">${nodeOptions(exits, draft.exit_node_id, t('routes.noExits'))}</select>
          </div>
          <div class="field"><label>${esc(t('routes.transport'))}</label>
            <select onchange="fleetRouteSetTransport(this.value)">${transportOptions(draft.transport_type)}</select>
          </div>
          ${withRelay ? `<div class="field"><label>${esc(t('routes.relay'))}</label>
            <select id="r-relay" onchange="fleetRouteSetRelay(this.value)">${nodeOptions(relays, draft.relay_node_id, t('routes.noRelays'))}</select>
            <div class="hint">${esc(t('routes.relayRequired'))}</div></div>` : `<div class="hint">${esc(t('routes.externalHint'))}</div>`}
          ${routeFieldHTML(draft.transport_type, draft.transport, 'fleetRouteSetField')}
        `}
        <div class="hint">${esc(topologyDraft(draft))}</div>
        <label class="check-row"><input type="checkbox" ${draft.enabled ? 'checked' : ''} onchange="fleetRouteDraftSet('enabled', this.checked)"> ${esc(t('routes.enabled'))}</label>
      </div>`;
    }

    function render() { dialog.setBody(body()); }
    window.fleetRenderRouteBody = render;
    render();

    function submit() {
      const multiExit = draft.mode === 'multi' ? multiExitID(draft) : 0;
      const exitID = draft.mode === 'multi' ? multiExit : draft.exit_node_id;
      if (!exitID) return toast(t('routes.exitRequired'), 'error');
      let payload;
      if (draft.mode === 'multi') {
        const ids = (draft.sub_route_ids || []).map(Number).filter(id => id > 0);
        if (ids.length < 2) return toast(t('routes.subRoutesRequired'), 'error');
        for (const id of ids) {
          const child = subRouteByID(id);
          if (!child || child.exit_node_id !== exitID) {
            return toast(t('routes.subRoutesSameExit'), 'error');
          }
        }
        payload = {
          name: draft.name, transport_type: primaryMultiKind(), multi_strategy: draft.multi_strategy,
          exit_node_id: exitID,
          sub_route_ids: ids,
          enabled: draft.enabled
        };
      } else {
        const withRelay = transportSupportsRelay(draft.transport_type);
        if (withRelay && !draft.relay_node_id) return toast(t('routes.relayRequired'), 'error');
        payload = {
          name: draft.name, transport_type: draft.transport_type,
          exit_node_id: draft.exit_node_id,
          relay_node_id: withRelay ? Number(draft.relay_node_id) || 0 : 0,
          transport: draft.transport || {},
          enabled: draft.enabled
        };
      }
      if (!payload.name.trim()) payload.name = (draft.mode === 'multi' ? 'multi' : draft.transport_type) + '-' + draft.exit_node_id;
      const path = editID ? `/api/routes/${encodeURIComponent(editID)}` : '/api/routes';
      api(path, { method: editID ? 'PUT' : 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) })
        .then(async () => { toast(editID ? t('toast.saved') : t('toast.created'), 'success'); closeModal(); await loadActiveView(); })
        .catch(e => toast(e.message, 'error'));
    }
  };

  function redraw() { if (window.fleetRenderRouteBody) window.fleetRenderRouteBody(); }

  function relayForKind(kind, exitID) {
    return transportSupportsRelay(kind)
      ? pickDefaultRelay(fleet.nodes.filter(n => n.is_relay), exitID)
      : 0;
  }

  window.fleetRouteSetMode = function (mode) {
    const d = fleet.routeDraft; if (!d) return;
    const next = mode === 'multi' ? 'multi' : 'single';
    if (d.mode === next) return;
    d.mode = next;
    if (next === 'multi') {
      d.sub_route_ids = Array.isArray(d.sub_route_ids) ? d.sub_route_ids : [];
      if (!d.multi_strategy) d.multi_strategy = defaultMultiStrategy(primaryMultiKind());
      d.exit_node_id = multiExitID(d) || 0;
    } else {
      if (!d.transport) d.transport = newTransportValues(d.transport_type);
      if (!d.exit_node_id) {
        const exits = fleet.nodes.filter(n => n.is_exit);
        d.exit_node_id = exits[0] ? exits[0].id : 0;
      }
      if (transportSupportsRelay(d.transport_type) && !d.relay_node_id) {
        d.relay_node_id = relayForKind(d.transport_type, d.exit_node_id);
      }
    }
    redraw();
  };
  window.fleetRouteSetStrategy = function (value) {
    const d = fleet.routeDraft; if (!d) return;
    d.multi_strategy = value || defaultMultiStrategy(primaryMultiKind());
    redraw();
  };
  window.fleetRouteToggleSubRoute = function (id, checked) {
    const d = fleet.routeDraft; if (!d || d.mode !== 'multi') return;
    const route = subRouteByID(id);
    if (!route) return;
    const ids = (d.sub_route_ids || []).map(Number);
    if (checked) {
      const exitID = multiExitID(d);
      if (exitID && route.exit_node_id !== exitID) {
        toast(t('routes.subRoutesSameExit'), 'error');
        redraw();
        return;
      }
      if (!ids.includes(route.id)) ids.push(route.id);
    } else {
      const idx = ids.indexOf(route.id);
      if (idx >= 0) ids.splice(idx, 1);
    }
    d.sub_route_ids = ids;
    d.exit_node_id = multiExitID(d) || 0;
    redraw();
  };

  window.fleetRouteDraftSet = function (key, value) {
    const d = fleet.routeDraft; if (!d) return;
    d[key] = value;
    if (key === 'enabled') redraw();
  };
  window.fleetRouteSetExit = function (value) {
    const d = fleet.routeDraft; if (!d) return;
    d.exit_node_id = Number(value) || 0;
    if (transportSupportsRelay(d.transport_type) && !d.relay_node_id) {
      d.relay_node_id = pickDefaultRelay(fleet.nodes.filter(n => n.is_relay), d.exit_node_id);
    }
    redraw();
  };
  window.fleetRouteSetRelay = function (value) {
    const d = fleet.routeDraft; if (!d) return;
    d.relay_node_id = Number(value) || 0;
    redraw();
  };
  window.fleetRouteSetTransport = function (kind) {
    const d = fleet.routeDraft; if (!d) return;
    d.transport_type = kind;
    d.transport = newTransportValues(kind);
    if (transportSupportsRelay(kind) && !d.relay_node_id) {
      d.relay_node_id = pickDefaultRelay(fleet.nodes.filter(n => n.is_relay), d.exit_node_id);
    }
    redraw();
  };
  window.fleetRouteSetField = function (key, value) {
    const d = fleet.routeDraft; if (!d) return;
    if (!d.transport) d.transport = {};
    d.transport[key] = value;
  };
})();

