import { app, enc, node, link, button, emptyState, section, failure, newestFirst, filters } from './ui.js';
import { versionCatalog, api, epoch } from './api.js';
import { readonlyConfiguration } from './configuration.js';
import { publishEditor } from './editor.js';
import { aliasRules, aliasEditor } from './aliases.js';
import { bindingPageFilters, bindingListRow } from './bindings.js';
import { list } from './catalog.js';
async function template(t, name, query) {
  app.className = 'tenant-page template-page template-detail';
  const path = `/tenants/${enc(t)}/templates/${enc(name)}`;
  let kind = query.get('kind') === 'aliases' ? 'aliases' : 'versions';
  let ref = query.get('ref') || (kind === 'versions' ? query.get('version') : null),
    config,
    version = query.get('version_ref'),
    snapshot;
  if (ref && !query.has('ref')) {
    query = new URLSearchParams(query);
    query.set('kind', kind);
    query.set('ref', ref);
  }
  const workspaceEpoch = epoch;
  const fetchVersions = () =>
    versionCatalog(path).then(
      (versions) => ({ versions }),
      (error) => ({ error }),
    );
  const catalogTask = fetchVersions();
  if (kind === 'versions' && !ref && !query.has('version')) {
    try {
      config = await api(path);
      ref = config.template?.version;
    } catch (error) {
      if (error.kind !== 'template_not_found') throw error;
    }
    if (ref) {
      query = new URLSearchParams(query);
      query.set('kind', kind);
      query.set('ref', ref);
      history.replaceState(null, '', '#' + path + '?' + query);
    }
  }
  if (kind === 'versions' && ref) {
    config = config || (await api(`${path}/versions/${enc(ref)}`));
    snapshot = config.template;
    version = ref;
  }
  if (kind === 'aliases') {
    if (!ref) {
      const catalog = await api(`${path}/aliases?page_size=1`);
      ref = catalog.aliases?.[0]?.config?.alias;
      if (ref) {
        query = new URLSearchParams(query);
        query.set('kind', kind);
        query.set('ref', ref);
        history.replaceState(null, '', '#' + path + '?' + query);
      }
    }
    if (ref) config = await api(`${path}/aliases/${enc(ref)}`);
    version = version || config?.alias?.config?.versions?.[0]?.version;
    if (version) snapshot = (await api(`${path}/versions/${enc(version)}`)).template;
  }
  document.title = `/${t}/模板${name}${version ? ' · ' + version : ''}`;
  const heading = node('div', undefined, { className: 'tenant-heading version-workspace-heading' }),
    intro = node('div'),
    back = link('← 返回模板目录', `/tenants/${enc(t)}/templates`);
  back.className = 'template-back';
  intro.append(back, node('h1', version ? `${name} · ${version}` : name));
  const controls = node('div', undefined, { className: 'version-workspace-controls' }),
    label = node('label', '选中的版本'),
    select = node('select', undefined, { ariaLabel: '选中的版本' });
  const choices = version ? [version] : [];
  const versionSearch = node('input', undefined, {
    type: 'search',
    ariaLabel: '搜索版本',
    placeholder: '正在加载版本…',
    className: 'version-search',
  });
  const fillVersions = () => {
    const selected = select.value || version || '';
    select.replaceChildren(
      ...choices
        .filter((value) => !versionSearch.value || value.includes(versionSearch.value) || value === selected)
        .map((value) => node('option', value, { value })),
    );
    select.value = selected;
    select.disabled = !choices.length;
  };
  versionSearch.oninput = fillVersions;
  fillVersions();
  label.append(versionSearch);
  let updateReferences;
  async function displayVersions(task) {
    const { versions, error } = await task;
    if (error) {
      if (error.name === 'AbortError') return;
      versionSearch.placeholder = '版本目录加载失败';
      const retry = button('重试版本目录', () => {
        retry.remove();
        versionSearch.placeholder = '正在加载版本…';
        return displayVersions(fetchVersions());
      });
      controls.append(retry);
      return;
    }
    const values = new Set(versions.map((v) => v.version));
    if (version) values.add(version);
    choices.length = 0;
    for (const value of [...values].sort(newestFirst)) choices.push(value);
    versionSearch.placeholder = `搜索 ${choices.length} 个版本`;
    fillVersions();
    updateReferences?.();
  }
  select.onchange = () => {
    location.hash =
      path +
      '?' +
      new URLSearchParams({
        kind: 'versions',
        ref: select.value,
        tab: ['config', 'aliases', 'bindings'].includes(query.get('tab')) ? query.get('tab') : 'config',
      });
  };
  label.append(select);
  controls.append(label);
  const publishedGolden = snapshot?.auto_prepare_snapshot === true;
  const create = button('根据本版本创建', () => publishEditor(t, name, snapshot));
  create.className = 'tenant-search';
  create.disabled = !snapshot;
  controls.append(create);
  heading.append(intro, controls);
  app.append(heading);
  if (snapshot) {
    const overview = section('版本概览');
    overview.className = 'tenant-panel version-overview';
    const grid = node('dl', undefined, { className: 'version-overview-grid' });
    const golden = node('dt', undefined, { className: 'golden-state' });
    const detail = node('span', undefined, { className: 'golden-preparation' });
    const preparation = snapshot.snapshot_preparation;
    const status = preparation?.status;
    const statusLabel =
      { pending: '准备中', ready: '已就绪', failed: '准备失败' }[status] || status || '未提供';
    detail.append(node('span', '已开启'), node('span', ' · '), node('span', statusLabel));
    if (preparation?.reason) detail.append(node('span', ' · '), node('span', preparation.reason));
    const metadata = node('dd');
    golden.append(node('span', 'Golden'));
    metadata.append(publishedGolden ? detail : node('span', '未开启'));
    grid.append(node('dt', '模板名'), node('dd', snapshot.name || name), golden, metadata);
    overview.append(grid);
    const metrics = node('div', undefined, { className: 'version-metrics' }),
      resources = snapshot.resources || {};
    for (const [label, value] of [
      ['CPU 请求', Number.isFinite(resources.cpu_millis) ? `${resources.cpu_millis / 1000} vCPU` : null],
      ['内存请求', Number.isFinite(resources.memory_mib) ? `${resources.memory_mib} MiB` : null],
      ['服务端口', Array.isArray(snapshot.service) ? String(snapshot.service.length) : null],
    ])
      if (value !== null) {
        const cell = node('div');
        cell.append(node('span', label), node('strong', value));
        metrics.append(cell);
      }
    if (metrics.children.length) overview.append(metrics);
  } else if (kind === 'versions') {
    app.append(emptyState('暂无版本', '请先发布一个版本。'));
    return;
  }
  const active = ['config', 'aliases', 'bindings'].includes(query.get('tab'))
    ? query.get('tab')
    : kind === 'aliases'
      ? 'aliases'
      : 'config';
  const tabs = node('div', undefined, {
    className: 'version-workspace-tabs',
    role: 'tablist',
    ariaLabel: '模板版本内容',
  });
  app.append(tabs);
  const versionOptions = displayVersions(catalogTask);
  let aliasNames, aliasTask, selectBinding;
  async function loadAliasNames() {
    if (aliasNames) return aliasNames;
    if (aliasTask) return aliasTask;
    aliasTask = (async () => {
      const names = new Set(),
        seen = new Set();
      let token;
      do {
        const params = new URLSearchParams({ page_size: '100' });
        if (token) params.set('page_token', token);
        const page = await api(`${path}/aliases?${params}`);
        for (const alias of page.aliases || []) names.add(alias.config.alias);
        token = page.next_page_token;
        if (token && seen.has(token)) throw new Error('别名分页游标重复，请重试');
        if (token) seen.add(token);
      } while (token);
      aliasNames = [...names];
      return aliasNames;
    })();
    try {
      return await aliasTask;
    } finally {
      aliasTask = undefined;
    }
  }
  const panels = new Map(),
    loaders = new Map(),
    loaded = new Set(),
    pending = new Map();
  const show = async (value) => {
    for (const [key, { panel, tab }] of panels) {
      panel.hidden = key !== value;
      tab.className = key === value ? 'is-active' : '';
      tab.ariaSelected = String(key === value);
      tab.tabIndex = key === value ? 0 : -1;
    }
    if (loaded.has(value)) return;
    if (pending.has(value)) return pending.get(value);
    const panel = panels.get(value).panel;
    panel.replaceChildren();
    const work = (async () => {
      try {
        await loaders.get(value)(panel);
        loaded.add(value);
      } catch (error) {
        failure(panel, error);
        if (error.name !== 'AbortError') panel.append(button('重试', () => show(value)));
      } finally {
        pending.delete(value);
      }
    })();
    pending.set(value, work);
    return work;
  };
  for (const [value, title] of [
    ['config', '配置'],
    ['aliases', '别名'],
    ['bindings', 'AgentBinding'],
  ]) {
    const tab = button(title, async () => {
        const next = new URLSearchParams(query);
        next.set('tab', value);
        history.replaceState(null, '', '#' + path + '?' + next);
        query = next;
        await show(value);
      }),
      panel = node('section', undefined, {
        className: 'tenant-panel template-config',
        role: 'tabpanel',
        ariaLabel: title,
        hidden: value !== active,
      });
    tab.id = 'workspace-tab-' + value;
    tab.role = 'tab';
    panel.id = 'workspace-panel-' + value;
    tab.setAttribute?.('aria-controls', panel.id);
    panel.setAttribute?.('aria-labelledby', tab.id);
    panel.tabIndex = 0;
    // Move focus without triggering a directory request. Enter or Space activates the tab.
    tab.onkeydown = (event) => {
      const items = Array.from(tabs.children);
      const index = items.indexOf(tab);
      let next;
      switch (event.key) {
        case 'ArrowLeft':
          next = (index + items.length - 1) % items.length;
          break;
        case 'ArrowRight':
          next = (index + 1) % items.length;
          break;
        case 'Home':
          next = 0;
          break;
        case 'End':
          next = items.length - 1;
          break;
        default:
          return;
      }
      event.preventDefault();
      items[next].focus();
    };
    tabs.append(tab);
    app.append(panel);
    panels.set(value, { panel, tab });
  }
  async function openAliasBindings(alias) {
    query.set('tab', 'bindings');
    query.set('binding_ref_kind', 'aliases');
    query.set('binding_ref', alias);
    query.delete('binding_id');
    query.delete('binding_page_token');
    history.replaceState(null, '', '#' + path + '?' + query);
    if (selectBinding) {
      await show('bindings');
      return selectBinding(alias);
    }
    return show('bindings');
  }
  loaders.set('config', async (panel) => {
    panel.className = 'config-panel';
    const displayConfig =
      kind === 'versions' && snapshot
        ? {
            ...config,
            template: { ...snapshot, snapshot_preparation: snapshot.snapshot_preparation ?? '未提供' },
          }
        : config || {};
    readonlyConfiguration(displayConfig, panel);
    if (kind === 'aliases')
      for (const target of config?.alias?.config?.versions || []) {
        const area = section(`目标版本 ${target.version}`, panel);
        const targetConfig =
          target.version === version && snapshot
            ? { template: snapshot }
            : await api(`${path}/versions/${enc(target.version)}`);
        readonlyConfiguration(targetConfig, area);
      }
  });
  loaders.set('aliases', async (panel) => {
    panel.className = 'tenant-panel alias-panel';
    const header = node('div', undefined, { className: 'alias-panel-heading' }),
      intro = node('div');
    intro.append(
      node('h2', '别名'),
      node('p', '配置优先规则和版本权重，查看对应的 AgentBinding。', { className: 'workspace-description' }),
    );
    let selectedName = kind === 'aliases' ? ref : null,
      reloadPage;
    const edit = async (value) => {
      await versionOptions;
      if (workspaceEpoch !== epoch) return;
      aliasEditor(t, name, value, choices, async (alias) => {
        if (workspaceEpoch !== epoch) return;
        selectedName = alias;
        aliasNames = undefined;
        if (value) {
          await reloadPage();
          return;
        }
        query.set('alias', alias);
        query.delete('page_token');
        query.set('tab', 'aliases');
        history.replaceState(null, '', '#' + path + '?' + query);
        loaded.delete('aliases');
        await show('aliases');
      });
    };
    const create = button('创建别名', () => edit());
    create.className = 'tenant-search';
    header.append(intro, create);
    panel.append(header);
    const q = new URLSearchParams();
    for (const key of ['alias', 'page_size', 'page_token']) if (query.has(key)) q.set(key, query.get(key));
    filters(panel, ['alias'], (values) => {
      values.set('kind', kind);
      if (ref) values.set('ref', ref);
      if (version) values.set('version_ref', version);
      values.set('tab', 'aliases');
      location.hash = path + '?' + values;
    });
    const form = panel.querySelector('form');
    form.className = 'tenant-filters alias-filters';
    const input = form.querySelector('input'),
      submit = form.querySelector('button');
    input.placeholder = '输入别名名称';
    input.value = query.get('alias') || '';
    const label = node('label', '别名名称');
    label.append(input);
    submit.textContent = '查询别名';
    submit.className = 'tenant-search';
    form.replaceChildren(label, submit);
    const detail = node('div', undefined, { className: 'alias-detail-card' });
    let selection = 0;
    const weights = (snapshot, summary = false) => {
      const group = node('div', undefined, { className: 'alias-weight-badges' });
      if (summary && snapshot.config.rules?.length)
        group.append(
          node('span', `${snapshot.config.rules.length} 条优先规则`, {
            className: 'tenant-badge alias-rule-count',
          }),
        );
      for (const target of snapshot.config.versions || [])
        group.append(
          node('span', `v${target.version} · 权重 ${target.weight}`, {
            className: 'tenant-badge' + (target.weight ? ' is-active-status' : ''),
          }),
        );
      if (!group.children.length) group.append(node('span', '未提供', { className: 'muted' }));
      return group;
    };
    const renderDetail = async (selected) => {
      const current = ++selection;
      detail.replaceChildren(node('p', '正在加载别名…', { className: 'workspace-description' }));
      const value =
        selected.revision && selected.config.seed
          ? selected
          : kind === 'aliases' && ref === selected.config.alias
            ? config.alias
            : (await api(`${path}/aliases/${enc(selected.config.alias)}`)).alias;
      if (current !== selection || workspaceEpoch !== epoch) return;
      detail.replaceChildren();
      if (query.get('kind') === 'aliases' && query.get('ref') === value.config.alias) {
        kind = 'aliases';
        ref = value.config.alias;
        config = { alias: value };
        loaded.delete('config');
        if (!query.has('binding_ref')) {
          loaded.delete('bindings');
          selectBinding = undefined;
        }
      }
      const title = node('div', undefined, { className: 'alias-panel-heading' }),
        identity = node('div');
      identity.append(
        node('p', 'SELECTED ALIAS', { className: 'workspace-eyebrow' }),
        node('h3', `当前别名 · ${value.config.alias}`),
      );
      const actions = node('div', undefined, { className: 'binding-actions' });
      actions.append(
        button('编辑别名', () => edit(value)),
        button('查看别名 AgentBinding', () => openAliasBindings(value.config.alias)),
      );
      title.append(identity, actions);
      detail.append(title);
      aliasRules(detail, value.config);
      detail.append(weights(value));
      const meta = node('dl', undefined, { className: 'alias-metadata' });
      for (const [key, val] of [
        ['Revision', value.revision],
        ['Seed', value.config.seed],
      ])
        meta.append(node('dt', key), node('dd', val || '未提供'));
      detail.append(meta);
    };
    const selectedAlias = (items) => items.find((item) => item.config.alias === selectedName) || items[0];
    await list(
      panel,
      `${path}/aliases`,
      'aliases',
      ['别名', '版本权重', '操作'],
      (v, index, items) => {
        const selected = selectedAlias(items);
        const next = new URLSearchParams({ kind: 'aliases', ref: v.config.alias, tab: 'aliases' });
        if (version) next.set('version_ref', version);
        const identity = node('div', undefined, { className: 'tenant-name' });
        const view = link(selected === v ? '当前选择' : '查看详情', path + '?' + next);
        view.className = 'tenant-enter';
        const selectAlias = async (event) => {
          if (event?.ctrlKey || event?.metaKey || event?.shiftKey) return;
          event?.preventDefault();
          selectedName = v.config.alias;
          const href = view.getAttribute?.('href') || view.href;
          history.replaceState(null, '', href);
          query = new URLSearchParams(href.split('?')[1]);
          for (const item of panel.querySelectorAll('a')) {
            if (item.className === 'tenant-enter') {
              item.textContent = item === view ? '当前选择' : '查看详情';
              item.ariaCurrent = item === view ? 'true' : 'false';
            }
          }
          const seq = selection + 1;
          try {
            await renderDetail(v);
          } catch (error) {
            if (seq === selection && workspaceEpoch === epoch) failure(detail, error);
          }
          if (seq !== selection || panel.hidden || workspaceEpoch !== epoch) return;
          detail.scrollIntoView?.({ block: 'nearest' });
        };
        view.onclick = selectAlias;
        view.ariaCurrent = selected === v ? 'true' : 'false';
        const label = button(v.config.alias, selectAlias);
        label.className = 'alias-name';
        identity.replaceChildren(node('span', 'A', { className: 'tenant-avatar' }), label);
        const controls = node('div', undefined, { className: 'alias-row-actions' });
        controls.append(
          view,
          button('查看绑定', () => openAliasBindings(v.config.alias)),
        );
        return [identity, weights(v, true), controls];
      },
      q,
      [],
      async (table, items, page, next, reload) => {
        reloadPage = reload;
        if (!page.has('alias') && !page.has('page_token') && !next)
          aliasNames = items.map((item) => item.config.alias);
        detail.remove();
        panel.append(detail);
        detail.className = 'alias-detail-card';
        const selected = selectedAlias(items);
        if (selected) return renderDetail(selected);
        selection++;
        detail.className = '';
        detail.replaceChildren(
          emptyState('暂无别名', '创建别名后，即可配置版本权重并查看关联的 AgentBinding。'),
        );
      },
    );
  });
  loaders.set('bindings', async (panel) => {
    const initialKind = ['versions', 'aliases'].includes(query.get('binding_ref_kind'))
      ? query.get('binding_ref_kind')
      : kind;
    const initialRef = query.get('binding_ref') ?? (initialKind === kind ? ref : undefined);
    panel.className = 'tenant-panel binding-list-panel';
    const form = node('form', undefined, { className: 'tenant-filters binding-reference-filters' });
    const type = node('select', undefined, { name: 'ref_kind' });
    const reference = node('select', undefined, { name: 'ref', required: true });
    const id = node('input', undefined, {
      name: 'binding_id',
      value: query.get('binding_id') || '',
      placeholder: '完整 Binding ID',
    });
    const submit = node('button', '查询', { type: 'submit', className: 'tenant-search' });
    const status = node('div', undefined, { role: 'status' }),
      results = node('div', undefined, { className: 'binding-results' });
    for (const [value, title] of [
      ['versions', '版本'],
      ['aliases', '别名'],
    ])
      type.append(node('option', title, { value }));
    type.value = initialKind;
    for (const [title, input] of [
      ['引用类型', type],
      ['引用名称', reference],
      ['Binding ID（可选）', id],
    ]) {
      const label = node('label', title);
      label.append(input);
      form.append(label);
    }
    const local = bindingPageFilters(t);
    form.append(submit);
    panel.append(form, local.bar, local.notice, status, local.empty, results);
    const stateEpoch = epoch;
    let selection = 0,
      request = 0;
    const current = () => epoch === stateEpoch;
    function options(values, preferred) {
      const names = new Set(values);
      if (preferred) names.add(preferred);
      reference.replaceChildren(...Array.from(names, (value) => node('option', value, { value })));
      reference.value = preferred || values[0] || '';
      reference.disabled = submit.disabled = !reference.value;
      if (!reference.value)
        reference.append(node('option', type.value === 'aliases' ? '暂无别名' : '暂无版本', { value: '' }));
    }
    updateReferences = () => {
      if (type.value === 'versions') options(choices, reference.value || version);
    };
    async function search(initial = false) {
      const bindingKind = type.value,
        bindingRef = reference.value;
      if (!bindingRef || !current()) return;
      const ticket = ++request;
      status.replaceChildren();
      if (!initial) {
        query.set('tab', 'bindings');
        query.set('binding_ref_kind', bindingKind);
        query.set('binding_ref', bindingRef);
        query.delete('binding_page_token');
        if (id.value.trim()) query.set('binding_id', id.value);
        else query.delete('binding_id');
        history.replaceState(null, '', '#' + path + '?' + query);
      }
      const params = new URLSearchParams({ template: name, ref_kind: bindingKind, ref: bindingRef });
      for (const key of ['binding_id', 'page_size']) if (query.has(key)) params.set(key, query.get(key));
      if (query.has('binding_page_token')) params.set('page_token', query.get('binding_page_token'));
      const active = () => current() && request === ticket;
      const reload = () => (active() ? search() : undefined);
      results.replaceChildren();
      local.setPage();
      const target = node('div');
      results.append(target);
      submit.disabled = true;
      try {
        await list(
          target,
          `/tenants/${enc(t)}/bindings`,
          'bindings',
          ['Binding', '阶段', '当前环境 current', '次要环境 secondary', '操作'],
          (v) => {
            return bindingListRow(v, t, name, bindingKind, bindingRef, local.apply, reload);
          },
          params,
          [],
          (table, items, page) => {
            if (!active()) return;
            local.setPage(table, items, page);
            if (page.has('page_size')) query.set('page_size', page.get('page_size'));
          },
        );
      } catch (error) {
        if (active() && error.name !== 'AbortError') {
          failure(status, error);
          status.append(button('重试', () => search()));
        }
      } finally {
        if (active()) submit.disabled = false;
      }
    }
    async function choose(preferred, initial = false) {
      const serial = ++selection;
      request++;
      status.replaceChildren();
      results.replaceChildren();
      local.setPage();
      if (type.value === 'aliases') {
        if (!aliasNames) {
          reference.disabled = submit.disabled = true;
          reference.replaceChildren(node('option', '正在加载别名…', { value: '' }));
        }
        try {
          const names = await loadAliasNames();
          if (serial !== selection || !current()) return;
          options(names, preferred);
        } catch (error) {
          if (serial !== selection || !current() || error.name === 'AbortError') return;
          reference.replaceChildren(node('option', '别名加载失败', { value: '' }));
          failure(status, error);
          status.append(button('重试', () => choose(preferred, initial)));
          return;
        }
      } else options(choices, preferred || version);
      if (reference.value) await search(initial);
    }
    selectBinding = (alias) => {
      type.value = 'aliases';
      id.value = '';
      return choose(alias);
    };
    type.onchange = () => choose(type.value === kind ? ref : undefined);
    reference.onchange = () => search();
    form.onsubmit = (event) => {
      event.preventDefault();
      if (!submit.disabled) return search();
    };
    await choose(initialRef, true);
  });
  await show(active);
  if (workspaceEpoch !== epoch) return;
  app.querySelector('.route-loading')?.remove();
  app.ariaBusy = 'false';
  await versionOptions;
}

export { template };
