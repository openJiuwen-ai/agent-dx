import { app, copyValue, enc, node, link, button, bindingReturn, failure, guarded } from './ui.js';
import { terminal, openTerminal } from './terminal.js';
import { session, api } from './api.js';
import { files } from './files.js';
const bindingStates = new WeakMap(),
  renderedBindings = new WeakMap();
const statusLabels = {
  active: '有效',
  deleting: '删除中',
  running: '运行中',
  paused: '已暂停',
  failed: '失败',
  starting: '启动中',
  pending: '等待中',
  creating: '创建中',
  ready: '已就绪',
  pausing: '暂停中',
  resuming: '恢复中',
  stopped: '已停止',
  absent: '不存在',
  unknown: '未知',
  changed: '绑定已变化，请刷新',
};
function stateLabel(status) {
  return statusLabels[status] || status || '未知';
}
function showBindingState(state, status) {
  if (!Object.hasOwn(statusLabels, status)) status = 'unknown';
  bindingStates.set(state, { status });
  state.textContent = stateLabel(status);
  state.className =
    'binding-state ' +
    (status === 'running'
      ? 'is-running'
      : status === 'paused'
        ? 'is-paused'
        : status === 'failed'
          ? 'is-failed'
          : status === 'unknown' || status === 'absent'
            ? 'is-neutral'
            : 'is-warning');
  state.hidden = false;
}
function bindingScopeKey({ template, template_ref, binding_id }) {
  return JSON.stringify([template, template_ref?.version, template_ref?.alias, binding_id]);
}
function bindingPageFilters(t) {
  const bar = node('div', undefined, { className: 'binding-page-filters' });
  const phase = node('select', undefined, { name: 'phase', ariaLabel: 'Binding 阶段' });
  const environment = node('select', undefined, { name: 'environment_status', ariaLabel: '当前环境状态' });
  environment.title = '仅筛选本页已获取的当前环境状态。';
  const count = node('span', undefined, { role: 'status', className: 'local-count' });
  const reset = button('清除筛选', () => {
    phase.value = environment.value = '';
    apply();
  });
  const empty = node('p', '本页没有匹配项，可翻页或清除筛选。', { className: 'local-empty', hidden: true });
  const states = new Map([
    ['', '全部环境状态'],
    ['running', '运行中'],
    ['paused', '已暂停'],
    ['absent', '不存在'],
    ['unknown', '未知'],
    ['unchecked', '未查询'],
    ['changed', '绑定已变化'],
    ['unconfigured', '未配置'],
  ]);
  for (const [value, title] of [
    ['', '全部阶段'],
    ['active', '有效 · active'],
    ['deleting', '删除中 · deleting'],
  ]) {
    phase.append(node('option', title, { value }));
  }
  for (const [value, title] of states) environment.append(node('option', title, { value }));
  phase.value = environment.value = '';
  let rows = [],
    query = '';
  const notice = node('p', undefined, { className: 'batch-notice', role: 'status', hidden: true });
  const batch = button('获取本页环境状态', async () => {
    if (batch.disabled) return;
    const page = rows,
      previous = page.map((item) => bindingStates.get(item.state));
    batch.disabled = true;
    batch.textContent = '正在获取本页状态…';
    notice.hidden = true;
    try {
      const data = await api(`/tenants/${enc(t)}/bindings/environment-statuses?${query}`);
      if (page !== rows) return;
      const results = new Map(data.items.map((item) => [bindingScopeKey(item), item]));
      page.forEach(({ state, binding }, i) => {
        if (!state || bindingStates.get(state) !== previous[i]) return;
        const result = results.get(bindingScopeKey(binding.scope));
        const same =
          result &&
          result.generation === binding.generation &&
          result.environment_id === binding.current?.environment_id;
        showBindingState(state, same ? result.status : 'changed');
      });
      apply();
      notice.textContent = data.partial
        ? '已达查询上限，未查到的环境显示为「未知」。可打开详情单独核实。'
        : '';
      notice.hidden = !notice.textContent;
    } catch (error) {
      if (page === rows && error.name !== 'AbortError') {
        notice.textContent =
          error.kind === 'console_rate_limited'
            ? error.message
            : '未能获取本页环境状态，已保留原有结果。请重试。';
        notice.hidden = false;
      }
    } finally {
      if (page === rows) {
        batch.disabled = false;
        batch.textContent = '获取本页环境状态';
      }
    }
  });
  batch.className = 'binding-batch';
  batch.disabled = true;
  batch.title = '批量获取本页全部 Binding 的当前环境状态，包括筛选隐藏的行';
  function apply() {
    let matches = 0;
    for (const item of rows) {
      const status = item.state ? bindingStates.get(item.state)?.status || 'unchecked' : 'unconfigured';
      if (!states.has(status)) {
        states.set(status, stateLabel(status));
        environment.append(node('option', stateLabel(status), { value: status }));
      }
      item.row.hidden = !!(
        (phase.value && phase.value !== item.binding.phase) ||
        (environment.value && environment.value !== status)
      );
      if (!item.row.hidden) matches++;
    }
    count.textContent = `本页匹配 ${matches} / ${rows.length}`;
    reset.disabled = !phase.value && !environment.value;
    empty.textContent =
      environment.value && rows.some((item) => item.state && !bindingStates.has(item.state))
        ? '本页无匹配项。可点击「获取本页环境状态」后再筛选。'
        : '本页没有匹配项，可翻页或清除筛选。';
    empty.hidden = matches > 0 || rows.length === 0;
  }
  phase.onchange = environment.onchange = apply;
  bar.append(node('strong', '本页筛选'), phase, environment, reset, batch, count);
  function setPage(_table, items = [], page) {
    notice.hidden = true;
    query = page?.toString() || '';
    batch.textContent = '获取本页环境状态';
    batch.disabled = !items.length;
    rows = items.map((item) => renderedBindings.get(item));
    apply();
  }
  return { bar, notice, empty, setPage, apply };
}
function bindingListRow(value, t, name, kind, ref, onChange, reload) {
  const b = value.binding || value,
    s = b.scope;
  const binding = node('div', undefined, { className: 'binding-list-identity' });
  binding.append(
    node('code', s.binding_id, { className: 'binding-primary', title: s.binding_id }),
    node('span', `generation · ${b.generation ?? '未知'}`, {
      className: 'binding-generation',
      title: String(b.generation ?? '未知'),
    }),
    copyValue(s.binding_id),
  );
  const state = node('span', undefined, { role: 'status', hidden: true });
  const cells = [];
  for (const slot of ['current', 'secondary']) {
    const env = slot === 'current' ? b.current : b.secondary?.environment;
    const identity = node('div', undefined, { className: 'binding-list-identity' });
    if (env) {
      const heading = node('div', undefined, { className: 'binding-environment-heading' });
      heading.append(node('span', `v${env.version}`, { className: 'tenant-badge' }));
      if (slot === 'current') heading.append(state);
      identity.append(
        heading,
        node('code', env.environment_id, { className: 'binding-environment-id', title: env.environment_id }),
      );
      if (slot === 'secondary')
        identity.append(node('span', b.secondary.intent, { className: 'binding-intent' }));
    } else {
      identity.textContent = '未配置';
      identity.className += ' is-empty';
    }
    cells.push(identity);
  }
  const onStatus = (status, generation, id) => {
    if (generation !== b.generation || id !== b.current?.environment_id) status = 'changed';
    showBindingState(state, status || 'unknown');
    onChange();
  };
  const actions = node('div', undefined, { className: 'binding-row-actions' });
  actions.append(
    button('查看详情', () => bindingModal(t, name, kind, ref, s.binding_id, onStatus, b)),
    button('强制删除', () => bindingDeleteModal(t, name, kind, ref, b, reload)),
  );
  const columns = [
    binding,
    node('span', stateLabel(b.phase), {
      className: 'tenant-badge' + (b.phase === 'active' ? ' is-active-status' : ''),
    }),
    ...cells,
    actions,
  ];
  columns.onRender = (row) =>
    renderedBindings.set(value, { row, binding: b, state: b.current ? state : null });
  return columns;
}
async function bindingModal(t, name, kind, ref, id, onStatus, row) {
  for (const previous of app.querySelectorAll('dialog')) previous.close();
  const dialog = node('dialog', undefined, {
      className: 'version-dialog binding-modal',
      ariaLabel: 'Binding 详情',
    }),
    header = node('div', undefined, { className: 'version-dialog-header' }),
    body = node('div', undefined, {
      className: 'version-dialog-body tenant-page template-detail binding-detail',
    });
  let closed = false;
  const previousTerminal = terminal;
  dialog.onclose = () => {
    closed = true;
    if (terminal !== previousTerminal) terminal?.close();
    dialog.remove();
  };
  header.append(
    node('h2', 'Binding 详情'),
    button('关闭', () => dialog.close()),
  );
  dialog.append(header, body);
  app.append(dialog);
  dialog.showModal();
  await guarded(body, () => binding(t, name, kind, ref, id, body, () => closed, onStatus, row));
}
function bindingDeleteModal(t, name, kind, ref, b, reload) {
  for (const previous of app.querySelectorAll('dialog')) previous.close();
  const id = b.scope.binding_id,
    dialog = node('dialog', undefined, {
      className: 'version-dialog binding-delete-modal',
      ariaLabel: '强制删除 Binding',
    }),
    header = node('div', undefined, { className: 'version-dialog-header' }),
    body = node('div', undefined, { className: 'version-dialog-body' }),
    footer = node('div', undefined, { className: 'version-dialog-footer' }),
    status = node('div', undefined, { role: 'status' }),
    input = node('input', undefined, { ariaLabel: '确认 Binding ID', placeholder: '输入完整 Binding ID' }),
    label = node('label', '确认 Binding ID');
  let busy = false;
  dialog.onclose = () => dialog.remove();
  header.append(
    node('h2', '强制删除 Binding'),
    button('关闭', () => dialog.close()),
  );
  body.append(
    node('p', id, { className: 'binding-primary' }),
    node('p', '请输入完整 Binding ID 确认删除。共享工作区数据不随 Binding 删除。', {
      className: 'binding-env-notice',
    }),
  );
  label.append(input);
  body.append(label);
  const submit = button('确认强制删除', async () => {
    if (busy || input.disabled || input.value !== id) return;
    busy = true;
    submit.disabled = true;
    status.replaceChildren();
    try {
      const result = await api(`/tenants/${enc(t)}/bindings/${enc(name)}/${kind}/${enc(ref)}/${enc(id)}`, {
        method: 'DELETE',
        body: JSON.stringify({ expected_generation: b.generation }),
      });
      if (result?.status !== 'deleted') {
        input.disabled = true;
        status.textContent = result?.message || '删除结果未知，请刷新后核实。';
        return;
      }
      dialog.close();
      await reload();
    } catch (error) {
      // Only definite client-side rejections (e.g. rate limiting) allow retry here.
      if (!error.status || error.status === 409 || error.status >= 500) input.disabled = true;
      failure(status, error);
    } finally {
      busy = false;
      submit.disabled = input.disabled || input.value !== id;
    }
  });
  submit.disabled = true;
  submit.className = 'binding-danger';
  input.oninput = () => {
    submit.disabled = busy || input.disabled || input.value !== id;
  };
  footer.append(
    status,
    button('取消', () => dialog.close()),
    submit,
  );
  dialog.append(header, body, footer);
  app.append(dialog);
  dialog.showModal();
}
async function binding(t, name, kind, ref, id, parent = app, isClosed = () => false, onStatus, row) {
  const modal = parent !== app;
  const section = (title) => {
    const el = node('section');
    el.append(node('h2', title));
    parent.append(el);
    return el;
  };
  if (!modal) {
    app.className = 'tenant-page template-page template-detail binding-detail';
    document.title = `/${t}/模板${name}/Binding ${id}`;
    const back = link('返回模板详情', bindingReturn(t, name, kind, ref));
    back.className = 'template-back';
    app.append(back);
    const heading = node('div', undefined, { className: 'tenant-heading' }),
      intro = node('div');
    intro.append(
      node('p', 'AGENT BINDING', { className: 'workspace-eyebrow' }),
      node('h1', id),
      node('p', `模板 ${name} · ${kind === 'aliases' ? '别名' : '版本'} ${ref}`, {
        className: 'workspace-description',
      }),
    );
    heading.append(intro, node('span', t, { className: 'workspace-context' }));
    app.append(heading);
  }
  const path = `/tenants/${enc(t)}/bindings/${enc(name)}/${kind}/${enc(ref)}/${enc(id)}`,
    b = row ?? (await api(path)).binding;
  if (isClosed()) return;
  const identity = section('Binding 摘要');
  identity.className = 'tenant-panel';
  const summary = node('dl', undefined, { className: 'binding-summary-grid' });
  for (const [title, value] of [
    ['Binding ID', b.scope?.binding_id || id],
    ['模板', b.scope?.template || name],
    ['绑定阶段', stateLabel(b.phase)],
  ])
    summary.append(node('dt', title), node('dd', value || '未知'));
  identity.append(summary);
  const environments = section('环境');
  environments.className = 'tenant-panel';
  const grid = node('div', undefined, { className: 'binding-env-grid' });
  const storage = section('文件（只读）');
  storage.className = 'tenant-panel';
  if (session?.shared_files_enabled === false) storage.remove();
  const slots = b.secondary?.environment ? ['current', 'secondary'] : ['current'];
  const switcher = node('div', undefined, { className: 'slot-switch', role: 'group', ariaLabel: '选择环境' });
  if (slots.length > 1) environments.append(switcher);
  environments.append(grid);
  let activeSlot = 'current';
  const storageTitle = node('div', undefined, { className: 'binding-storage-title' }),
    views = new Map();
  const refreshFiles = button('加载文件', async () => {
    if (refreshFiles.disabled || isClosed()) return;
    refreshFiles.disabled = true;
    refreshFiles.textContent = '加载中…';
    try {
      await views.get(activeSlot).files();
    } finally {
      updateFiles();
    }
  });
  refreshFiles.disabled = true;
  storageTitle.append(node('h2', '文件（只读）'), refreshFiles);
  storage.replaceChildren(
    storageTitle,
    node('p', '按环境选择授权目录，浏览、预览和下载文件。所有路径均相对授权根目录。', {
      className: 'workspace-description',
    }),
  );
  function updateFiles() {
    const view = views.get(activeSlot);
    refreshFiles.disabled = b.phase === 'deleting' || !view || view.fileBusy;
    refreshFiles.textContent = view?.fileBusy ? '加载中…' : view?.filesLoaded ? '刷新' : '加载文件';
  }
  async function activate(slot) {
    activeSlot = slot;
    for (const [key, view] of views) {
      view.area.hidden = view.fileArea.hidden = key !== slot;
      view.button.ariaPressed = String(key === slot);
    }
    updateFiles();
    const current = views.get(slot);
    if (current && !current.queried) {
      current.queried = true;
      await current.load();
    }
  }
  for (const slot of slots) {
    if (isClosed()) return;
    const env = slot === 'current' ? b.current : b.secondary?.environment,
      area = node('div', undefined, { className: 'binding-env-card' });
    grid.append(area);
    const title = node('div', undefined, { className: 'binding-env-title' }),
      badge = node('span', undefined, { className: 'tenant-badge', hidden: true });
    title.append(node('h3', slot === 'current' ? '当前环境' : '次要环境'), badge);
    area.append(title);
    if (!env?.environment_id) {
      area.append(
        node('p', slot === 'secondary' ? '未配置次要环境' : '未配置当前环境', {
          className: 'workspace-description',
        }),
      );
      continue;
    }
    const context = new URLSearchParams({
      slot,
      expected_generation: b.generation,
      environment_id: env.environment_id,
    });
    const details = node('dl', undefined, { className: 'binding-summary-grid env-identity' });
    const identity = node('dd', env.environment_id);
    identity.append(copyValue(env.environment_id, '复制环境 ID'));
    details.append(
      node('dt', '环境 ID'),
      identity,
      node('dt', '实际版本'),
      node('dd', env.version),
      node('dt', '绑定代次'),
      node('dd', b.generation),
    );
    if (slot === 'secondary') details.append(node('dt', '用途'), node('dd', b.secondary.intent));
    area.append(details);
    const controls = node('div', undefined, { className: 'binding-actions' }),
      notice = node('p', undefined, { className: 'binding-env-notice' }),
      errors = node('div', undefined, { role: 'status' }),
      terminalArea = node('div');
    const connect = button('连接终端', () =>
      openTerminal(terminalArea, `${path}/terminal/${slot}?${context}`),
    );
    connect.className = 'tenant-search';
    connect.disabled = true;
    const target = { expected_generation: b.generation, environment_id: env.environment_id };
    const endpoint = `${path}/environment/${slot}`;
    const confirmation = node('div', undefined, { className: 'env-confirm', hidden: true });
    const wake = button('恢复环境', () => operate('wake'));
    const pause = button('暂停环境', () => confirmAction('pause'));
    const remove = button('删除环境', () => confirmAction('delete'));
    const retry = button('重新查询', () => load(true));
    wake.className = 'tenant-search';
    remove.className = 'binding-danger';
    controls.append(wake, connect, pause, retry, remove);
    area.append(controls, confirmation, notice, errors, terminalArea);
    let busy = false,
      observed;
    const fileArea = node('div', undefined, { className: 'binding-storage' }),
      fileContent = node('div');
    fileArea.append(node('h3', `${slot} · ${env.environment_id}`), fileContent);
    storage.append(fileArea);
    const loadFiles = async () => {
      fileContent.replaceChildren();
      if (observed === 'absent') {
        fileContent.append(
          node('p', '当前环境不存在，暂无可浏览的文件。', { className: 'workspace-description' }),
        );
        return;
      }
      const view = node('div');
      fileContent.append(view);
      await guarded(view, () => files(view, path, context));
    };
    function display(status) {
      badge.hidden = false;
      const active = b.phase === 'active' && !!b.generation && !!env.environment_id;
      observed = status;
      showBindingState(badge, status);
      connect.disabled = !active || status !== 'running';
      wake.hidden = !active || status !== 'paused';
      pause.hidden = !active || status !== 'running';
      remove.hidden = !active || !['running', 'paused', 'failed'].includes(status);
      notice.textContent =
        {
          running: '环境运行中，可连接终端。暂停或删除会中断当前连接。',
          paused: '环境已暂停，恢复后可连接终端。',
          absent: '环境不存在，Binding 仍保留。',
          failed: '环境运行失败，可删除此环境并保留 Binding。',
        }[status] || '环境状态未知或尚未就绪，请重新查询。';
      if (b.phase === 'deleting') notice.textContent = 'Binding 正在删除，暂时无法操作环境。';
      if (status !== 'running' && terminal?.parent === terminalArea) terminal.close();
      if (slot === 'current') onStatus?.(status, b.generation, env.environment_id);
    }
    function lock(value) {
      busy = value;
      for (const control of [wake, pause, remove, retry]) control.disabled = value;
      connect.disabled = value || b.phase === 'deleting' || observed !== 'running';
    }
    async function load(refresh = false) {
      if (busy) return;
      lock(true);
      errors.replaceChildren();
      confirmation.hidden = true;
      const previous = observed;
      try {
        const state = await api(endpoint + '?' + new URLSearchParams(target));
        const status = state.environment.status;
        if (isClosed()) {
          if (refresh && slot === 'current') onStatus?.(status, b.generation, env.environment_id);
          return;
        }
        display(status);
        if (status === 'absent') await loadFiles();
        else if (previous === 'absent') {
          fileContent.replaceChildren();
          if (view.filesLoaded) await view.files();
        }
      } catch (error) {
        if (error.name === 'AbortError' || isClosed()) return;
        const changed = ['generation_conflict', 'environment_context_conflict'].includes(error.kind);
        display(changed ? 'changed' : 'unknown');
        failure(errors, error);
        if (changed) notice.textContent = 'Binding 已变化，请关闭详情并刷新列表。';
      } finally {
        lock(false);
      }
    }
    async function operate(action) {
      if (busy || isClosed()) return;
      const deleting = action === 'delete';
      confirmation.hidden = true;
      controls.hidden = false;
      lock(true);
      errors.replaceChildren();
      notice.textContent = { pause: '正在暂停并保存快照…', delete: '正在删除环境…', wake: '正在恢复环境…' }[
        action
      ];
      try {
        await api(deleting ? endpoint : endpoint + '/' + action, {
          method: deleting ? 'DELETE' : 'POST',
          body: JSON.stringify(target),
        });
      } catch (error) {
        if (error.kind === 'console_rate_limited') {
          notice.textContent = error.message;
          lock(false);
          return;
        }
        if (error.name !== 'AbortError' && !isClosed()) {
          const changed = ['generation_conflict', 'environment_context_conflict'].includes(error.kind);
          display(changed ? 'changed' : 'unknown');
          failure(errors, error);
          notice.textContent = changed
            ? 'Binding 已变化，请关闭详情并刷新列表。'
            : '请重新查询原环境，确认结果后再操作。';
        }
        lock(false);
        return;
      }
      lock(false);
      await load(true);
    }
    function confirmAction(action) {
      if (busy) return;
      const deleting = action === 'delete';
      controls.hidden = true;
      confirmation.hidden = false;
      errors.replaceChildren();
      confirmation.replaceChildren(
        node('strong', deleting ? '确定删除这个环境？' : '确定暂停这个环境？'),
        node(
          'p',
          deleting
            ? '此操作不可撤销。运行进程和环境内未持久化的数据将丢失，Binding 保留。请输入完整环境 ID 确认。'
            : '将保存快照并中断当前执行。后续访问可能再次唤醒环境。',
        ),
        node('code', env.environment_id),
      );
      const input = node('input', undefined, { placeholder: '输入完整环境 ID', ariaLabel: '确认环境 ID' });
      const cancel = button('取消', () => {
        confirmation.hidden = true;
        controls.hidden = false;
      });
      const submit = button(deleting ? '确认删除环境' : '确认暂停', () => {
        if (confirmation.hidden || busy || (deleting && input.value !== env.environment_id)) return;
        return operate(action);
      });
      if (deleting) {
        submit.className = 'binding-danger';
        submit.disabled = true;
        input.oninput = () => {
          submit.disabled = input.value !== env.environment_id;
        };
        confirmation.append(input);
      } else submit.className = 'tenant-search';
      const actions = node('div', undefined, { className: 'binding-actions' });
      actions.append(cancel, submit);
      confirmation.append(actions);
      (deleting ? input : cancel).focus?.();
      confirmation.scrollIntoView?.({ block: 'nearest' });
    }
    wake.hidden = pause.hidden = remove.hidden = true;
    const choose = button(slot === 'current' ? '当前环境' : '次要环境', () => activate(slot));
    switcher.append(choose);
    const view = {
      button: choose,
      area,
      fileArea,
      load,
      filesLoaded: false,
      fileBusy: false,
      queried: false,
      files: async () => {
        if (view.fileBusy) return;
        view.filesLoaded = true;
        view.fileBusy = true;
        try {
          await loadFiles();
        } finally {
          view.fileBusy = false;
        }
      },
    };
    views.set(slot, view);
  }
  await activate('current');
  if (modal || isClosed()) return;
  const main = section('危险操作');
  main.className = 'tenant-panel binding-danger-panel';
  main.append(
    node('p', '需输入完整 Binding ID，提交当前 expected_generation。共享工作区数据不随 Binding 删除。', {
      className: 'binding-env-notice',
    }),
  );
  const remove = button('强制删除', () =>
    bindingDeleteModal(t, name, kind, ref, b, () => {
      location.hash = bindingReturn(t, name, kind, ref);
    }),
  );
  remove.className = 'binding-danger';
  main.append(remove);
}

export { binding, bindingListRow, bindingPageFilters };
