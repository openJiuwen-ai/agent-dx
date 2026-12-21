import { app, enc, node, button, guardEditor, failure } from './ui.js';
import { versionCatalogs, api, epoch } from './api.js';
import { configTitles, fieldTitles, configGroups } from './configuration.js';
let editorInputSequence = 0;
function editRule(rule, row, remove) {
  const cidr = node('input', undefined, { value: rule.cidr, placeholder: 'IPv4 / CIDR' });
  const protocol = node('select', undefined, { ariaLabel: '出站协议' });
  for (const value of ['tcp', 'udp', 'icmp', 'any'])
    protocol.append(node('option', value.toUpperCase(), { value }));
  protocol.value = rule.protocol;
  const port = (value) =>
    node('input', undefined, {
      type: 'number',
      min: 1,
      max: 65535,
      placeholder: '全部',
      value: value == null ? '' : String(value),
    });
  const first = port(rule.ports?.first),
    last = port(rule.ports?.last);
  for (const [label, input] of [
    ['目标网段', cidr],
    ['协议', protocol],
    ['起始端口', first],
    ['结束端口', last],
  ]) {
    const group = node('label', label);
    group.append(input);
    row.append(group);
  }
  const del = button('删除', remove);
  del.className = 'editor-delete';
  row.append(del);
  return () => {
    const edited = { ...rule, cidr: cidr.value, protocol: protocol.value };
    if (first.value === '' && last.value === '') {
      if (rule.ports != null) delete edited.ports;
    } else {
      const start = Number(first.value),
        end = Number(last.value);
      if (!['tcp', 'udp'].includes(protocol.value))
        throw new Error('仅 TCP 和 UDP 可指定端口，请清空两个端口框');
      if (!Number.isInteger(start) || !Number.isInteger(end) || start < 1 || end > 65535 || start > end) {
        throw new Error('请填写 1 到 65535 之间的端口，结束端口不能小于起始端口');
      }
      edited.ports = { ...rule.ports, first: start, last: end };
    }
    return edited;
  };
}
const templateChoices = new Map([
  ['volumes[].access_mode', ['访问模式', { shared: '共享', exclusive: '独占' }]],
  ['volumes[].source.type', ['卷来源类型', { directory: '目录' }]],
  ['mounts[].type', ['挂载类型', { bind: '绑定挂载' }]],
  [
    'mounts[].options[]',
    ['挂载选项', { ro: '只读', rw: '读写', nosuid: '忽略 SUID', nodev: '禁用设备', noexec: '禁止执行' }],
  ],
  ['service[].protocol', ['服务协议', { http: 'HTTP', ws: 'WebSocket', ssh: 'SSH' }]],
  ['lifecycle.idle_action', ['空闲动作', { delete: '删除', pause: '暂停' }]],
  ['lifecycle.pause.storage', ['快照存储', { configured: '跟随平台配置', local: '本地', shared: '共享' }]],
  ['lifecycle.pause.retention.kind', ['保留策略', { ttl: '限时保留', forever: '永久保留' }]],
]);
function newTemplateDraft() {
  return {
    name: '',
    image: '',
    isolation_runtime: 'runsc',
    auto_prepare_snapshot: false,
    resources: { cpu_millis: 1000, memory_mib: 1024 },
    service: [],
    env: {},
    volumes: [],
    mounts: [],
    lifecycle: {
      idle_timeout_seconds: 0,
      idle_action: 'delete',
      pause: {
        storage: 'configured',
        timeout_seconds: 300,
        retention: { kind: 'ttl', ttl_seconds: 90000 },
      },
    },
  };
}
function editValues(value, parent, field = '', path = field, creating = false) {
  const choice = templateChoices.get(path);
  if (choice) {
    const [title, options] = choice;
    if (!Object.hasOwn(options, value))
      throw new Error(`${title} 可选值为 ${Object.keys(options).join('、')}`);
    const input = node('select', undefined, { ariaLabel: title });
    for (const [key, label] of Object.entries(options))
      input.append(node('option', `${label} · ${key}`, { value: key }));
    input.value = value;
    parent.append(input);
    return () => input.value;
  }

  if (value === null || typeof value !== 'object') {
    const type = typeof value === 'boolean' ? 'checkbox' : typeof value === 'number' ? 'number' : 'text';
    const multiline = typeof value === 'string' && /[\r\n]/.test(value);
    const input = multiline
      ? node('textarea', undefined, { rows: 3 })
      : node('input', undefined, { type, checked: value === true });
    input.value = value === null ? '' : String(value);
    const initial = input.value;
    parent.append(input);
    return () => {
      if (type === 'checkbox') return input.checked;
      if (type === 'number') {
        const number = Number(input.value);
        if (input.value === '' || !Number.isSafeInteger(number))
          throw new Error(`${fieldTitles.get(field) || field} 需要填写有效整数`);
        return number;
      }
      return input.value === initial ? value : input.value;
    };
  }
  const array = Array.isArray(value),
    dictionary = ['env', 'labels', 'annotations'].includes(field);
  const grid = node('div', undefined, {
    className: 'editor-group' + (dictionary ? ' editor-dictionary' : array ? ' editor-list' : ''),
  });
  const items = new Map();
  let sequence = 0;
  const add = (key, val) => {
    if (array && (field === 'allow' || field === 'deny')) {
      const row = node('div', undefined, { className: 'editor-rule' });
      const read = editRule(val, row, () => {
        items.delete(key);
        row.remove();
      });
      items.set(key, { row, read });
      grid.append(row);
      return;
    }
    const nested = val !== null && typeof val === 'object';
    const row = node('div', undefined, {
      className: 'editor-row' + (nested ? ' editor-nested' : key === 'image' ? ' editor-wide' : ''),
    });
    const control = node('div', undefined, { className: 'editor-control' });
    const childPath = array ? path + '[]' : path ? path + '.' + key : key;
    const title = array
      ? `第 ${Number(key) + 1} 项`
      : dictionary
        ? key
        : templateChoices.get(childPath)?.[0] || fieldTitles.get(key) || key;
    const label = node(nested ? 'strong' : 'label', title, { title: key });
    row.append(label, control);
    const read = editValues(val, control, key, childPath);
    items.set(key, { row, read });
    if (!nested) {
      const input = control.children[0];
      input.id = 'editor-' + ++editorInputSequence;
      label.htmlFor = input.id;
      if (key === 'name' && path === '') {
        input.placeholder = '请输入模板名称';
        input.readOnly = !creating;
      }
      if (key === 'image' && path === '') input.placeholder = '仓库地址/镜像名:标签';
    }
    if (array || dictionary) {
      const remove = button('删除', () => {
        items.delete(key);
        row.remove();
      });
      remove.className = 'editor-delete';
      remove.ariaLabel = `删除 ${title}`;
      remove.title = remove.ariaLabel;
      row.append(remove);
    }
    grid.append(row);
  };
  for (const [key, val] of Object.entries(value)) {
    add(key, val);
    sequence++;
  }
  if (path === 'lifecycle.pause.retention' && items.has('kind')) {
    if (!items.has('ttl_seconds')) add('ttl_seconds', 90000);
    const kind = items.get('kind').row.querySelector('select'),
      ttl = items.get('ttl_seconds');
    kind.onchange = () => {
      ttl.row.hidden = kind.value !== 'ttl';
    };
    kind.onchange();
    parent.append(grid);
    return () => {
      if (kind.value === 'forever') return { kind: 'forever' };
      const seconds = ttl.read();
      if (seconds <= 0) throw new Error('限时保留需要填写正数秒数');
      return { kind: 'ttl', ttl_seconds: seconds };
    };
  }
  if (dictionary) {
    const actions = node('div', undefined, { className: 'editor-add' });
    const key = node('input', undefined, { placeholder: '新键', ariaLabel: '新键' }),
      text = node('input', undefined, { value: '', placeholder: '新值', ariaLabel: '新值' });
    const error = node('div', undefined, { role: 'alert', className: 'error' });
    const search = node('input', undefined, {
      type: 'search',
      placeholder: '按名称查找',
      ariaLabel: '按名称查找',
    });
    const empty = node('p', '没有匹配的条目', { className: 'local-empty', hidden: true });
    const filter = () => {
      const term = search.value.trim().toLowerCase();
      for (const [name, { row }] of items) row.hidden = !name.toLowerCase().includes(term);
      empty.hidden = !term || [...items.values()].some(({ row }) => !row.hidden);
    };
    grid.onclick = filter;
    search.oninput = filter;
    key.oninput = () => {
      error.textContent = '';
    };
    const addEntry = button('添加条目', () => {
      const name = key.value.trim();
      if (!name || ['__proto__', 'constructor', 'prototype'].includes(name)) {
        error.textContent = '请输入有效的键名';
        return;
      }
      if (items.has(name)) {
        error.textContent = '键名已存在';
        return;
      }
      add(name, text.value);
      key.value = '';
      text.value = '';
      error.textContent = '';
      search.value = '';
      filter();
      grid.children[grid.children.length - 1].scrollIntoView?.({ block: 'nearest' });
    });
    key.onkeydown = text.onkeydown = (event) => {
      if (event.key === 'Enter' && !event.isComposing) {
        event.preventDefault();
        addEntry.onclick();
        key.focus?.();
      }
    };
    actions.append(key, text, addEntry);
    parent.append(actions, error, search, empty, grid);
    return () => {
      if (key.value || text.value) {
        throw Object.assign(new Error('请先点击「添加条目」或清空新键和新值'), { field: key });
      }
      return Object.fromEntries([...items].map(([name, { read }]) => [name, read()]));
    };
  }
  parent.append(grid);
  if (array) {
    const defaults = {
      options: 'ro',
      service: { port: 8080, protocol: 'http' },
      mounts: { type: 'bind', volume_id: '', target: '', options: [] },
      volumes: {
        id: '',
        source: { type: 'directory', storage_domain: '', path: '' },
        access_mode: 'shared',
        create_if_missing: false,
      },
      allow: { cidr: '', protocol: 'tcp', ports: { first: 443, last: 443 } },
      deny: { cidr: '', protocol: 'any' },
    };
    const addTitle =
      {
        volumes: '添加存储卷',
        mounts: '添加挂载',
        options: '添加挂载选项',
        allow: '添加允许规则',
        deny: '添加拒绝规则',
      }[field] || '添加行';
    const more = button(addTitle, () => add(String(sequence++), defaults[field] ?? value[0] ?? ''));
    more.className = 'editor-more';
    parent.append(more);
    return () => [...items.values()].map(({ read }) => read());
  }
  return () => Object.fromEntries([...items].map(([key, { read }]) => [key, read()]));
}
function versionForm(draft, container, selected, creating) {
  const menus = node('div', undefined, { className: 'editor-menu', role: 'group', ariaLabel: '配置分区' });
  const panels = node('div', undefined, { className: 'editor-panels' }),
    sections = new Map();
  function show(key) {
    selected = key;
    for (const [id, { tab, panel }] of sections) {
      tab.ariaPressed = String(id === key);
      panel.hidden = id !== key;
    }
    panels.scrollTop = 0;
    sections.get(key)?.tab.scrollIntoView?.({ block: 'nearest', inline: 'nearest' });
  }
  const groups = configGroups(draft);
  const optional = {
    service: [],
    volumes: [],
    mounts: [],
    env: {},
    lifecycle: newTemplateDraft().lifecycle,
    network: { egress: { allow: [], deny: [] } },
  };
  for (const key of Object.keys(optional)) if (!Object.hasOwn(draft, key)) groups.set(key, undefined);
  for (const [key, field] of groups) {
    const title = key ? configTitles.get(key) || key : '基本信息';
    const tab = button(title, () => show(key)),
      panel = node('div', undefined, { className: 'editor-panel' });
    panel.append(node('h3', title));
    if (key === 'lifecycle')
      panel.append(node('p', '空闲超时为 0 时不自动回收。选择暂停时，空闲超时必须大于 0。'));
    if (key === 'network') {
      panel.className += ' editor-network';
      panel.append(node('p', '端口都留空表示全部端口。指定单个端口时，起始和结束端口填写相同的值。'));
    }
    let read;
    if (field === undefined && ['lifecycle', 'network'].includes(key)) {
      const add = button('添加' + title, () => {
        add.remove();
        read = editValues(optional[key], panel, key);
      });
      add.className = 'editor-more';
      panel.append(add);
    } else {
      read = editValues(field ?? optional[key], panel, key, key, creating);
    }
    menus.append(tab);
    panels.append(panel);
    sections.set(key, {
      tab,
      panel,
      read: () => {
        const result = read?.();
        if (field === undefined && result && Object.keys(result).length === 0) return undefined;
        return result;
      },
    });
  }
  show(sections.has(selected) ? selected : '');
  container.replaceChildren(menus, panels);
  return {
    selected: () => selected,
    read(report) {
      const values = [];
      for (const [key, { read }] of sections) {
        try {
          const field = read();
          if (field === undefined) continue;
          if (key) values.push([key, field]);
          else values.push(...Object.entries(field));
        } catch (error) {
          if (report) {
            show(key);
            error.field?.focus?.();
          }
          throw error;
        }
      }
      return Object.fromEntries(values);
    },
  };
}
function parseVersionDraft(text, name) {
  let draft;
  try {
    draft = JSON.parse(text, (_, value) => {
      if (typeof value === 'number' && !Number.isSafeInteger(value))
        throw new Error('数值必须是安全范围内的整数');
      return value;
    });
  } catch (error) {
    if (error.name !== 'SyntaxError') throw error;
    const location = error.message.match(/line (\d+) column (\d+)/);
    throw new Error(
      'JSON 格式错误' +
        (location ? `，请检查第 ${location[1]} 行第 ${location[2]} 列` : '，请检查引号、逗号和括号'),
    );
  }
  if (!draft || typeof draft !== 'object' || Array.isArray(draft))
    throw new Error('请输入一个模板 JSON 对象');
  if (name != null && draft.name !== name) throw new Error('模板名 name 必须与来源模板一致');
  if (name == null && typeof draft.name !== 'string') throw new Error('请提供字符串格式的模板名 name');
  for (const key of ['version', 'source_version', 'snapshot_preparation', 'prewarm_recipe']) {
    if (Object.hasOwn(draft, key)) throw new Error(`请移除只读字段 ${key}`);
  }
  if (
    Object.hasOwn(draft, 'env') &&
    (!draft.env ||
      typeof draft.env !== 'object' ||
      Array.isArray(draft.env) ||
      Object.values(draft.env).some((v) => typeof v !== 'string'))
  ) {
    throw new Error('env 必须是键值均为字符串的对象');
  }
  const rules = draft.network?.egress;
  for (const action of ['allow', 'deny']) {
    if (!rules || !Object.hasOwn(rules, action)) continue;
    if (
      !Array.isArray(rules[action]) ||
      rules[action].some(
        (rule) =>
          typeof rule?.cidr !== 'string' ||
          !['tcp', 'udp', 'icmp', 'any'].includes(rule.protocol) ||
          (rule.ports != null && (!Number.isInteger(rule.ports.first) || !Number.isInteger(rule.ports.last))),
      )
    ) {
      throw new Error(`请检查 network.egress.${action} 的网段、协议和端口`);
    }
  }
  return draft;
}
function publishEditor(t, name, snapshot) {
  for (const previous of app.querySelectorAll('dialog')) previous.close();
  const { version: source, snapshot_preparation, prewarm_recipe, ...draft } = structuredClone(snapshot);
  draft.auto_prepare_snapshot = snapshot.auto_prepare_snapshot === true;
  const creating = name == null,
    heading = creating ? '创建模板' : '创建新版本';
  const dialog = node('dialog', undefined, { className: 'version-dialog draft-dialog', ariaLabel: heading });
  const header = node('div', undefined, { className: 'version-dialog-header' }),
    footer = node('div', undefined, { className: 'version-dialog-footer' });
  const title = node('div'),
    modes = node('div', undefined, { className: 'editor-modes', role: 'group', ariaLabel: '编辑模式' });
  const fields = node('div', undefined, { className: 'draft-fields' }),
    json = node('div', undefined, { className: 'draft-json' });
  const text = node('textarea', undefined, {
    ariaLabel: '模板 JSON',
    spellcheck: false,
    wrap: 'off',
    autocapitalize: 'off',
    autocomplete: 'off',
  });
  const status = node('div', undefined, { role: 'status' });
  const dismiss = () => dialog.dismiss();
  title.append(
    node('h2', heading),
    node('p', creating ? `租户 ${t} · 发布首个版本` : `模板 ${name}${source ? ` · 基于版本 ${source}` : ''}`),
  );
  let form = versionForm(draft, fields, '', creating),
    isJSON = false;
  const read = (report = true) => (isJSON ? parseVersionDraft(text.value, name) : form.read(report));
  function attempt(action) {
    status.replaceChildren();
    try {
      action();
    } catch (error) {
      status.append(node('p', error.message, { className: 'error' }));
    }
  }
  function selectMode(raw) {
    if (raw !== isJSON) {
      const data = read();
      if (raw) text.value = JSON.stringify(data, null, 2);
      else form = versionForm(data, fields, form.selected(), creating);
    }
    isJSON = raw;
    fields.hidden = raw;
    json.hidden = !raw;
    formButton.ariaPressed = String(!raw);
    jsonButton.ariaPressed = String(raw);
  }
  const formButton = button('表单', () => attempt(() => selectMode(false)));
  const jsonButton = button('JSON', () => attempt(() => selectMode(true)));
  modes.append(formButton, jsonButton);
  header.append(title, modes, button('关闭', dismiss));
  const tools = node('div');
  tools.append(
    node('span', creating ? '填写模板对象，版本号由服务端分配。' : '编辑模板内容，版本号由服务端分配。'),
    button('格式化', () =>
      attempt(() => {
        text.value = JSON.stringify(read(), null, 2);
      }),
    ),
  );
  json.append(tools, text);
  selectMode(false);
  fields.oninput = text.oninput = () => status.replaceChildren();
  fields.onclick = (event) => {
    if (event.target.tagName === 'BUTTON') status.replaceChildren();
  };
  const submit = button(creating ? '创建并发布' : '发布不可变版本', async () => {
    if (submit.disabled) return;
    let template;
    attempt(() => {
      const data = read();
      if (creating) {
        if (
          !data.name?.trim() ||
          data.name.trim() !== data.name ||
          ['.', '..'].includes(data.name) ||
          data.name.includes('/')
        )
          throw new Error('请填写有效的模板名，避免斜杠或首尾空格');
        if (typeof data.image !== 'string' || !data.image.trim()) throw new Error('请填写镜像地址');
        if (typeof data.isolation_runtime !== 'string' || !data.isolation_runtime.trim())
          throw new Error('请填写隔离运行时');
        if (!data.resources?.cpu_millis || !data.resources?.memory_mib)
          throw new Error('请填写 CPU 和内存请求');
      }
      if (data.lifecycle?.idle_action === 'pause' && !(data.lifecycle.idle_timeout_seconds > 0))
        throw new Error('空闲暂停需要大于 0 的空闲超时');
      template = data;
    });
    if (!template) return;
    submit.disabled = true;
    header.inert = fields.inert = json.inert = true;
    cancel.disabled = true;
    status.append(node('span', '正在发布…'));
    try {
      const path = `/tenants/${enc(t)}/templates/${enc(template.name)}`;
      const started = epoch;
      const result = await api(path + '/versions', {
        method: 'POST',
        body: JSON.stringify({ template, source_version: source }),
      });
      if (started !== epoch || !dialog.open) return;
      versionCatalogs.delete(path);
      dialog.close();
      location.hash = `${path}?kind=versions&ref=${enc(result.template.version)}`;
    } catch (error) {
      status.replaceChildren();
      failure(status, error);
    } finally {
      submit.disabled = false;
      header.inert = fields.inert = json.inert = false;
      cancel.disabled = false;
    }
  });
  const cancel = button('取消', dismiss);

  submit.className = 'version-publish';
  footer.append(status, cancel, submit);
  dialog.append(header, fields, json, footer);
  app.append(dialog);
  guardEditor(dialog, submit, fields.querySelector('input:not([readonly]):not([type=hidden])'), () =>
    read(false),
  );
}

export { newTemplateDraft, publishEditor };
