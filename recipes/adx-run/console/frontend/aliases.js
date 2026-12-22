import { app, enc, node, button, guardEditor, failure, newestFirst, validBindingId } from './ui.js';
import { api, epoch } from './api.js';
const aliasMeta = '\\.^$|?*+()[]{}';
function decodeAliasPattern(pattern) {
  if (!pattern.startsWith('^') || !pattern.endsWith('$')) throw new Error('无法读取优先规则');
  const body = pattern.slice(1, -1),
    group = body.startsWith('('),
    prefix = body.endsWith('.*');
  const source = group ? body.slice(1, -1) : prefix ? body.slice(0, -2) : body;
  let value = '';
  for (let i = 0; i < source.length; i++) {
    const c = source[i];
    if (c === '\\' && aliasMeta.includes(source[i + 1])) value += source[++i];
    else if (group && c === '|') value += '\n';
    else if (aliasMeta.includes(c)) throw new Error('无法读取优先规则');
    else value += c;
  }
  const decoded = { kind: prefix ? 'prefix' : 'ids', value };
  if (encodeAliasPattern(decoded) !== pattern) throw new Error('无法无损读取优先规则');
  return decoded;
}
function encodeAliasPattern({ kind, value }) {
  const ids = value.split('\n');
  if (!ids.every(validBindingId)) throw new Error('ID 或前缀不能为空、包含控制字符或超过 512 字节');
  if (kind === 'prefix' && ids.length !== 1) throw new Error('一条前缀规则只能填写一个前缀');
  if (new Set(ids).size !== ids.length) throw new Error('同一条规则内的 ID 不能重复');
  const literals = ids.map((id) =>
    Array.from(id, (ch) => (aliasMeta.includes(ch) ? '\\' + ch : ch)).join(''),
  );
  const text =
    kind === 'prefix'
      ? literals[0] + '.*'
      : literals.length > 1
        ? '(' + literals.join('|') + ')'
        : literals[0];
  const pattern = '^' + text + '$';
  if (new TextEncoder().encode(pattern).length > 4096) throw new Error('规则过长，请拆分为多条规则');
  return pattern;
}
function aliasRuleEditor(parent, initial, versions) {
  const section = node('div', undefined, { className: 'alias-policy' }),
    head = node('div', undefined, { className: 'alias-panel-heading' });
  const list = node('div', undefined, { className: 'alias-policy-list' }),
    rules = [];
  const add = button('添加规则', () => insert());
  const empty = node('p', '暂无规则，全部按权重分配。', { className: 'alias-policy-empty' });
  head.append(node('h3', '优先规则'), add);
  section.append(
    head,
    node('p', '从上到下匹配 Binding ID，首条命中即生效。未命中时按版本权重分配。'),
    list,
    empty,
  );
  parent.append(section);
  function refreshVersions() {
    const options = versions();
    for (const { target } of rules) {
      const value = target.value;
      target.replaceChildren(
        node('option', '请选择版本', { value: '' }),
        ...options.map((v) => node('option', 'v' + v, { value: v })),
      );
      target.value = options.includes(value) ? value : '';
    }
  }
  function render() {
    list.replaceChildren(
      ...rules.map(({ card, title, up, down }, i) => {
        title.textContent = `规则 ${i + 1}`;
        up.disabled = i === 0;
        down.disabled = i === rules.length - 1;
        return card;
      }),
    );
    add.disabled = rules.length >= 100;
    empty.hidden = rules.length > 0;
    if (!rules.length && initial.length) empty.textContent = '保存后将清空优先规则，全部按权重分配。';
  }
  function insert(rule) {
    const draft = rule ? decodeAliasPattern(rule.pattern) : { kind: 'ids', value: '' };
    const card = node('div', undefined, { className: 'alias-policy-card' });
    const toolbar = node('div', undefined, { className: 'alias-policy-tools' }),
      title = node('strong');
    function move(offset) {
      const index = rules.indexOf(record),
        next = index + offset;
      if (next < 0 || next >= rules.length) return;
      rules.splice(index, 1);
      rules.splice(next, 0, record);
      render();
      const moved = offset < 0 ? up : down;
      (moved.disabled ? (offset < 0 ? down : up) : moved).focus?.();
    }
    const up = button('上移', () => move(-1)),
      down = button('下移', () => move(1));
    const remove = button('删除规则', () => {
      rules.splice(rules.indexOf(record), 1);
      render();
    });
    toolbar.append(title, up, down, remove);
    const kind = node('select', undefined, { name: 'rule_kind' });
    kind.append(node('option', '指定 ID', { value: 'ids' }), node('option', 'ID 前缀', { value: 'prefix' }));
    kind.value = draft.kind;
    const value = node('textarea', undefined, { name: 'rule_value', value: draft.value, spellcheck: false });
    const target = node('select', undefined, { name: 'rule_version' });
    const record = { card, title, up, down, kind, value, target };
    const fields = node('div', undefined, { className: 'alias-policy-fields' }),
      caption = node('span');
    kind.onchange = () => {
      const prefix = kind.value === 'prefix';
      caption.textContent = prefix ? 'Binding ID 前缀' : 'Binding ID · 每行一个';
      value.placeholder = prefix ? '例如 team-' : '例如 user-001';
      value.rows = prefix ? 1 : 2;
    };
    kind.onchange();
    for (const [name, control] of [
      ['匹配方式', kind],
      [caption, value],
      ['目标版本', target],
    ]) {
      const label = node('label');
      label.append(name, control);
      fields.append(label);
    }
    card.append(toolbar, fields);
    rules.push(record);
    if (!rule) {
      refreshVersions();
      target.value = versions()[0] || '';
      render();
      value.focus?.();
    }
  }
  initial.forEach(insert);
  refreshVersions();
  initial.forEach((rule, i) => {
    rules[i].target.value = rule.version;
  });
  render();
  function read() {
    let idCount = 0;
    return rules.map(({ kind, value, target }, index) => {
      try {
        if (!versions().includes(target.value)) throw new Error('请从版本权重列表中选择目标版本');
        const pattern = encodeAliasPattern({ kind: kind.value, value: value.value });
        if (kind.value === 'ids') idCount += value.value.split('\n').length;
        if (idCount > 2048) throw new Error('所有规则合计最多指定 2048 个 ID');
        return { pattern, version: target.value };
      } catch (error) {
        throw new Error(`规则 ${index + 1} · ${error.message}`);
      }
    });
  }
  const draft = () => rules.map(({ kind, value, target }) => [kind.value, value.value, target.value]);
  return { refreshVersions, read, draft };
}
function aliasRules(parent, config) {
  if (!config.rules?.length) return;
  const section = node('div', undefined, { className: 'alias-rules' });
  section.append(
    node('strong', 'Binding 优先规则'),
    node('p', '按顺序匹配 Binding ID，命中第一条后直接使用指定版本。只有未命中的 Binding 才按权重分配。'),
  );
  const list = node('div', undefined, { className: 'alias-rule-list' });
  config.rules.forEach((rule, i) => {
    const item = node('div', undefined, { className: 'alias-rule' });
    item.append(node('strong', `规则 ${i + 1} → v${rule.version}`), node('code', rule.pattern));
    list.append(item);
  });
  section.append(list);
  parent.append(section);
}
function aliasEditor(t, name, snapshot, available = [], saved) {
  for (const previous of app.querySelectorAll('dialog')) previous.close();
  const title = snapshot ? '编辑别名' : '创建别名',
    dialog = node('dialog', undefined, { className: 'version-dialog alias-dialog', ariaLabel: title }),
    header = node('div', undefined, { className: 'version-dialog-header' }),
    area = node('div', undefined, { className: 'version-dialog-body' }),
    footer = node('div', undefined, { className: 'version-dialog-footer' }),
    status = node('div', undefined, { role: 'status' });
  const dismiss = () => dialog.dismiss();
  header.append(node('h2', title), button('关闭', dismiss));
  const config = snapshot?.config || {
      alias: '',
      seed: crypto.randomUUID(),
      versions: [{ version: available[0] || '1', weight: 100 }],
    },
    alias = node('input', undefined, { value: config.alias, placeholder: '别名', readOnly: !!snapshot }),
    label = node('label', '别名'),
    identity = node('div', undefined, { className: 'alias-identity' });
  label.append(alias);
  identity.append(label);
  area.append(
    node('p', `模板 ${name} · revision ${snapshot?.revision || '新建'}`, {
      className: 'workspace-description',
    }),
    identity,
    node('p', `seed: ${config.seed}`, { className: 'muted alias-seed' }),
  );
  const entries = [],
    rows = node('div', undefined, { className: 'alias-rows' });
  const rulesHost = node('div'),
    weightHead = node('div', undefined, { className: 'alias-panel-heading' });
  const versions = () => [...new Set(entries.map((row) => row.version.value.trim()).filter(Boolean))];
  const options = [...new Set([...available, ...config.versions.map((v) => v.version)])].sort(newestFirst);
  function totalWeight() {
    let total = 0;
    for (const { weight } of entries) {
      const n = Number(weight.value);
      if (!weight.value.trim() || !Number.isSafeInteger(n) || n < 0) return 0;
      total += n;
    }
    return Number.isSafeInteger(total) ? total : 0;
  }
  function percentages() {
    const total = totalWeight();
    for (const { weight, share } of entries) {
      const n = Number(weight.value);
      share.textContent = total ? `${n} / ${total} · ${Number(((100 * n) / total).toFixed(2))}%` : '权重无效';
    }
  }
  const add = (entry) => {
    const row = node('div', undefined, { className: 'alias-weight-row' });
    const version = node('select', undefined, { ariaLabel: '权重版本' });
    version.append(
      node('option', '选择版本', { value: '' }),
      ...options.map((v) => node('option', 'v' + v, { value: v })),
    );
    version.value = entry.version;
    const weight = node('input', undefined, { value: String(entry.weight), type: 'number', min: 0, step: 1 });
    const versionLabel = node('label', '版本'),
      weightLabel = node('label', '权重');
    versionLabel.append(version);
    weightLabel.append(weight);
    const share = node('output', undefined, { ariaLabel: '未命中规则的权重占比' });
    const record = { version, weight, share };
    entries.push(record);
    weight.oninput = percentages;
    version.onchange = version.oninput = () => policy.refreshVersions();
    const remove = button('移除', () => {
      entries.splice(entries.indexOf(record), 1);
      row.remove();
      policy.refreshVersions();
      percentages();
    });
    row.append(versionLabel, weightLabel, share, remove);
    rows.append(row);
    percentages();
  };
  config.versions.forEach(add);
  const policy = aliasRuleEditor(rulesHost, config.rules || [], versions);
  weightHead.append(
    node('h3', '版本权重'),
    button('增加版本', () => add({ version: '', weight: 0 })),
  );
  area.append(
    rulesHost,
    weightHead,
    node('p', '在这里添加可选的目标版本。权重为 0 的版本仍可用于优先规则。', {
      className: 'workspace-description',
    }),
    rows,
  );
  const submit = button('保存别名', async () => {
    if (submit.disabled) return;
    submit.disabled = true;
    status.replaceChildren();
    try {
      const versions = entries.map((row) => ({
        version: row.version.value.trim(),
        weight: Number(row.weight.value),
      }));
      if (!alias.value.trim()) throw new Error('请输入别名');
      if (
        versions.some((v) => !v.version) ||
        new Set(versions.map((v) => v.version)).size !== versions.length
      )
        throw new Error('请填写版本号，版本不能重复');
      if (!totalWeight()) throw new Error('权重须为非负整数，至少一个版本的权重大于 0');
      const rules = policy.read();
      status.textContent = '正在保存…';
      const aliasName = alias.value.trim(),
        target = enc(aliasName);
      const started = epoch;
      const updated = await api(`/tenants/${enc(t)}/templates/${enc(name)}/aliases/${target}`, {
        method: 'PUT',
        body: JSON.stringify({
          seed: config.seed,
          expected_revision: snapshot?.revision || null,
          versions,
          rules,
        }),
      });
      if (started !== epoch || !dialog.open) return;
      if (saved) {
        await saved(aliasName, updated?.alias);
        dialog.close();
        return;
      }
      const destination = `/tenants/${enc(t)}/templates/${enc(name)}?kind=aliases&ref=${target}&tab=aliases`;
      if (started === epoch) location.hash = destination;
      dialog.close();
    } catch (error) {
      status.replaceChildren();
      failure(status, error);
    } finally {
      submit.disabled = false;
    }
  });
  submit.className = 'version-publish';
  footer.append(status, button('取消', dismiss), submit);
  dialog.append(header, area, footer);
  app.append(dialog);
  guardEditor(dialog, submit, snapshot ? rows.querySelector('select') : alias, () => ({
    alias: alias.value,
    versions: entries.map(({ version, weight }) => [version.value, weight.value]),
    rules: policy.draft(),
  }));
}

export { aliasEditor, aliasRules };
