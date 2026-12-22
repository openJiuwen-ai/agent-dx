import { node, button } from './ui.js';
const configTitles = new Map(
  Object.entries({
    resources: '计算资源',
    service: '服务端口',
    lifecycle: '生命周期',
    snapshot_preparation: '快照准备',
    healthcheck: '健康检查',
    readiness_probe: '就绪检查',
    network: '出站网络',
    volumes: '存储卷',
    mounts: '文件挂载',
    env: '环境变量',
    labels: '标签',
    annotations: '注解',
    alias: '别名配置',
    versions: '版本权重',
  }),
);
const fieldTitles = new Map(
  Object.entries({
    name: '模板名',
    image: '镜像',
    init_timeout_seconds: '初始化超时（秒）',
    isolation_runtime: '隔离运行时',
    auto_prepare_snapshot: '启用 Golden',
    prefer_golden_snapshot_source: '优先使用快照源节点',
    cpu_millis: 'CPU 请求（m）',
    cpu_limit_millis: 'CPU 上限（m）',
    memory_mib: '内存请求（MiB）',
    memory_limit_mib: '内存上限（MiB）',
    port: '端口',
    protocol: '协议',
    http_get: 'HTTP 探测',
    path: '路径',
    initial_delay_seconds: '初始延迟（秒）',
    timeout_seconds: '超时（秒）',
    period_seconds: '检查间隔（秒）',
    failure_threshold: '失败阈值',
    idle_action: '空闲动作',
    idle_timeout_seconds: '空闲超时（秒）',
    pause: '暂停',
    retention: '保留策略',
    kind: '类别',
    ttl_seconds: '保留时长（秒）',
    storage: '存储',
    id: '卷 ID',
    volume_id: '关联卷 ID',
    volume_uid: '卷 UID',
    source: '存储来源',
    storage_domain: '存储域',
    access_mode: '访问模式',
    type: '类型',
    target: '挂载路径',
    options: '挂载选项',
    create_if_missing: '不存在时创建',
    create_options: '创建参数',
    mode: '权限',
    host_path: '主机路径',
    egress: '出站规则',
    allow: '允许',
    deny: '拒绝',
    cidr: '目标网段',
    ports: '端口范围',
    first: '起始端口',
    last: '结束端口',
  }),
);
function configGroups(data) {
  const basics = [],
    groups = new Map();
  for (const [key, value] of Object.entries(data)) {
    if (value !== null && typeof value === 'object') groups.set(key, value);
    else basics.push([key, value]);
  }
  const ordered = new Map();
  if (basics.length) ordered.set('', Object.fromEntries(basics));
  for (const key of configTitles.keys()) if (groups.has(key)) ordered.set(key, groups.get(key));
  for (const [key, field] of groups) if (!ordered.has(key)) ordered.set(key, field);
  return ordered;
}
function networkRules(egress, parent, track) {
  const table = node('table', undefined, { className: 'config-rules' }),
    head = node('thead'),
    body = node('tbody'),
    header = node('tr');
  for (const title of ['动作', '目标网段（CIDR）', '协议', '端口']) header.append(node('th', title));
  head.append(header);
  table.append(head, body);
  parent.append(table);
  for (const action of ['allow', 'deny']) {
    for (const { cidr, protocol, ports } of egress[action] || []) {
      const row = node('tr'),
        label = fieldTitles.get(action);
      const range = !ports
        ? protocol === 'icmp'
          ? '—'
          : '全部'
        : ports.first === ports.last
          ? ports.first
          : `${ports.first}–${ports.last}`;
      row.append(
        node('td', label, { className: 'rule-' + action }),
        node('td', cidr),
        node('td', protocol.toUpperCase()),
        node('td', String(range)),
      );
      body.append(row);
      track(row, `${action} ${label} cidr 目标网段 protocol 协议 ports first last 端口`);
    }
  }
  if (!body.children.length) {
    const row = node('tr');
    row.append(node('td', '未配置出站规则', { colSpan: 4 }));
    body.append(row);
    track(row, 'allow deny 允许 拒绝');
  }
}
function storageRecords(volumes, mounts, parent, track) {
  const byVolume = new Map(volumes.map((volume) => [volume.id, []])),
    unlinked = [];
  for (const mount of mounts) (byVolume.get(mount.volume_id) ?? unlinked).push(mount);
  function record(title, volume, attached) {
    const box = node('div', undefined, { className: 'config-record' });
    const keywords = [title];
    box.append(node('strong', title));
    function fields(value) {
      const list = node('dl');
      function visit(obj, prefix = '') {
        for (const [key, field] of Object.entries(obj)) {
          if (field === undefined) continue;
          const label = fieldTitles.get(key) || key;
          keywords.push(key, label);
          if (field && typeof field === 'object' && !Array.isArray(field)) {
            visit(field, label);
            continue;
          }
          const text = Array.isArray(field)
            ? field.join(' · ') || '无'
            : typeof field === 'boolean'
              ? field
                ? '是'
                : '否'
              : String(field);
          const row = node('div', undefined, {
            className: 'config-field' + (text.length > 32 ? ' is-wide' : ''),
          });
          row.append(node('dt', prefix ? prefix + ' · ' + label : label, { title: key }), node('dd', text));
          list.append(row);
        }
      }
      visit(value);
      box.append(list);
    }
    if (volume) {
      const { id, ...details } = volume;
      keywords.push('id', '卷 ID');
      const { source, create_options, ...settings } = details;
      fields({ source, ...settings, create_options });
      if (!attached.length) box.append(node('small', '此版本未挂载'));
    }
    for (const [index, mount] of attached.entries()) {
      keywords.push('mounts', '文件挂载');
      if (volume) {
        const { volume_id, ...details } = mount;
        keywords.push('volume_id', '关联卷');
        box.append(node('small', attached.length === 1 ? '挂载点' : `挂载点 ${index + 1}`));
        fields(details);
      } else fields(mount);
    }
    parent.append(box);
    track(box, keywords.join(' '));
  }
  for (const volume of volumes) record('卷 ID · ' + volume.id, volume, byVolume.get(volume.id));
  unlinked.forEach((mount, i) => record('文件挂载 ' + (i + 1), null, [mount]));
}
function readonlyConfiguration(value, parent) {
  const area = node('div', undefined, { className: 'readonly-configuration' });
  const toolbar = node('div', undefined, { className: 'config-toolbar' });
  const search = node('input', undefined, {
    type: 'search',
    ariaLabel: '查找配置项',
    placeholder: '查找配置项，如 cpu、端口…',
  });
  const empty = node('p', '未找到匹配的配置项', { className: 'template-empty', hidden: true });
  const cards = [];
  const { template, ...rest } = value;
  const groups = configGroups(template || rest);
  if (template && Object.keys(rest).length) groups.set('其他信息', rest);
  const volumes = groups.get('volumes') || [],
    mounts = groups.get('mounts') || [];
  if (volumes.length) groups.delete('mounts');
  else if (mounts.length) groups.delete('volumes');
  for (const [key, field] of groups) {
    let title = key ? configTitles.get(key) || key : template ? '基本信息' : '配置概览';
    const storage = key === 'volumes' || key === 'mounts';
    if (key === 'volumes' && mounts.length) title = '存储卷与挂载';
    const rules = key === 'network' && field.egress;
    const card = node('details', undefined, { className: 'config-card', open: true });
    const heading = node('summary'),
      rows = [];
    const track = (row, name) => rows.push({ row, name: name.toLowerCase() });
    const body = node('div', undefined, { className: 'config-content' });
    if (storage && (volumes.length || mounts.length)) {
      storageRecords(volumes, mounts, body, track);
    } else if (rules) {
      networkRules(rules, body, track);
    } else {
      const list = node('dl', undefined, { className: key === 'env' ? 'config-variables' : 'config-grid' });
      function visit(name, raw) {
        if (raw && typeof raw === 'object' && Object.keys(raw).length) {
          for (const [child, item] of Object.entries(raw)) visit(name ? name + '.' + child : child, item);
          return;
        }
        const label = name || key;
        const row = node('div', undefined, { className: 'config-field' });
        const text = raw == null ? '未设置' : typeof raw === 'string' ? raw : JSON.stringify(raw);
        if (key !== 'env' && (label.length > 24 || text.length > 30)) row.className += ' is-wide';
        row.append(node('dt', label), node('dd', text === '' ? '（空字符串）' : text));
        list.append(row);
        track(row, label);
      }
      if (key === 'service' && field.length) {
        for (const [index, service] of field.entries()) {
          const row = node('div', undefined, { className: 'config-field' });
          row.append(
            node('dt', '服务 ' + (index + 1)),
            node('dd', [service.protocol?.toUpperCase(), service.port].filter((v) => v != null).join(' · ')),
          );
          list.append(row);
          track(row, 'protocol port 协议 端口');
        }
      } else if (!Object.keys(field).length) {
        const message = node('div', '未配置', { className: 'local-empty' });
        body.append(message);
        track(message, key);
      } else visit('', field);
      if (list.children.length) body.append(list);
    }
    if (key === 'env') title += ` · ${Object.keys(field).length} 个变量`;
    card.open = rows.length <= 6;
    card.setAttribute?.(
      'data-layout',
      !key ? 'overview' : storage || rules || key === 'env' || !card.open ? 'extended' : 'compact',
    );
    heading.append(node('strong', title));
    card.append(heading, body);
    area.append(card);
    cards.push({
      card,
      rows,
      key: (title + ' ' + key + (rules ? ' egress' : '')).toLowerCase(),
      open: card.open,
    });
  }
  let filtering = false;
  search.oninput = () => {
    const term = search.value.trim().toLowerCase();
    for (const item of cards) {
      if (!filtering) item.open = item.card.open;
      const groupMatch = item.key.includes(term);
      for (const { row, name } of item.rows) row.hidden = !groupMatch && !name.includes(term);
      item.card.hidden = item.rows.every(({ row }) => row.hidden);
      item.card.open = term ? !item.card.hidden : item.open;
    }
    filtering = !!term;
    empty.hidden = cards.some(({ card }) => !card.hidden);
    syncToggle();
  };
  const toggle = button('展开全部', () => {
    const open = cards.some(({ card }) => !card.hidden && !card.open);
    for (const { card } of cards) if (!card.hidden) card.open = open;
    toggle.textContent = open ? '收起分组' : '展开全部';
  });
  const syncToggle = () => {
    toggle.textContent = cards.some(({ card }) => !card.hidden && !card.open) ? '展开全部' : '收起分组';
  };
  for (const { card } of cards) card.ontoggle = syncToggle;
  syncToggle();
  toolbar.append(search, toggle);
  parent.append(toolbar, area, empty);
}

export { configGroups, configTitles, fieldTitles, readonlyConfiguration };
