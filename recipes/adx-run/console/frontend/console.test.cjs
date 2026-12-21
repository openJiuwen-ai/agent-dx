const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = () =>
  [
    'ui',
    'terminal',
    'api',
    'configuration',
    'editor',
    'aliases',
    'files',
    'bindings',
    'catalog',
    'workspace',
    'console',
  ]
    .map((name) =>
      fs
        .readFileSync(__dirname + '/' + name + '.js', 'utf8')
        .replace(/^import [^;]+;\s*|^export \{[^;]+;\s*/gm, ''),
    )
    .join('\n');
test('terminal layout rules do not target the xterm internal terminal class', () => {
  const css = fs.readFileSync(__dirname + '/console.css', 'utf8');
  assert.doesNotMatch(css, /\.terminal(?=[\s{,:])/);
  assert.match(css, /\.terminal-output/);
});
class Element {
  showModal() {
    this.open = true;
  }
  close() {
    this.open = false;
    this.onclose?.();
  }
  constructor(tag) {
    this.tagName = tag;
    this.children = [];
    this.textContent = '';
  }
  append(...children) {
    for (const child of children) {
      if (child instanceof Element) child.parent = this;
      this.children.push(child);
    }
  }
  replaceChildren(...children) {
    this.children = [];
    this.append(...children);
  }
  remove() {
    if (this.parent) this.parent.children = this.parent.children.filter((child) => child !== this);
  }
  querySelectorAll(tag) {
    return descendants(this).filter((child) => child.tagName === tag);
  }
  querySelector(tag) {
    return this.querySelectorAll(tag)[0];
  }
}
function descendants(parent) {
  return parent.children.flatMap((child) => (child instanceof Element ? [child, ...descendants(child)] : []));
}
function harness(fetch) {
  const nodes = new Map();
  const context = vm.createContext({
    Node: Element,
    URLSearchParams,
    AbortController,
    structuredClone,
    TextEncoder,
    setTimeout() {
      return 1;
    },
    clearTimeout() {},
    crypto: { randomUUID: () => 'seed-1' },
    location: { hash: '#/login' },
    history: { replaceState() {} },
    window: { addEventListener() {} },
    navigator: {},
    fetch,
    document: {
      querySelector(id) {
        if (!nodes.has(id)) nodes.set(id, new Element('div'));
        return nodes.get(id);
      },
      createElement(tag) {
        return new Element(tag);
      },
      createTextNode(text) {
        return text;
      },
    },
  });
  vm.runInContext(source(), context);
  const app = nodes.get('#app');
  const byText = (text) => descendants(app).find((n) => n.textContent === text);
  const click = (text) => {
    const button = app.querySelectorAll('button').find((n) => n.textContent === text);
    assert.ok(button, 'Missing button: ' + text);
    return button.onclick();
  };
  return { context, app, byText, click, run: (code) => vm.runInContext(code, context) };
}
const response = (value) => ({ ok: true, status: 200, json: async () => value });
const errorResponse = (status, kind, message) => ({
  ok: false,
  status,
  json: async () => ({ error: { kind, message } }),
});
test('readonly configuration shows scalar fields before nested groups without reordering arrays', () => {
  const h = harness();
  h.app.replaceChildren();
  h.run(
    "readonlyConfiguration({template:{resources:{cpu:1},image:'img',mounts:[{target:'/first'},{target:'/second'}],init_timeout_seconds:30,version:'3',name:'demo'}},app)",
  );
  const fields = descendants(h.app);
  assert.deepEqual(
    fields.filter((n) => n.tagName === 'dt').map((n) => n.textContent),
    ['image', 'init_timeout_seconds', 'version', 'name', 'cpu', '挂载路径', '挂载路径'],
  );
  assert.deepEqual(
    fields.filter((n) => n.tagName === 'dd').map((n) => n.textContent),
    ['img', '30', '3', 'demo', '1', '/first', '/second'],
  );
});
test('binding file refresh reloads the mount and replaces the file list', async () => {
  let loads = 0;
  const h = harness(async (path) => {
    if (path.includes('/files/mounts?'))
      return response({
        mounts: [{ mount_id: `mount-${++loads}`, target: '/data', availability: 'available' }],
      });
    if (path.includes('/files?'))
      return response({
        entries: [{ name: path.includes('mount-2') ? 'new.txt' : 'old.txt', kind: 'file' }],
      });
    if (path.includes('/environment/')) return response({ environment: { status: 'running' } });
    return response({ binding: { generation: 'g', current: { version: '1', environment_id: 'env' } } });
  });
  await h.run("bindingModal('sample','demo','aliases','production','id')");
  assert.equal(loads, 0);
  await h.click('加载文件');
  assert.equal(loads, 1);
  const refresh = descendants(h.app).find((n) => n.tagName === 'button' && n.textContent === '刷新');
  assert.ok(refresh);
  await refresh.onclick();
  assert.ok(descendants(h.app).some((n) => n.children.includes('new.txt')));
  assert.ok(!descendants(h.app).some((n) => n.children.includes('old.txt')));
});
test('configuration displays typed values as read-only text without editing actions', () => {
  const h = harness();
  h.app.replaceChildren();
  h.run("readonlyConfiguration({name:'demo',env:{KEY:'masked'},resources:{cpu:1000},enabled:true},app)");
  const all = descendants(h.app);
  assert.deepEqual(
    all.filter((n) => n.tagName === 'dd').map((n) => n.textContent),
    ['demo', 'true', '1000', 'masked'],
  );
  assert.deepEqual(
    all.filter((n) => n.tagName === 'input').map((n) => n.type),
    ['search'],
  );
  assert.deepEqual(
    all.filter((n) => n.tagName === 'button').map((n) => n.textContent),
    ['收起分组'],
  );
});
test('binding modal loads secondary only after selection', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response(
      path.includes('/environment/')
        ? { environment: { status: 'running' } }
        : path.includes('/files/mounts')
          ? { mounts: [] }
          : {
              binding: {
                scope: { binding_id: 'id', template: 'demo' },
                generation: 'g',
                phase: 'active',
                current: { version: '3', environment_id: 'current-id' },
                secondary: { environment: { version: '2', environment_id: 'secondary-id' } },
              },
            },
    );
  });
  await h.run("bindingModal('sample','demo','aliases','prod','id')");
  const all = descendants(h.app);
  assert.ok(all.some((n) => n.className === 'binding-summary-grid'));
  assert.ok(!calls.some((p) => p.includes('/secondary')));
  const next = all.find((n) => n.tagName === 'button' && n.textContent === '次要环境');
  await next.onclick();
  assert.equal(
    calls.filter((p) => p.includes('/secondary?expected_generation=g&environment_id=secondary-id')).length,
    1,
  );
  assert.ok(h.byText('运行中'));
  assert.ok(!all.some((n) => n.textContent === 'secondary'));
  assert.ok(
    !descendants(all.find((n) => n.className === 'binding-summary-grid')).some((n) => n.tagName === 'table'),
  );
});
test('binding query submits explicit reference independently of workspace version', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response(
      path.includes('/versions?')
        ? { versions: [{ version: '3' }] }
        : path.includes('/bindings?')
          ? { bindings: [], total: 0 }
          : { modules: {}, template: { name: 'demo', version: '3' } },
    );
  });
  await h.run("template('sample','demo',new URLSearchParams('kind=versions&ref=3&tab=bindings'))");
  const all = descendants(h.app),
    kind = all.find((n) => n.name === 'ref_kind'),
    ref = all.find((n) => n.name === 'ref');
  assert.equal(kind.value, 'versions');
  assert.equal(ref.value, '3');
  let updated;
  h.context.history.replaceState = (_, title, url) => {
    updated = url;
  };
  kind.value = 'aliases';
  ref.value = 'production';
  all.find((n) => n.name === 'binding_id').value = ' user ';
  const form = all.find((n) => n.className === 'tenant-filters binding-reference-filters');
  await form.onsubmit({ preventDefault() {} });
  const q = new URLSearchParams(updated.split('?')[1]);
  assert.equal(q.get('binding_ref_kind'), 'aliases');
  assert.equal(q.get('binding_ref'), 'production');
  assert.equal(q.get('binding_id'), ' user ');
  assert.equal(new URLSearchParams(calls.at(-1).split('?')[1]).get('binding_id'), ' user ');
  assert.equal(q.get('ref'), '3');
});
test('binding drawer shows the summary without destructive controls', async () => {
  const h = harness(async () =>
    response({ binding: { scope: { binding_id: 'id' }, generation: 'g', phase: 'active' } }),
  );
  await h.run("bindingModal('sample','demo','aliases','prod','id')");
  const dialog = h.app.querySelector('dialog');
  assert.ok(dialog.open);
  assert.ok(descendants(dialog).some((n) => n.textContent === 'Binding 摘要'));
  assert.ok(!descendants(dialog).some((n) => n.textContent === '危险操作'));
});
test('binding lists show both environment identities without fetching status for either reference kind', async () => {
  for (const kind of ['versions', 'aliases']) {
    const requests = [];
    const h = harness(async (path) => {
      requests.push(path);
      if (path.includes('/bindings?'))
        return response({
          bindings: [
            {
              scope: { binding_id: 'user' },
              generation: '7',
              phase: 'active',
              current: { version: '3', environment_id: 'env-a' },
              secondary: { environment: { version: '2', environment_id: 'env-b' }, intent: 'replace' },
            },
          ],
          total: 1,
        });
      if (path.includes('/versions?')) return response({ versions: [{ version: '3' }], total: 1 });
      if (path.includes('/aliases?'))
        return response({ aliases: [{ config: { alias: 'alias1' } }], total: 1 });
      return response({ modules: {}, template: {}, alias: { config: { versions: [] } } });
    });
    await h.run(
      `template('sample','digitalmate',new URLSearchParams('kind=${kind}&ref=${kind === 'versions' ? '3' : 'alias1'}&tab=bindings'))`,
    );
    await new Promise((resolve) => setImmediate(resolve));
    const text = descendants(h.app).map((n) => n.textContent);
    for (const value of [
      'Binding',
      '阶段',
      '当前环境 current',
      '次要环境 secondary',
      'generation · 7',
      '有效',
      'env-a',
      'env-b',
      'replace',
    ])
      assert.ok(text.includes(value), value);
    assert.equal(requests.filter((p) => p.includes('/environment/')).length, 0);
    assert.ok(!text.includes('查询中'));
  }
});
test('drawer never applies an observation to a replaced environment in the list', async () => {
  const h = harness(async (path) => {
    if (path.includes('/bindings?'))
      return response({
        bindings: [
          {
            scope: { binding_id: 'id' },
            generation: 'g',
            phase: 'active',
            current: { version: '1', environment_id: 'old' },
          },
        ],
        total: 1,
      });
    if (path.includes('/environment/')) {
      assert.match(path, /expected_generation=g&environment_id=old/);
      return errorResponse(409, 'environment_context_conflict', '绑定已变化，请刷新');
    }
    if (path.includes('/files/')) return response({ mounts: [] });
    return response({ versions: [{ version: '1' }], template: { name: 'app', version: '1' } });
  });
  await h.run("template('t','app',new URLSearchParams('ref=1&tab=bindings'))");
  await h.click('查看详情');
  assert.ok(h.byText('绑定已变化，请刷新'));
});
test('template directory displays resource summaries and falls back to the known version', async () => {
  const h = harness(async (path) =>
    response(
      path.includes('/templates?')
        ? {
            templates: [
              {
                name: 'jiuwen',
                latest_version: '1',
                configuration_summary: { cpu_millis: 1000, memory_mib: 512, service_count: 2 },
              },
              { name: 'broken', latest_version: '3', configuration_summary: null },
            ],
            total: 2,
            next_page_token: null,
          }
        : { modules: {} },
    ),
  );
  await h.run("templates('sample')");
  const all = descendants(h.app);
  assert.ok(all.some((n) => n.tagName === 'th' && n.textContent === '最新版本 / 资源'));
  assert.ok(all.some((n) => n.textContent === 'jiuwen:1 · CPU 1000m · 内存 512 MiB · 服务 2 个'));
  assert.ok(all.some((n) => n.textContent === 'v3'));
  assert.equal(
    all.find((n) => n.tagName === 'a' && n.textContent === 'jiuwen').href,
    '#/tenants/sample/templates/jiuwen?kind=versions&ref=1',
  );
});
test('version detail alias tab opens alias management with direct detail links', async () => {
  const h = harness(async (path) => {
    if (path.includes('/aliases?'))
      return response({ aliases: [{ config: { alias: 'alias1' } }], total: 1, next_page_token: null });
    if (path.includes('/versions?'))
      return response({ versions: [{ version: '3' }], total: 1, next_page_token: null });
    if (path.endsWith('/aliases/alias1'))
      return response({ alias: { config: { alias: 'alias1', versions: [] }, revision: 'r1' } });
    if (path.includes('/bindings?')) return response({ bindings: [], total: 0, next_page_token: null });
    return response({ modules: {}, template: { name: 'digitalmate', version: '3' } });
  });
  await h.run("template('sample','digitalmate',new URLSearchParams('kind=versions&ref=3'))");
  await h.click('别名');
  const target = descendants(h.app).find((n) => n.tagName === 'a' && n.textContent === '当前选择');
  assert.equal(
    target.href,
    '#/tenants/sample/templates/digitalmate?kind=aliases&ref=alias1&tab=aliases&version_ref=3',
  );
});
test('alias panel defaults to first alias while preserving selected version and binding context', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response(
      path.includes('/versions?')
        ? { versions: [{ version: '3' }] }
        : path.includes('/aliases?')
          ? {
              aliases: [
                {
                  config: {
                    alias: 'prod',
                    versions: [
                      { version: '1', weight: 80 },
                      { version: '2', weight: 20 },
                    ],
                  },
                  revision: 'r1',
                },
                { config: { alias: 'stable', versions: [] }, revision: 'r2' },
              ],
              total: 2,
            }
          : path.endsWith('/aliases/prod')
            ? {
                alias: {
                  config: {
                    alias: 'prod',
                    seed: 'seed',
                    versions: [
                      { version: '1', weight: 80 },
                      { version: '2', weight: 20 },
                    ],
                  },
                  revision: 'r1',
                },
              }
            : path.includes('/bindings?')
              ? { bindings: [], total: 0 }
              : { modules: {}, template: { name: 'demo', version: '3' } },
    );
  });
  await h.run("template('sample','demo',new URLSearchParams('kind=versions&ref=3&tab=aliases'))");
  const all = descendants(h.app);
  assert.ok(all.some((n) => n.textContent === '当前别名 · prod'));
  assert.ok(all.some((n) => n.tagName === 'h1' && n.textContent === 'demo · 3'));
  assert.ok(all.some((n) => n.textContent === 'v1 · 权重 80'));
  assert.ok(all.some((n) => n.textContent === 'v2 · 权重 20'));
  assert.ok(all.some((n) => n.className === 'tenant-filters alias-filters'));
  const details = all.find((n) => n.className === 'alias-detail-card');
  assert.ok(details);
  assert.equal(descendants(details).filter((n) => n.tagName === 'table').length, 0);
  await all.find((n) => n.textContent === '查看别名 AgentBinding').onclick();
  assert.equal(descendants(h.app).find((n) => n.name === 'ref').value, 'prod');
  assert.equal(descendants(h.app).find((n) => n.ariaLabel === '选中的版本').value, '3');
  assert.ok(
    calls.some((p) => p.includes('/bindings?') && p.includes('ref_kind=aliases') && p.includes('ref=prod')),
  );
  assert.ok(!calls.some((p) => p.endsWith('/versions/1')));
});
test('alias entry selects the first catalog alias and shows its binding and configuration', async () => {
  const calls = [],
    replacements = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.includes('/aliases?'))
      return response({
        aliases: [
          { config: { alias: 'alias1', versions: [] }, revision: 'r1' },
          { config: { alias: 'stable' } },
        ],
        total: 2,
        next_page_token: null,
      });
    if (path.endsWith('/aliases/alias1'))
      return response({ alias: { config: { alias: 'alias1', versions: [] } } });
    if (path.includes('/bindings?')) return response({ bindings: [], total: 0, next_page_token: null });
    return response({ modules: {} });
  });
  h.context.history = { replaceState: (_state, _title, url) => replacements.push(url) };
  await h.run("template('sample','demo',new URLSearchParams('kind=aliases'))");
  assert.deepEqual(replacements, ['#/tenants/sample/templates/demo?kind=aliases&ref=alias1']);
  assert.ok(
    h.app
      .querySelectorAll('a')
      .some((link) => new URLSearchParams(link.href.split('?')[1]).get('ref') === 'alias1'),
  );
  assert.ok(calls.some((path) => path.endsWith('/aliases/alias1')));
  await h.click('查看别名 AgentBinding');
  assert.ok(calls.some((path) => path.includes('/bindings?') && path.includes('ref=alias1')));
  assert.ok(h.byText('当前选择'));
  await h.click('配置');
  assert.ok(h.byText('别名配置'));
});
test('empty alias catalog retains creation without selecting an alias', async () => {
  const h = harness(async (path) =>
    response(path.includes('/aliases?') ? { aliases: [], total: 0, next_page_token: null } : { modules: {} }),
  );
  await h.run("template('sample','demo',new URLSearchParams('kind=aliases'))");
  assert.ok(h.byText('创建别名'));
  assert.ok(!h.byText('引用下 Binding'));
});
test('template entry selects the published latest version rather than the first catalog item', async () => {
  const calls = [],
    replacements = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.endsWith('/templates/demo')) return response({ template: { name: 'demo', version: '12' } });
    if (path.includes('/versions?'))
      return response({ versions: [{ version: '1' }, { version: '12' }], total: 2, next_page_token: null });
    if (path.includes('/bindings?')) return response({ bindings: [], total: 0, next_page_token: null });
    return response({ modules: {}, template: { name: 'demo', version: '12' } });
  });
  h.context.history = { replaceState: (_state, _title, url) => replacements.push(url) };
  await h.run("template('sample','demo',new URLSearchParams('kind=versions'))");
  assert.deepEqual(replacements, ['#/tenants/sample/templates/demo?kind=versions&ref=12']);
  await h.click('AgentBinding');
  assert.ok(calls.some((path) => path.includes('/bindings?') && path.includes('ref=12')));
  assert.ok(!h.byText('Key / Value 配置'));
  assert.ok(!calls.some((path) => path.endsWith('/versions/1')));
});
test('explicit template version is preserved without querying the default latest version', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.includes('/versions?'))
      return response({ versions: [{ version: '1' }], total: 1, next_page_token: null });
    if (path.includes('/bindings?')) return response({ bindings: [], total: 0, next_page_token: null });
    return response({ modules: {}, template: { name: 'demo', version: '1' } });
  });
  await h.run("template('sample','demo',new URLSearchParams('kind=versions&ref=1'))");
  assert.ok(!calls.some((path) => path.endsWith('/templates/demo')));
  assert.ok(calls.some((path) => path.endsWith('/versions/1')));
});
test('version workspace defaults to configuration and offers all paginated versions', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.endsWith('/templates/demo'))
      return response({
        template: {
          name: 'demo',
          version: '12',
          auto_prepare_snapshot: true,
          snapshot_preparation: { status: 'pending' },
        },
      });
    if (path.includes('/versions?'))
      return response(
        path.includes('page_token=next')
          ? { versions: [{ version: '12' }], next_page_token: null }
          : { versions: [{ version: '1' }], next_page_token: 'next' },
      );
    if (path.includes('/aliases?')) return response({ aliases: [], total: 0 });
    if (path.includes('/bindings?')) return response({ bindings: [], total: 0 });
    return response({ modules: {} });
  });
  await h.run("template('sample','demo',new URLSearchParams())");
  const all = descendants(h.app),
    select = all.find((n) => n.tagName === 'select' && n.ariaLabel === '选中的版本');
  assert.ok(select);
  assert.equal(select.value, '12');
  assert.deepEqual(
    select.children.map((n) => n.value),
    ['12', '1'],
  );
  assert.ok(all.some((n) => n.tagName === 'h1' && n.textContent === 'demo · 12'));
  assert.ok(all.some((n) => n.textContent === '版本概览'));
  assert.ok(!all.some((n) => n.role === 'switch'));
  assert.ok(all.some((n) => n.textContent === '准备中'));
  const overview = all.find((n) => n.className === 'version-overview-grid');
  assert.equal(overview.children[0].textContent, '模板名');
  assert.equal(overview.children[1].textContent, 'demo');
  assert.equal(overview.children.length, 4);
  const panels = all.filter((n) => n.role === 'tabpanel');
  const tabs = all.find((n) => n.role === 'tablist').children;
  assert.deepEqual(
    tabs.map((n) => n.role),
    ['tab', 'tab', 'tab'],
  );
  assert.deepEqual(
    tabs.map((n) => n.tabIndex),
    [0, -1, -1],
  );
  assert.deepEqual(
    tabs.map((n) => n.ariaSelected),
    ['true', 'false', 'false'],
  );
  let focus;
  tabs.forEach((tab) => {
    tab.focus = () => {
      focus = tab;
    };
  });
  tabs[0].onkeydown({ key: 'ArrowLeft', preventDefault() {} });
  assert.equal(focus, tabs[2]);
  assert.equal(tabs[0].ariaSelected, 'true');
  assert.deepEqual(
    panels.map((n) => n.hidden),
    [false, true, true],
  );
  assert.equal(calls.filter((p) => p.includes('/bindings?')).length, 0);
  const bindingTab = all.find((n) => n.tagName === 'button' && n.textContent === 'AgentBinding');
  await bindingTab.onclick();
  assert.deepEqual(
    tabs.map((n) => n.tabIndex),
    [-1, -1, 0],
  );
  assert.equal(tabs[2].ariaSelected, 'true');
  assert.deepEqual(
    panels.map((n) => n.hidden),
    [true, true, false],
  );
  assert.ok(calls.some((p) => p.includes('ref=12')));
  select.value = '1';
  select.onchange();
  assert.equal(h.context.location.hash, '/tenants/sample/templates/demo?kind=versions&ref=1&tab=bindings');
});
test('version switch clears binding filters and golden status never implies readiness', async () => {
  for (const [enabled, status, label] of [
    [false, undefined, null],
    [true, 'ready', '已就绪'],
    [true, 'failed', '准备失败'],
  ]) {
    const h = harness(async (path) =>
      response(
        path.includes('/versions?')
          ? { versions: [{ version: '3' }, { version: '2' }] }
          : path.includes('/aliases?')
            ? { aliases: [], total: 0 }
            : path.includes('/bindings?')
              ? { bindings: [], total: 0 }
              : {
                  modules: {},
                  template: {
                    name: 'demo',
                    version: '3',
                    auto_prepare_snapshot: enabled,
                    snapshot_preparation: status ? { status } : undefined,
                  },
                },
      ),
    );
    await h.run(
      "template('sample','demo',new URLSearchParams('kind=versions&ref=3&tab=bindings&binding_id=old&binding_page_token=stale'))",
    );
    const all = descendants(h.app);
    assert.ok(all.some((n) => n.textContent === (enabled ? '已开启' : '未开启')));
    if (label) assert.ok(all.some((n) => n.textContent === label));
    const select = all.find((n) => n.ariaLabel === '选中的版本');
    select.value = '2';
    select.onchange();
    assert.equal(h.context.location.hash, '/tenants/sample/templates/demo?kind=versions&ref=2&tab=bindings');
  }
});
test('version workspace surfaces empty catalogs and failed version pagination separately', async () => {
  const empty = harness(async () => response({ modules: {}, versions: [] }));
  await empty.run("template('sample','demo',new URLSearchParams('kind=versions&version=none'))");
  assert.ok(descendants(empty.app).some((n) => n.textContent === '暂无版本'));
  const broken = harness(async (path) =>
    path.includes('/versions?')
      ? errorResponse(503, 'unavailable', '版本查询失败')
      : response({ modules: {}, template: { name: 'demo', version: '3' } }),
  );
  await broken.run("template('sample','demo',new URLSearchParams())");
  assert.ok(descendants(broken.app).some((n) => n.textContent === '重试版本目录'));
  assert.ok(descendants(broken.app).some((n) => n.className === 'config-card'));
});
test('legacy version filter selects its version without reporting an empty catalog', async () => {
  const h = harness(async (path) =>
    response(
      path.includes('/versions?')
        ? { versions: [{ version: '2' }] }
        : { modules: {}, template: { name: 'demo', version: '2' } },
    ),
  );
  await h.run("template('sample','demo',new URLSearchParams('kind=versions&version=2'))");
  assert.ok(descendants(h.app).some((n) => n.tagName === 'h1' && n.textContent === 'demo · 2'));
  assert.ok(!h.byText('暂无版本'));
});
test('alias filters preserve selected workspace version', async () => {
  const h = harness(async (path) =>
    response(
      path.includes('/versions?')
        ? { versions: [{ version: '3' }] }
        : path.includes('/aliases?')
          ? { aliases: [], total: 0 }
          : path.endsWith('/aliases/prod')
            ? { alias: { config: { alias: 'prod', versions: [{ version: '1', weight: 100 }] } } }
            : { modules: {}, template: { name: 'demo', version: '3' } },
    ),
  );
  await h.run("template('sample','demo',new URLSearchParams('kind=aliases&ref=prod&version_ref=3'))");
  const form = descendants(h.app).find(
    (n) => n.tagName === 'form' && descendants(n).some((i) => i.name === 'alias'),
  );
  form.querySelector('input').value = 'prod';
  await form.onsubmit({ preventDefault() {} });
  assert.equal(new URLSearchParams(h.context.location.hash.split('?')[1]).get('version_ref'), '3');
});
test('repeated configuration activation shares an in-flight alias target load', async () => {
  const releases = [];
  let targetCalls = 0;
  const h = harness((path) => {
    if (path.endsWith('/versions/2')) {
      targetCalls++;
      return new Promise((resolve) => {
        releases.push(() => resolve(response({ template: { version: '2' } })));
      });
    }
    return Promise.resolve(
      response(
        path.includes('/versions?')
          ? { versions: [{ version: '1' }, { version: '2' }] }
          : path.includes('/aliases?')
            ? { aliases: [], total: 0 }
            : path.endsWith('/aliases/prod')
              ? { alias: { config: { alias: 'prod', versions: [{ version: '1' }, { version: '2' }] } } }
              : { modules: {}, template: { version: '1' } },
      ),
    );
  });
  await h.run("template('sample','demo',new URLSearchParams('kind=aliases&ref=prod'))");
  const tab = descendants(h.app).find((n) => n.tagName === 'button' && n.textContent === '配置');
  const first = tab.onclick();
  await new Promise((resolve) => setImmediate(resolve));
  const second = tab.onclick();
  await new Promise((resolve) => setImmediate(resolve));
  releases.forEach((release) => release());
  await Promise.all([first, second]);
  assert.equal(targetCalls, 1);
  assert.equal(descendants(h.app).filter((n) => n.textContent === '目标版本 2').length, 1);
});
test('binding deletion confirms identity, submits the displayed generation and returns to the template', async () => {
  const requests = [];
  const h = harness(async (path, options) => {
    if (options.method === 'DELETE') {
      requests.push(JSON.parse(options.body));
      return response({ status: 'deleted' });
    }
    return response({
      binding: {
        scope: { tenant: 'sample', template: 'digitalmate', binding_id: 'demo-v2' },
        generation: '7',
      },
    });
  });
  h.context.location.hash = '#/tenants/sample/bindings/digitalmate/versions/3/demo-v2';
  await h.run("binding('sample','digitalmate','versions','3','demo-v2')");
  await h.click('强制删除');
  const entry = descendants(h.app).find((n) => n.ariaLabel === '确认 Binding ID');
  const remove = h.byText('确认强制删除');
  assert.equal(remove.disabled, true);
  entry.value = 'wrong';
  entry.oninput();
  assert.equal(remove.disabled, true);
  assert.deepEqual(requests, []);
  entry.value = 'demo-v2';
  entry.oninput();
  assert.equal(remove.disabled, false);
  await remove.onclick();
  assert.deepEqual(requests, [{ expected_generation: '7' }]);
  assert.equal(h.context.location.hash, '/tenants/sample/templates/digitalmate?kind=versions&ref=3');
});
test('both administrator roles have workspace navigation while tenant directory stays platform only', async () => {
  for (const role of ['tenant_admin', 'platform_admin']) {
    const h = harness(async () =>
      response({ role, subject_id: 'admin', landing_path: '/tenants/sample/templates' }),
    );
    h.context.location.hash = '#/tenants/sample/templates';
    await h.run('templates=async()=>{};route()');
    assert.equal(h.context.document.querySelector('#nav').hidden, false);
    assert.equal(
      descendants(h.context.document.querySelector('#nav')).some((n) => n.href === '#/tenants'),
      role === 'platform_admin',
    );
  }
});
test('binding detail keeps failed environment lookups retryable without enabling the terminal', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.includes('/environment/')) return errorResponse(503, 'upstream_unavailable', '查询失败');
    if (path.includes('/files/mounts')) return response({ mounts: [] });
    return response({
      binding: {
        scope: {
          tenant: 'sample',
          template: 'digitalmate',
          template_ref: { kind: 'version', name: '2' },
          binding_id: 'demo-v2',
        },
        phase: 'active',
        generation: '7',
        current: { environment_id: 'env-current', version: '2' },
      },
    });
  });
  h.app.replaceChildren();
  await h.run("binding('sample','digitalmate','versions','2','demo-v2')");
  assert.deepEqual(
    descendants(h.app)
      .filter((n) => n.tagName === 'h2')
      .map((n) => n.textContent),
    ['Binding 摘要', '环境', '文件（只读）', '危险操作'],
  );
  assert.equal(h.app.querySelector('h1').textContent, 'demo-v2');
  const cards = descendants(h.app).filter((n) => n.className === 'binding-env-card');
  assert.equal(cards.length, 1);
  assert.ok(descendants(cards[0]).some((n) => n.textContent === '未知'));
  assert.ok(descendants(cards[0]).find((n) => n.textContent === '连接终端').disabled);
  const before = calls.length;
  await descendants(cards[0])
    .find((n) => n.textContent === '重新查询')
    .onclick();
  assert.equal(calls.length, before + 1);
});
test('alias editing replaces the create dialog and closes directly after reverting a weight', () => {
  const h = harness();
  h.app.replaceChildren();
  h.run("aliasEditor('t','app')");
  let dialogs = descendants(h.app).filter((n) => n.tagName === 'dialog');
  assert.equal(dialogs.length, 1);
  assert.equal(dialogs[0].open, true);
  assert.ok(descendants(dialogs[0]).some((n) => n.textContent === '创建别名'));
  h.run(
    "aliasEditor('t','app',{revision:'r1',config:{alias:'stable',seed:'seed',versions:[{version:'1',weight:100}]}})",
  );
  dialogs = descendants(h.app).filter((n) => n.tagName === 'dialog');
  assert.equal(dialogs.length, 1);
  assert.equal(descendants(dialogs[0]).find((n) => n.placeholder === '别名').readOnly, true);
  const weight = descendants(dialogs[0]).find((n) => n.type === 'number');
  const original = weight.value;
  weight.value = '70';
  weight.oninput();
  weight.value = original;
  weight.oninput();
  descendants(dialogs[0])
    .find((n) => n.textContent === '取消')
    .onclick();
  assert.equal(descendants(h.app).filter((n) => n.tagName === 'dialog').length, 0);
});
test('version editor uses one dialog and closes directly after JSON formatting', () => {
  const h = harness();
  h.app.replaceChildren();
  h.run("publishEditor('t','app',{name:'app',version:'1',image:'old'})");
  let dialogs = descendants(h.app).filter((n) => n.tagName === 'dialog');
  assert.equal(dialogs.length, 1);
  assert.equal(dialogs[0].open, true);
  h.run("publishEditor('t','app',{name:'app',version:'1',image:'old'})");
  dialogs = descendants(h.app).filter((n) => n.tagName === 'dialog');
  assert.equal(dialogs.length, 1);
  descendants(dialogs[0])
    .find((n) => n.textContent === 'JSON')
    .onclick();
  const text = descendants(dialogs[0]).find((n) => n.ariaLabel === '模板 JSON');
  text.value = JSON.stringify(JSON.parse(text.value));
  descendants(dialogs[0])
    .find((n) => n.textContent === '取消')
    .onclick();
  assert.equal(descendants(h.app).filter((n) => n.tagName === 'dialog').length, 0);
});
test('template detail identifies the tenant and template in the browser tab and workspace heading', async () => {
  const h = harness(async () => response({ versions: [{ version: '1' }], total: 1, next_page_token: null }));
  h.app.replaceChildren();
  await h.run("template('sample','digitalmate',new URLSearchParams())");
  assert.equal(h.run('document.title'), '/sample/模板digitalmate');
  assert.ok(h.app.className.includes('tenant-page'));
  assert.ok(descendants(h.app).some((n) => n.tagName === 'h1' && n.textContent === 'digitalmate'));
  assert.ok(
    descendants(h.app).some((n) => n.href === '#/tenants/sample/templates' && n.textContent.includes('返回')),
  );
});
test('template workspace shows tenant context and supports filtering and empty state', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response(
      path.includes('/templates?')
        ? { templates: [], total: 0, next_page_token: null }
        : { tenant: { display_name: 'Example Team' }, modules: { agent: true } },
    );
  });
  h.app.replaceChildren();
  await h.run("templates('example')");
  assert.ok(h.app.className.includes('tenant-page'));
  assert.ok(h.byText('模板工作空间'));
  assert.ok(h.byText('当前没有匹配的模板'));
  const input = descendants(h.app).find((n) => n.name === 'name');
  input.value = 'orbit';
  await descendants(h.app)
    .find((n) => n.tagName === 'form')
    .onsubmit({ preventDefault() {} });
  assert.ok(calls.at(-1).includes('name=orbit'));
});
test('unknown and malformed routes replace history according to authentication', async () => {
  for (const hash of [
    '#???',
    '##/tenants/sample/templates',
    '#/wrong',
    '#/tenants/sample/templates/app/extra',
    '#/tenants/%ZZ/users',
    '#/tenants/t/bindings/a%2Fb/versions/3/user',
    '#/tenants/t/bindings/a/versions/3/%20',
    '#/tenants/t/bindings/a/versions/3/%7F',
    '#/tenants/t/bindings/a/versions/3/' + '中'.repeat(171),
  ])
    for (const loggedIn of [true, false]) {
      const h = harness(async () =>
        loggedIn
          ? response({
              role: 'tenant_admin',
              subject_id: 'sample',
              landing_path: '#/tenants/sample/templates',
            })
          : errorResponse(401, 'unauthorized'),
      );
      h.context.location.hash = hash;
      let replaced;
      h.context.location.replace = (value) => {
        replaced = value;
      };
      await h.run('route()');
      assert.equal(replaced, loggedIn ? '#/tenants/sample/templates' : '#/login');
    }
});
test('platform unknown route uses the server hash landing path without duplicating the hash', async () => {
  const h = harness(async () =>
    response({ role: 'platform_admin', subject_id: 'admin', landing_path: '#/tenants' }),
  );
  h.context.location.hash = '#???';
  let replaced;
  h.context.location.replace = (value) => {
    replaced = value;
  };
  await h.run('route()');
  assert.equal(replaced, '#/tenants');
});
test('tenant directory filters and resets with styled workspace entries', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response({
      tenants: [{ tenant_id: 't1', display_name: 'Workspace One' }],
      total: 1,
      next_page_token: null,
    });
  });
  h.app.replaceChildren();
  await h.run('tenants()');
  assert.equal(h.app.className, 'tenant-page');
  const all = () => descendants(h.app),
    form = all().find((n) => n.tagName === 'form');
  assert.ok(all().some((n) => n.textContent === '租户工作空间'));
  assert.deepEqual(
    all()
      .filter((n) => n.tagName === 'th')
      .map((n) => n.textContent),
    ['租户 ID', '租户名称', '操作'],
  );
  assert.ok(all().some((n) => n.href?.split('?')[0] === '#/tenants/t1/templates'));
  all().find((n) => n.name === 'name').value = 'One';
  await form.onsubmit({ preventDefault() {} });
  assert.ok(calls.at(-1).includes('name=One'));
  await all()
    .find((n) => n.textContent === '重置')
    .onclick();
  assert.equal(calls.at(-1), '/api/console/v1/tenants?');
});
test('reference pages paginate server filters and restore binding return context', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    const url = new URL(path, 'https://console');
    if (url.pathname.endsWith('/versions'))
      return response({
        versions: [{ version: url.searchParams.has('page_token') ? '1' : '2' }],
        total: 2,
        next_page_token: url.searchParams.has('page_token') ? null : 'cursor-2',
      });
    if (url.pathname.endsWith('/aliases')) return response({ aliases: [], total: 0, next_page_token: null });
    if (url.pathname.endsWith('/environment/current'))
      return response({ environment: { status: 'running' } });
    if (url.pathname.endsWith('/bindings'))
      return response({
        bindings: [
          {
            scope: { binding_id: 'full-id' },
            generation: '7',
            current: { environment_id: 'env', version: '2' },
          },
        ],
        total: 1,
        next_page_token: null,
      });
    return response({ template: { name: 'app', version: '2', image: 'image' } });
  });
  await h.run(
    "template('t','app',new URLSearchParams('kind=versions&ref=2&version=2&page_size=1&tab=bindings'))",
  );
  assert.deepEqual(
    descendants(h.app)
      .find((n) => n.ariaLabel === '选中的版本')
      .children.map((n) => n.value),
    ['2', '1'],
  );
  assert.ok(calls.some((path) => path.includes('/versions?') && path.includes('page_token=cursor-2')));
  const detail = descendants(h.app).find((n) => n.tagName === 'button' && n.textContent === '查看详情');
  assert.ok(detail);
  const hash = h.context.location.hash;
  await detail.onclick();
  assert.equal(h.context.location.hash, hash);
  assert.ok(descendants(h.app).some((n) => n.tagName === 'dialog' && n.open));
  assert.ok(
    calls.some((path) =>
      path.endsWith(
        '/bindings/app/versions/2/full-id/environment/current?expected_generation=7&environment_id=env',
      ),
    ),
  );
});
test('configuration editor can add and remove array rows and dictionary entries', () => {
  const h = harness();
  h.context.parent = new Element('section');
  h.run("globalThis.read=editValues({env:{OLD:'x'},service:[]},parent)");
  const all = () => descendants(h.context.parent);
  const add = all().find((n) => n.tagName === 'button' && n.textContent === '添加条目');
  assert.ok(add, 'dictionary add action');
  const key = all().find((n) => n.placeholder === '新键');
  const value = all().find((n) => n.placeholder === '新值');
  key.value = 'NEW';
  value.value = 'y';
  add.onclick();
  assert.equal(h.context.read().env.NEW, 'y');
  const row = all().find((n) => n.tagName === 'button' && n.textContent === '添加行');
  assert.ok(row, 'array add action');
  row.onclick();
  assert.equal(h.context.read().service.length, 1);
  const remove = all().find((n) => n.tagName === 'button' && n.ariaLabel === '删除 OLD');
  remove.onclick();
  assert.equal('OLD' in h.context.read().env, false);
});
test('alias save carries original revision and seed while preserving multiple weights', async () => {
  let submitted;
  const h = harness(async (path, options) => {
    submitted = JSON.parse(options.body);
    return response({});
  });
  h.run(
    "aliasEditor('t','app',{revision:'r1',config:{alias:'stable',seed:'immutable',versions:[{version:'1',weight:25},{version:'2',weight:75}]}})",
  );
  const all = descendants(h.app);
  assert.equal(all.find((n) => n.tagName === 'input' && n.value === 'stable').readOnly, true);
  await all.find((n) => n.tagName === 'button' && n.textContent === '保存别名').onclick();
  assert.equal(submitted.expected_revision, 'r1');
  assert.equal(submitted.seed, 'immutable');
  assert.deepEqual(submitted.versions, [
    { version: '1', weight: 25 },
    { version: '2', weight: 75 },
  ]);
});
test('workspace shows overview before configuration and creation is based on selected version', async () => {
  const h = harness(async (path) =>
    response(
      path.includes('/bindings?')
        ? { bindings: [], total: 0 }
        : path.includes('/versions?')
          ? { versions: [{ version: '1' }], total: 1 }
          : { template: { name: 'app', version: '1' } },
    ),
  );
  await h.run("template('t','app',new URLSearchParams('kind=versions&ref=1'))");
  const titles = descendants(h.app)
    .filter((n) => n.tagName === 'h2')
    .map((n) => n.textContent);
  assert.equal(titles.at(-1), '版本概览');
  assert.ok(descendants(h.app).some((n) => n.tagName === 'dd' && n.textContent === 'app'));
  await h.click('根据本版本创建');
  assert.ok(h.byText('模板 app · 基于版本 1'));
  assert.ok(!h.byText('创建别名'));
});
test('Golden is read-only until editing a new version', async () => {
  const requests = [];
  const template = {
    name: 'app',
    version: '3',
    image: `app@sha256:${'a'.repeat(64)}`,
  };
  const h = harness(async (path, options) => {
    if (options.method === 'POST') {
      requests.push(JSON.parse(options.body));
      return response({ template: { ...template, version: '4' } });
    }
    return response(path.includes('/versions?') ? { versions: [{ version: '3' }], total: 1 } : { template });
  });
  await h.run("template('t','app',new URLSearchParams('kind=versions&ref=3'))");
  const overview = descendants(h.app).find((n) => n.className === 'version-overview-grid');
  assert.ok(descendants(overview).some((n) => n.textContent === '未开启'));
  assert.ok(!descendants(overview).some((n) => n.role === 'switch'));
  h.click('根据本版本创建');
  const dialog = descendants(h.app).find((n) => n.tagName === 'dialog' && n.open);
  assert.ok(dialog);
  assert.deepEqual(requests, []);
  const toggle = descendants(dialog).find((n) => n.type === 'checkbox');
  assert.equal(toggle.checked, false);
  toggle.checked = true;
  await descendants(dialog)
    .find((n) => n.textContent === '发布不可变版本')
    .onclick();
  const { version, ...draft } = template;
  assert.deepEqual(requests, [
    { template: { ...draft, auto_prepare_snapshot: true }, source_version: version },
  ]);
});
test('Golden shows snapshot preparation only when enabled', async () => {
  for (const [enabled, preparation, expected] of [
    [false, undefined, null],
    [true, { status: 'ready' }, '已就绪'],
    [true, { status: 'failed', reason: 'snapshot unavailable' }, '准备失败'],
    [true, undefined, '未提供'],
  ]) {
    const template = {
      name: 'app',
      version: '3',
      auto_prepare_snapshot: enabled,
      snapshot_preparation: preparation,
    };
    const h = harness(async (path) =>
      response(path.includes('/versions?') ? { versions: [{ version: '3' }], total: 1 } : { template }),
    );
    await h.run("template('t','app',new URLSearchParams('kind=versions&ref=3'))");
    const overview = descendants(h.app).find((n) => n.className === 'tenant-panel version-overview');
    const golden = descendants(overview).find((n) => n.className === 'version-overview-grid').children[3];
    assert.equal(
      descendants(golden).some((n) => n.textContent === '已开启'),
      enabled,
    );
    if (enabled) assert.ok(descendants(golden).some((n) => n.textContent === expected));
    if (preparation?.reason) assert.ok(descendants(golden).some((n) => n.textContent === preparation.reason));
    assert.ok(!descendants(overview).some((n) => n.textContent === '准备状态'));
  }
});
test('version configuration displays snapshot preparation even when the API omits it', async () => {
  for (const preparation of [undefined, { status: 'failed', reason: 'snapshot unavailable' }]) {
    const template = { name: 'app', version: '3' };
    if (preparation) template.snapshot_preparation = preparation;
    const h = harness(async (path) =>
      response(path.includes('/versions?') ? { versions: [{ version: '3' }], total: 1 } : { template }),
    );
    await h.run("template('t','app',new URLSearchParams('kind=versions&ref=3&tab=config'))");
    const panel = descendants(h.app).find((n) => n.role === 'tabpanel' && n.ariaLabel === '配置');
    const all = descendants(panel);
    if (preparation) {
      const card = all.find((n) => n.tagName === 'strong' && n.textContent === '快照准备').parent.parent;
      assert.deepEqual(
        descendants(card)
          .filter((n) => n.tagName === 'dd')
          .map((n) => n.textContent),
        ['failed', 'snapshot unavailable'],
      );
    } else {
      const label = all.find((n) => n.tagName === 'dt' && n.textContent === 'snapshot_preparation');
      assert.equal(label.parent.querySelector('dd').textContent, '未提供');
    }
  }
});
test('binding back navigation restores only same tenant template workspace', async () => {
  const h = harness(async () => response({ binding: { scope: { tenant: 't' }, generation: '7' } }));
  h.context.location.hash =
    '#/tenants/t/bindings/app/versions/1/id?return=' +
    encodeURIComponent('/tenants/t/templates/app?kind=versions&ref=1&binding_id=id');
  await h.run("binding('t','app','versions','1','id')");
  const back = descendants(h.app).find((n) => n.tagName === 'a' && n.textContent === '返回模板详情');
  assert.ok(back);
  assert.equal(back.href, '#/tenants/t/templates/app?kind=versions&ref=1&binding_id=id');
});
test('alias name filter is translated to gateway name query and keeps literal characters', async () => {
  let requested;
  const h = harness(async (path) => {
    requested = path;
    return response({ aliases: [], total: 0 });
  });
  await h.run("api('/tenants/t/templates/app/aliases?alias=prod%25_&page_size=1')");
  const query = new URL(requested, 'https://console').searchParams;
  assert.equal(query.get('name'), 'prod%_');
  assert.equal(query.has('alias'), false);
});
test('previous page reuses exact original filters without next cursor', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response({
      templates: [],
      total: 2,
      next_page_token: path.includes('page_token') ? null : 'next',
    });
  });
  h.context.parent = new Element('section');
  await h.run(
    "list(parent,'/tenants/t/templates','templates',[],()=>[],new URLSearchParams('name=app&page_size=1'))",
  );
  await descendants(h.context.parent)
    .find((n) => n.textContent === '下一页')
    .onclick();
  await descendants(h.context.parent)
    .find((n) => n.textContent === '上一页')
    .onclick();
  assert.equal(calls[0], calls[2]);
});
test('same-page newer filter replaces older delayed results', async () => {
  const pending = [];
  const h = harness((path) => new Promise((resolve) => pending.push({ path, resolve })));
  h.context.parent = new Element('section');
  const old = h.run(
    "list(parent,'/tenants/t/templates','templates',['模板'],v=>[v.name],new URLSearchParams('name=old'))",
  );
  const fresh = h.run(
    "list(parent,'/tenants/t/templates','templates',['模板'],v=>[v.name],new URLSearchParams('name=new'))",
  );
  pending[1].resolve(response({ templates: [{ name: 'new-result' }], total: 1 }));
  await fresh;
  pending[0].resolve(response({ templates: [{ name: 'old-result' }], total: 1 }));
  await old;
  const text = JSON.stringify(h.context.parent, (key, value) => (key === 'parent' ? undefined : value));
  assert.ok(text.includes('new-result'));
  assert.equal(text.includes('old-result'), false);
});
test('binding second-page detail return contains current binding cursor', async () => {
  const h = harness(async (path) =>
    response({
      bindings: [{ scope: { binding_id: 'id' } }],
      total: 2,
      next_page_token: path.includes('page_token') ? null : 'b2',
    }),
  );
  h.context.parent = new Element('section');
  await h.run(
    "list(parent,'/tenants/t/bindings','bindings',['ID'],v=>[link('详情','/tenants/t/bindings/app/versions/1/id?return='+enc('/tenants/t/templates/app?kind=versions&ref=1'))],new URLSearchParams('template=app&ref_kind=versions&ref=1'))",
  );
  await descendants(h.context.parent)
    .find((n) => n.textContent === '下一页')
    .onclick();
  const anchor = descendants(h.context.parent).find((n) => n.tagName === 'a');
  const back = new URLSearchParams(anchor.href.split('?')[1]).get('return');
  assert.equal(new URLSearchParams(back.split('?')[1]).get('binding_page_token'), 'b2');
});
test('late response from previous route cannot resolve into current view', async () => {
  let respond;
  const h = harness(
    () =>
      new Promise((resolve) => {
        respond = resolve;
      }),
  );
  const pending = h.run("api('/tenants/old')");
  h.run('epoch++');
  respond(response({ private: 'old-tenant' }));
  await assert.rejects(pending, { name: 'AbortError' });
});
test('typed configuration editor retains boolean and numeric values', () => {
  const h = harness();
  const read = h.run("editValues({image:'old',resources:{cpu:2},enabled:true},app)");
  const inputs = h.app.querySelectorAll('input');
  inputs.find((n) => n.type === 'number').value = '4';
  inputs.find((n) => n.type === 'checkbox').checked = false;
  const result = read();
  assert.equal(result.resources.cpu, 4);
  assert.equal(result.enabled, false);
  assert.equal(result.image, 'old');
});
test('session expiry clears sensitive content and closes terminal', () => {
  const h = terminalHarness();
  h.open();
  let expiry;
  h.context.setTimeout = (callback) => {
    expiry = callback;
    return 1;
  };
  h.run(
    "app.append(node('input',undefined,{value:'sensitive'}));setSession({expires_at:Math.floor(Date.now()/1000)+1})",
  );
  expiry();
  assert.equal(h.displays[0].disposed, true);
  assert.equal(h.sockets[0].readyState, 3);
  assert.ok(h.app.querySelector('form'));
  assert.ok(!h.app.querySelectorAll('input').some((n) => n.value === 'sensitive'));
  assert.ok(h.byText('登录已过期，请重新登录。'));
  assert.equal(h.context.location.hash, '/login');
});
test('invalid login preserves form and account with a helpful message on same hash', async () => {
  const h = harness(async () => errorResponse(401, 'invalid_credentials', 'invalid credentials'));
  const form = descendants(h.app).find((n) => n.tagName === 'form');
  const inputs = descendants(form).filter((n) => n.tagName === 'input');
  inputs[0].value = 'operator';
  inputs[1].value = 'wrong';
  await form.onsubmit({ preventDefault() {} });
  assert.ok(descendants(h.app).includes(form));
  assert.equal(inputs[0].value, 'operator');
  assert.equal(inputs[1].value, '');
  assert.ok(descendants(h.app).some((n) => n.textContent.includes('账号或管理凭据不正确')));
  assert.equal(descendants(form).find((n) => n.type === 'submit').disabled, false);
});
test('logout immediately renders login and success notice even on unchanged hash', async () => {
  const h = harness(async () => ({ ok: true, status: 204 }));
  await h.run("document.querySelector('#logout').onclick()");
  assert.ok(descendants(h.app).some((n) => n.tagName === 'form'));
  assert.ok(h.byText('已安全退出，请重新登录。'));
});
test('login prevents duplicate submissions and recovers from network failure', async () => {
  let reject,
    calls = 0;
  const h = harness(() => {
    calls++;
    return new Promise((_, fail) => {
      reject = fail;
    });
  });
  const form = descendants(h.app).find((n) => n.tagName === 'form'),
    submit = descendants(form).find((n) => n.type === 'submit');
  for (const input of descendants(form).filter((n) => n.tagName === 'input')) input.value = 'test';
  const pending = form.onsubmit({ preventDefault() {} });
  assert.equal(submit.disabled, true);
  await form.onsubmit({ preventDefault() {} });
  assert.equal(calls, 1);
  reject(new TypeError('network unavailable'));
  await pending;
  assert.equal(submit.disabled, false);
  assert.ok(descendants(h.app).some((n) => n.textContent.includes('请检查网络')));
});
function terminalHarness() {
  const h = harness(),
    sockets = [],
    displays = [];
  h.context.Terminal = class {
    constructor() {
      displays.push(this);
      this.output = '';
      this.cols = 80;
      this.rows = 24;
    }
    open() {}
    loadAddon() {}
    onData(fn) {
      this.input = fn;
    }
    onResize(fn) {
      this.resize = fn;
    }
    write(data) {
      this.output += data;
    }
    dispose() {
      this.disposed = true;
    }
    focus() {}
  };
  h.context.FitAddon = class {
    fit() {
      displays.at(-1).fits = (displays.at(-1).fits || 0) + 1;
    }
  };
  h.context.WebSocket = class {
    constructor(url) {
      this.url = url;
      this.readyState = 1;
      this.sent = [];
      sockets.push(this);
    }
    send(value) {
      this.sent.push(JSON.parse(value));
    }
    close() {
      this.readyState = 3;
      this.onclose?.({ code: 1000 });
    }
  };
  h.context.parent = new Element('div');
  h.context.location.protocol = 'https:';
  h.context.location.host = 'localhost:28443';
  return {
    ...h,
    sockets,
    displays,
    open: () => h.run("openTerminal(parent,'/terminal/current?expected_generation=7&environment_id=env-a')"),
  };
}
test('terminal repeated connect keeps one panel and close removes it', () => {
  const h = terminalHarness();
  h.open();
  h.open();
  assert.equal(h.sockets.length, 1);
  assert.equal(descendants(h.context.parent).filter((n) => n.className === 'terminal-output').length, 1);
  descendants(h.context.parent)
    .find((n) => n.textContent === '关闭终端')
    .onclick();
  assert.equal(h.context.parent.children.length, 0);
  assert.equal(h.displays[0].disposed, true);
});
test('terminal reports connection failure and resize sends dimensions even when unchanged', () => {
  const h = terminalHarness();
  h.open();
  const ws = h.sockets[0];
  ws.onmessage({ data: JSON.stringify({ type: 'ready' }) });
  ws.onmessage({ data: JSON.stringify({ type: 'output', data: 'shell prompt' }) });
  assert.match(h.displays[0].output, /shell prompt/);
  const before = ws.sent.length;
  descendants(h.context.parent)
    .find((n) => n.textContent === '适配终端尺寸')
    .onclick();
  assert.equal(ws.sent.length, before + 1);
  assert.equal(ws.sent.at(-1).type, 'resize');
  ws.onerror();
  assert.ok(descendants(h.context.parent).some((n) => n.textContent.includes('连接失败')));
  h.open();
  assert.equal(descendants(h.context.parent).filter((n) => n.className === 'terminal-output').length, 1);
  assert.equal(h.sockets.length, 2);
  ws.onclose({ code: 1006 });
  assert.equal(h.displays[1].disposed, undefined);
});
test('terminal size control toggles fullscreen and restores the existing session', () => {
  const h = terminalHarness();
  h.open();
  const ws = h.sockets[0];
  ws.onmessage({ data: JSON.stringify({ type: 'ready' }) });
  const panel = h.context.parent.children[0],
    size = descendants(panel).find((n) => n.textContent === '适配终端尺寸');
  size.onclick();
  assert.equal(panel.className, 'terminal-panel is-fullscreen');
  assert.equal(size.textContent, '取消适配终端尺寸');
  assert.equal(ws.sent.at(-1).type, 'resize');
  size.onclick();
  assert.equal(panel.className, 'terminal-panel');
  assert.equal(size.textContent, '适配终端尺寸');
  assert.equal(h.sockets.length, 1);
  assert.equal(h.displays[0].disposed, undefined);
  size.onclick();
  ws.onerror();
  assert.equal(panel.className, 'terminal-panel');
  assert.equal(size.textContent, '适配终端尺寸');
});
test('terminal websocket query uses fixed identity without duplicate slot selector', () => {
  const h = terminalHarness();
  h.run(
    "openTerminal(parent,'/tenants/t/bindings/a/versions/1/b/terminal/current?slot=current&expected_generation=7&environment_id=env-a')",
  );
  const ws = h.sockets[0];
  const query = new URL(ws.url).searchParams;
  assert.equal(query.has('slot'), false);
  assert.equal(query.get('expected_generation'), '7');
  assert.equal(query.get('environment_id'), 'env-a');
  ws.onmessage({ data: JSON.stringify({ type: 'ready' }) });
  h.displays[0].input('\u0003');
  assert.equal(ws.sent.at(-1).data, '\u0003');
});
test('file actions pin the mount and only show the latest preview', async () => {
  const pending = [];
  const h = harness(async (url) => {
    if (url.includes('/mounts?'))
      return response({ mounts: [{ mount_id: 'fixed', target: '/data/state', availability: 'available' }] });
    if (url.includes('mode=read')) return new Promise((resolve) => pending.push(resolve));
    return response({ entries: [{ name: 'process.log', kind: 'file', size: 10, accessible: true }] });
  });
  h.context.parent = new Element('section');
  await h.run(
    "files(parent,'/tenants/t/bindings/a/versions/1/b',new URLSearchParams({slot:'current',expected_generation:'1',environment_id:'env'}))",
  );
  const download = h.context.parent.querySelectorAll('a').find((n) => n.textContent === '下载');
  const query = new URLSearchParams(download.href.split('?')[1]);
  assert.equal(query.get('mount_id'), 'fixed');
  assert.equal(query.has('mode'), false);
  const preview = () =>
    descendants(h.context.parent)
      .find((n) => n.tagName === 'button' && n.textContent === '预览')
      .onclick();
  const first = preview(),
    second = preview();
  pending[1](response({ text: 'latest output' }));
  await second;
  pending[0](response({ text: 'old output' }));
  await first;
  let panels = descendants(h.context.parent).filter((n) => n.tagName === 'pre');
  assert.equal(panels.length, 1);
  assert.equal(panels[0].textContent, 'latest output');
  const third = preview();
  pending[2](response({ text: 'refreshed output' }));
  await third;
  panels = descendants(h.context.parent).filter((n) => n.tagName === 'pre');
  assert.equal(panels.length, 1);
  assert.equal(panels[0].textContent, 'refreshed output');
});
test('version catalog cache avoids repeated pagination and is scoped to tenant and template', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response({ versions: [{ version: '3' }], next_page_token: null });
  });
  await h.run("versionCatalog('/tenants/a/templates/demo')");
  await h.run("versionCatalog('/tenants/a/templates/demo')");
  assert.equal(calls.length, 1);
  await h.run("versionCatalog('/tenants/b/templates/demo')");
  assert.equal(calls.length, 2);
  h.run('versionCatalogs.clear()');
  await h.run("versionCatalog('/tenants/a/templates/demo')");
  assert.equal(calls.length, 3);
});
test('template directory restores a bookmarked name filter and displays the known latest version', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response(
      path.includes('/templates?')
        ? { templates: [{ name: 'demo', latest_version: '42' }], total: 1 }
        : { display_name: 'Team' },
    );
  });
  h.context.location.hash = '#/tenants/a/templates?name=demo';
  await h.run("templates('a')");
  assert.ok(calls.some((path) => path.endsWith('/templates?name=demo')));
  assert.equal(descendants(h.app).find((n) => n.name === 'name').value, 'demo');
  assert.ok(h.byText('v42'));
  assert.ok(!h.byText('摘要暂不可用'));
});
test('list shows loading feedback, clears it on failure and retains previous results', async () => {
  let fail = false;
  const h = harness(async () => {
    if (fail) throw new Error('network unavailable');
    return response({ templates: [{ name: 'demo' }], total: 1 });
  });
  await h.run("list(app,'/templates','templates',['Name'],v=>[v.name])");
  fail = true;
  await assert.rejects(h.run("list(app,'/templates','templates',['Name'],v=>[v.name])"), /网络连接中断/);
  assert.equal(h.app.ariaBusy, 'false');
  assert.ok(descendants(h.app).some((n) => n.tagName === 'td'));
  assert.ok(!descendants(h.app).some((n) => n.className === 'list-loading'));
});
test('version search filters choices while preserving the selected version', async () => {
  const h = harness(async (path) =>
    response(
      path.includes('/versions?')
        ? { versions: [{ version: '1' }, { version: '12' }, { version: '21' }] }
        : { template: { name: 'demo', version: '21' } },
    ),
  );
  await h.run("template('a','demo',new URLSearchParams('kind=versions&ref=21'))");
  const search = descendants(h.app).find((n) => n.ariaLabel === '搜索版本');
  assert.ok(search);
  search.value = '12';
  search.oninput();
  const select = descendants(h.app).find((n) => n.ariaLabel === '选中的版本');
  assert.equal(select.value, '21');
  assert.deepEqual(
    select.children.map((n) => n.value),
    ['21', '12'],
  );
});
test('version catalog expires and failed loads are never cached', async () => {
  let now = 1000,
    calls = 0,
    fail = false;
  const h = harness(async () => {
    calls++;
    if (fail) throw new Error('catalog unavailable');
    return response({ versions: [{ version: '1' }] });
  });
  h.context.Date = class extends Date {
    static now() {
      return now;
    }
  };
  await h.run("versionCatalog('/tenants/a/templates/demo')");
  now += 60001;
  await h.run("versionCatalog('/tenants/a/templates/demo')");
  assert.equal(calls, 2);
  h.run('versionCatalogs.clear()');
  fail = true;
  await assert.rejects(h.run("versionCatalog('/tenants/a/templates/demo')"), /网络连接中断/);
  fail = false;
  await h.run("versionCatalog('/tenants/a/templates/demo')");
  assert.equal(calls, 4);
});
test('changing login identity clears cached workspace metadata', async () => {
  const h = harness(async () => response({ versions: [{ version: '1' }] }));
  h.run(
    "setSession({subject_id:'first',role:'platform_admin',expires_at:9999999999});workspaceDirectory=[{tenant_id:'private'}]",
  );
  await h.run("versionCatalog('/tenants/private/templates/demo')");
  h.run("setSession({subject_id:'second',role:'tenant_admin',expires_at:9999999999})");
  assert.equal(h.run('versionCatalogs.size'), 0);
  assert.equal(h.run('workspaceDirectory'), undefined);
});
test('configuration groups disclose fields without enabling edits', () => {
  const h = harness();
  h.app.replaceChildren();
  h.run("readonlyConfiguration({template:{name:'demo',env:{KEY:'masked'},resources:{cpu_millis:1000}}},app)");
  const details = descendants(h.app).filter((n) => n.tagName === 'details');
  assert.equal(details.length, 3);
  assert.equal(details.filter((n) => n.open).length, 3);
  const toggle = h.byText('收起分组');
  toggle.onclick();
  assert.ok(details.every((n) => !n.open));
  toggle.onclick();
  assert.ok(details.every((n) => n.open));
  assert.ok(details.every((card) => !card.querySelector('input')));
});
test('confirmed absent environment presents a file empty state without a failing mount request', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response(
      path.includes('/environment/')
        ? { environment: { status: 'absent' } }
        : {
            binding: {
              scope: { binding_id: 'demo' },
              generation: 'g',
              current: { environment_id: 'missing', version: '1' },
            },
          },
    );
  });
  await h.run("bindingModal('tenant','app','versions','1','demo')");
  assert.ok(!calls.some((p) => p.includes('/files/mounts')));
  assert.ok(h.byText('当前环境不存在，暂无可浏览的文件。'));
});
test('template configuration renders before the version catalog resolves', async () => {
  let finish;
  const h = harness((path) =>
    path.includes('/versions?')
      ? new Promise((done) => {
          finish = done;
        })
      : Promise.resolve(response({ template: { name: 'demo', version: '7' } })),
  );
  const pending = h.run("template('t','demo',new URLSearchParams('ref=7'))");
  await new Promise((resolve) => setImmediate(resolve));
  assert.ok(descendants(h.app).some((n) => n.className === 'config-card'));
  finish(response({ versions: [{ version: '7' }, { version: '8' }] }));
  await pending;
  assert.equal(descendants(h.app).find((n) => n.ariaLabel === '选中的版本').children.length, 2);
});
test('Binding reference selector loads all alias pages and changes only the Binding query', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.includes('/versions?')) return response({ versions: [{ version: '3' }, { version: '2' }] });
    if (path.includes('/aliases?'))
      return response(
        path.includes('page_token=more')
          ? { aliases: [{ config: { alias: 'stable' } }] }
          : { aliases: [{ config: { alias: 'prod' } }], next_page_token: 'more' },
      );
    return response(
      path.includes('/bindings?') ? { bindings: [], total: 0 } : { template: { name: 'demo', version: '3' } },
    );
  });
  await h.run("template('t','demo',new URLSearchParams('ref=3&tab=bindings'))");
  const get = (name) => descendants(h.app).find((n) => n.name === name);
  assert.equal(get('ref').tagName, 'select');
  assert.deepEqual(
    get('ref').children.map((n) => n.value),
    ['3', '2'],
  );
  get('ref_kind').value = 'aliases';
  await get('ref_kind').onchange();
  assert.deepEqual(
    get('ref').children.map((n) => n.value),
    ['prod', 'stable'],
  );
  calls.length = 0;
  get('ref').value = 'stable';
  await get('ref').onchange();
  assert.equal(calls.length, 1);
  assert.match(calls[0], /bindings\?.*ref_kind=aliases&ref=stable/);
  get('ref_kind').value = 'versions';
  await get('ref_kind').onchange();
  assert.equal(get('ref').value, '3');
  assert.ok(calls.every((x) => x.includes('/bindings?')));
});
test('alias rows open the matching Binding panel without fetching the template again', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.includes('/aliases?'))
      return response({
        aliases: ['prod', 'blue'].map((alias) => ({
          config: { alias, versions: [], seed: 's' },
          revision: '1',
        })),
        total: 2,
      });
    if (path.includes('/bindings?')) return response({ bindings: [], total: 0 });
    return response({
      versions: [{ version: '3' }],
      template: { name: 'demo', version: '3' },
      alias: { config: { alias: 'prod' } },
    });
  });
  await h.run("template('t','demo',new URLSearchParams('ref=3&tab=aliases'))");
  const actions = descendants(h.app).filter((n) => n.textContent === '查看绑定');
  assert.equal(actions.length, 2);
  calls.length = 0;
  await actions[1].onclick();
  assert.equal(descendants(h.app).find((n) => n.name === 'ref').value, 'blue');
  assert.equal(calls.length, 1);
  assert.match(calls[0], /ref_kind=aliases&ref=blue/);
});
test('configuration cards retain nested keys and array order and allow local field search', () => {
  const h = harness();
  h.app.replaceChildren();
  h.run(
    "readonlyConfiguration({template:{name:'app',resources:{cpu_millis:500},mounts:[{target:'/one'},{target:'/two'}],env:{A:'masked'}}},app)",
  );
  const cards = descendants(h.app).filter((n) => n.className === 'config-card');
  assert.equal(cards.length, 4);
  const search = descendants(h.app).find((n) => n.ariaLabel === '查找配置项');
  search.value = 'target';
  search.oninput();
  assert.equal(cards.filter((c) => !c.hidden).length, 1);
  assert.deepEqual(
    descendants(cards.find((c) => !c.hidden))
      .filter((n) => n.tagName === 'dd')
      .map((n) => n.textContent),
    ['/one', '/two'],
  );
  search.value = '';
  search.oninput();
  assert.ok(cards.every((c) => !c.hidden));
});
test('pagination preserves filters and resets the cursor when resizing a page', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response({
      templates: [{ name: 'a' }],
      total: 12,
      next_page_token: path.includes('page_token') ? null : 'second',
    });
  });
  await h.run(
    "list(app,'/templates','templates',['名称'],v=>[v.name],new URLSearchParams('name=demo&page_size=10'))",
  );
  assert.ok(h.byText('上一页').disabled);
  await h.click('下一页');
  assert.ok(h.byText('第 2 / 2 页'));
  const size = descendants(h.app).find((n) => n.ariaLabel === '每页条数');
  size.value = '5';
  await size.onchange();
  assert.equal(calls.at(-1), '/api/console/v1/templates?name=demo&page_size=5');
  assert.ok(h.byText('第 1 / 3 页'));
});

function bindingRow(id, phase = 'active') {
  return {
    scope: { template: 'app', template_ref: { version: '1' }, binding_id: id },
    phase,
    generation: '7',
    current: { environment_id: 'env-' + id, version: '1' },
  };
}
function visibleBindingIds(app) {
  return app
    .querySelectorAll('tr')
    .filter((row) => !row.hidden)
    .flatMap((row) =>
      descendants(row)
        .filter((n) => n.className === 'binding-primary')
        .map((n) => n.textContent),
    );
}
test('opening details populates current status, filters and pagination never fetch environments', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.includes('/bindings?'))
      return response(
        path.includes('page_token=next')
          ? { bindings: [bindingRow('d')], total: 4 }
          : {
              bindings: [bindingRow('a', 'deleting'), bindingRow('b'), bindingRow('c')],
              total: 4,
              next_page_token: 'next',
            },
      );
    if (path.includes('/environment/')) return response({ environment: { status: 'paused' } });
    if (path.includes('/files/')) return response({ mounts: [] });
    if (path.endsWith('/bindings/app/versions/1/c')) return response({ binding: bindingRow('c') });
    return response({ versions: [{ version: '1' }], template: { name: 'app', version: '1' } });
  });
  await h.run("template('t','app',new URLSearchParams('ref=1&tab=bindings&page_size=3'))");
  const all = () => descendants(h.app),
    filter = (name, value) => {
      const el = all().find((n) => n.name === name);
      el.value = value;
      el.onchange();
    };
  assert.equal(calls.filter((p) => p.includes('/environment/')).length, 0);
  await all()
    .filter((n) => n.textContent === '查看详情')[2]
    .onclick();
  h.app.querySelector('dialog').close();
  assert.equal(calls.filter((p) => p.includes('/environment/')).length, 1);
  assert.ok(
    calls.some((p) => p.endsWith('/c/environment/current?expected_generation=7&environment_id=env-c')),
  );
  const before = calls.length;
  filter('phase', 'active');
  filter('environment_status', 'paused');
  assert.deepEqual(visibleBindingIds(h.app), ['c']);
  filter('environment_status', 'unchecked');
  assert.deepEqual(visibleBindingIds(h.app), ['b']);
  filter('phase', '');
  assert.deepEqual(visibleBindingIds(h.app), ['a', 'b']);
  assert.equal(calls.length, before);
  await all()
    .find((n) => n.textContent === '下一页')
    .onclick();
  assert.deepEqual(visibleBindingIds(h.app), ['d']);
  assert.equal(calls.length, before + 1);
  assert.equal(calls.filter((p) => p.includes('/environment/')).length, 1);
  assert.ok(!calls.some((x) => x.includes('phase=') || x.includes('environment_status=')));
});
test('page-local current status ignores secondary, distinguishes unknown from absent, and resets without a fetch', async () => {
  let calls = 0;
  const h = harness(async (path) => {
    calls++;
    if (path.includes('/bindings?'))
      return response({
        bindings: ['a', 'b'].map((id) => ({
          ...bindingRow(id),
          secondary: { environment: { environment_id: 's' + id, version: '2' } },
        })),
        total: 2,
      });
    if (path.includes('/files/')) return response({ mounts: [] });
    if (path.endsWith('/bindings/app/versions/1/a') || path.endsWith('/bindings/app/versions/1/b')) {
      return response({ binding: bindingRow(path.at(-1)) });
    }
    if (path.includes('/a/environment/current')) throw new Error('network');
    if (path.includes('/environment/')) return response({ environment: { status: 'absent' } });
    return response({ versions: [{ version: '1' }], template: { name: 'app', version: '1' } });
  });
  await h.run("template('t','app',new URLSearchParams('ref=1&tab=bindings'))");
  await new Promise((done) => setImmediate(done));
  for (const button of descendants(h.app).filter((n) => n.textContent === '查看详情')) {
    await button.onclick();
    h.app.querySelector('dialog').close();
  }
  const before = calls,
    all = () => descendants(h.app),
    filter = all().find((n) => n.name === 'environment_status');
  filter.value = 'unknown';
  filter.onchange();
  assert.deepEqual(visibleBindingIds(h.app), ['a']);
  filter.value = 'absent';
  filter.onchange();
  assert.deepEqual(visibleBindingIds(h.app), ['b']);
  all()
    .find((n) => n.textContent === '清除筛选')
    .onclick();
  assert.deepEqual(visibleBindingIds(h.app), ['a', 'b']);
  assert.equal(calls, before);
});

test('configuration keeps variables in key/value rows, renders egress rules and links mounts by volume id', () => {
  const h = harness();
  h.app.replaceChildren();
  h.context.config = {
    env: { KEY: 'a', LONG: 'x'.repeat(200) },
    network: {
      egress: {
        allow: [{ cidr: '10.0.0.0/8', protocol: 'tcp', ports: { first: 80, last: 90 } }],
        deny: [{ cidr: '0.0.0.0/0', protocol: 'any' }],
      },
    },
    volumes: [
      { id: 'cache', source: { path: '/src' } },
      { id: 'data', source: { path: '/data' } },
    ],
    mounts: [
      { volume_id: 'data', target: '/one' },
      { volume_id: 'data', target: '/two' },
      { host_path: '/tmp', target: '/local' },
    ],
  };
  h.run('readonlyConfiguration({template:config},app)');
  const all = descendants(h.app);
  assert.ok(!all.some((n) => n.className === 'config-count'));
  const variables = all.find((n) => n.className === 'config-variables');
  assert.deepEqual(
    variables.querySelectorAll('dt').map((el) => el.textContent),
    ['KEY', 'LONG'],
  );
  const rows = all.filter((n) => n.tagName === 'tr' && n.querySelector('td'));
  assert.deepEqual(
    rows.map((r) => r.children.map((c) => c.textContent)),
    [
      ['允许', '10.0.0.0/8', 'TCP', '80–90'],
      ['拒绝', '0.0.0.0/0', 'ANY', '全部'],
    ],
  );
  const records = all.filter((n) => n.className === 'config-record');
  const targets = (r) => r.querySelectorAll('dd').map((n) => n.textContent);
  assert.ok(!targets(records[0]).includes('/one'));
  assert.ok(targets(records[1]).includes('/one') && targets(records[1]).includes('/two'));
  assert.ok(targets(records[2]).includes('/local'));
  const search = all.find((n) => n.ariaLabel === '查找配置项');
  search.value = 'deny';
  search.oninput();
  assert.equal(rows[0].hidden, true);
  assert.equal(rows[1].hidden, false);
  assert.ok(records.every((r) => r.hidden));
});
test('version editor preserves literal and typed values across form, JSON and publishing', async () => {
  const requests = [];
  const h = harness(async (path, options) => {
    requests.push(JSON.parse(options.body));
    return response({ template: { version: '5' } });
  });
  h.run(
    "publishEditor('t','demo',{name:'demo',version:'4',snapshot_preparation:{},prewarm_recipe:{},image:'a',env:{API_KEY:'********'},resources:{cpu_millis:5},auto_prepare_snapshot:true})",
  );
  const inputs = () => h.app.querySelectorAll('input');
  assert.ok(inputs().find((n) => n.value === 'demo').readOnly);
  inputs().find((n) => n.value === 'a').value = 'b';
  h.click('计算资源');
  inputs().find((n) => n.type === 'number').value = '10';
  h.click('JSON');
  const editor = h.app.querySelector('textarea');
  const draft = JSON.parse(editor.value);
  assert.deepEqual(draft, {
    name: 'demo',
    image: 'b',
    env: { API_KEY: '********' },
    resources: { cpu_millis: 10 },
    auto_prepare_snapshot: true,
  });
  draft.resources.cpu_millis = 15;
  draft.auto_prepare_snapshot = false;
  draft.env.NOTE = 'a\nb';
  editor.value = JSON.stringify(draft);
  h.click('格式化');
  assert.ok(editor.value.includes('\n'));
  h.click('表单');
  assert.equal(inputs().find((n) => n.type === 'number').value, '15');
  h.click('JSON');
  assert.deepEqual(JSON.parse(editor.value), draft);
  assert.equal(requests.length, 0);
  editor.value = JSON.stringify({ ...draft, image: 'c' });
  await h.click('发布不可变版本');
  assert.deepEqual(requests, [{ source_version: '4', template: { ...draft, image: 'c' } }]);
  assert.equal(h.context.location.hash, '/tenants/t/templates/demo?kind=versions&ref=5');
});
test('invalid JSON and server-owned fields keep the text editable without requests', async () => {
  const requests = [];
  const h = harness(async (path) => requests.push(path));
  h.run("publishEditor('t','demo',{name:'demo',version:'4',image:'a'})");
  h.click('JSON');
  const editor = h.app.querySelector('textarea');
  for (const value of [
    '{',
    '[]',
    'null',
    '{"name":"other"}',
    '{"name":"demo","version":"2"}',
    '{"name":"demo","env":[]}',
  ]) {
    editor.value = value;
    h.click('表单');
    await h.click('发布不可变版本');
    assert.equal(editor.value, value);
    assert.equal(h.byText('JSON').ariaPressed, 'true');
    assert.ok(descendants(h.app).some((n) => n.className === 'error' && n.textContent));
  }
  assert.equal(requests.length, 0);
});

test('outbound rule form can edit port ranges and clear them without losing other rules', () => {
  const h = harness();
  h.run(
    "publishEditor('t','demo',{name:'demo',version:'4',network:{egress:{allow:[{cidr:'10.0.0.0/8',protocol:'tcp',ports:{first:80,last:90}}],deny:[{cidr:'0.0.0.0/0',protocol:'any'}]}}})",
  );
  const { click } = h;
  click('出站网络');
  const rule = () => descendants(h.app).find((n) => n.className === 'editor-rule');
  const ports = () =>
    rule()
      .querySelectorAll('input')
      .filter((n) => n.type === 'number');
  ports()[0].value = '91';
  click('JSON');
  assert.ok(descendants(h.app).some((n) => n.className === 'error' && n.textContent.includes('端口')));
  ports()[0].value = '';
  ports()[1].value = '';
  click('JSON');
  const data = JSON.parse(h.app.querySelector('textarea').value);
  assert.deepEqual(data.network.egress, {
    allow: [{ cidr: '10.0.0.0/8', protocol: 'tcp' }],
    deny: [{ cidr: '0.0.0.0/0', protocol: 'any' }],
  });
});
test('a standalone mount is shown once when the volume collection is empty', () => {
  const h = harness();
  h.run("readonlyConfiguration({template:{volumes:[],mounts:[{target:'/data'}]}},app)");
  assert.equal(h.app.querySelectorAll('dd').filter((n) => n.textContent === '/data').length, 1);
});

test('environment search leaves hidden values in the draft and warns about an unfinished new entry', () => {
  const h = harness();
  h.run("publishEditor('t','demo',{name:'demo',version:'7',env:{ALPHA:'1',BETA:'2'}})");
  const { click } = h;
  click('环境变量');
  const search = h.app.querySelectorAll('input').find((n) => n.type === 'search');
  const key = h.app.querySelectorAll('input').find((n) => n.placeholder === '新键');
  search.value = 'none';
  search.oninput();
  assert.ok(descendants(h.app).some((n) => !n.hidden && n.textContent === '没有匹配的条目'));
  key.value = 'GAMMA';
  click('JSON');
  assert.ok(descendants(h.app).some((n) => n.className === 'error' && n.textContent.includes('添加条目')));
  click('添加条目');
  search.value = 'beta';
  search.oninput();
  click('JSON');
  assert.deepEqual(JSON.parse(h.app.querySelector('textarea').value).env, {
    ALPHA: '1',
    BETA: '2',
    GAMMA: '',
  });
});
test('environment actions confirm exact target, refresh only its status, and leave Binding intact', async () => {
  let state = 'running';
  const writes = [],
    reads = [],
    updates = [];
  const h = harness(async (path, options) => {
    if (options.method) {
      writes.push([path, options.method, JSON.parse(options.body)]);
      state = options.method === 'DELETE' ? 'absent' : 'paused';
      return response({ environment_id: 'env-a', status: state === 'absent' ? 'deleted' : state });
    }
    reads.push(path);
    if (path.includes('/environment/')) return response({ environment: { status: state } });
    if (path.includes('/files/')) return response({ mounts: [] });
    return response({
      binding: {
        scope: { binding_id: 'id' },
        phase: 'active',
        generation: '7',
        current: { version: '1', environment_id: 'env-a' },
      },
    });
  });
  h.context.update = (status) => updates.push(status);
  await h.run("bindingModal('t','app','aliases','prod','id',update)");
  const path = '/api/console/v1/tenants/t/bindings/app/aliases/prod/id/environment/current';
  const data = { expected_generation: '7', environment_id: 'env-a' };
  reads.length = 0;
  h.click('暂停环境');
  h.click('取消');
  assert.equal(writes.length, 0);
  h.click('暂停环境');
  const pause = h.byText('确认暂停');
  await Promise.all([pause.onclick(), pause.onclick()]);
  assert.deepEqual(writes, [[path + '/pause', 'POST', data]]);
  assert.equal(h.byText('恢复环境').hidden, false);
  assert.equal(h.byText('暂停环境').hidden, true);
  h.click('删除环境');
  const remove = h.byText('确认删除环境'),
    input = descendants(h.app).find((n) => n.ariaLabel === '确认环境 ID');
  input.value = 'id';
  input.oninput();
  await remove.onclick();
  assert.equal(writes.length, 1);
  input.value = 'env-a';
  input.oninput();
  await remove.onclick();
  assert.deepEqual(writes[1], [path, 'DELETE', data]);
  assert.equal(writes.length, 2);
  assert.deepEqual(reads, Array(2).fill(path + '?expected_generation=7&environment_id=env-a'));
  assert.deepEqual(updates.slice(-2), ['paused', 'absent']);
  assert.ok(h.byText('删除环境').hidden && h.byText('恢复环境').hidden && h.byText('连接终端').disabled);
  assert.ok(h.byText('当前环境不存在，暂无可浏览的文件。'));
});
test('uncertain environment or deleting Binding hides mutation actions', async () => {
  for (const [phase, status] of [
    ['active', 'absent'],
    ['active', 'unknown'],
    ['active', 'pausing'],
    ['deleting', 'running'],
  ]) {
    const h = harness(async (path) =>
      response(
        path.includes('/environment/')
          ? { environment: { status } }
          : path.includes('/files/')
            ? { mounts: [] }
            : { binding: { phase, generation: '7', current: { version: '1', environment_id: 'env' } } },
      ),
    );
    await h.run("bindingModal('t','app','versions','1','id')");
    if (phase === 'deleting') {
      for (const text of ['连接终端', '加载文件']) assert.ok(h.byText(text).disabled);
    }
    for (const text of ['暂停环境', '删除环境', '恢复环境']) assert.ok(h.byText(text).hidden);
  }
});

async function failedPause(failure) {
  let writes = 0;
  const h = harness(async (path, options) => {
    if (options.method) {
      writes++;
      return failure;
    }
    if (path.includes('/environment/')) return response({ environment: { status: 'running' } });
    if (path.includes('/files/')) return response({ mounts: [] });
    return response({ binding: bindingRow('a') });
  });
  await h.run("bindingModal('t','app','versions','1','a')");
  assert.ok(h.byText('环境 ID'));
  await h.click('暂停环境');
  await h.click('确认暂停');
  return { ...h, writes: () => writes };
}
test('an uncertain pause requires an explicit status refresh before any retry', async () => {
  const h = await failedPause(errorResponse(502, 'environment_outcome_unknown', '结果未知'));
  assert.ok(h.byText('暂停环境').hidden && h.byText('删除环境').hidden);
  await h.click('重新查询');
  assert.equal(h.byText('暂停环境').hidden, false);
  assert.equal(h.writes(), 1);
});
test('rate-limited environment actions preserve known status and never retry automatically', async () => {
  const h = await failedPause(errorResponse(429, 'console_rate_limited', '操作过于频繁，请 1 秒后重试'));
  assert.ok(h.byText('运行中') || h.byText('running'));
  assert.equal(h.byText('暂停环境').disabled, false);
  assert.ok(descendants(h.app).some((n) => n.textContent.includes('1 秒后重试')));
  assert.equal(h.writes(), 1);
});

test('template directory opens a new draft with editable name and submits without a source version', async () => {
  const posts = [];
  const h = harness(async (path, options) => {
    if (options.method === 'POST') {
      posts.push([path, JSON.parse(options.body)]);
      return response({ template: { name: 'new-demo', version: '1' } });
    }
    return response(path.endsWith('/tenants/t') ? { display_name: 'Test' } : { templates: [], total: 0 });
  });
  await h.run("templates('t')");
  const { click } = h;
  await click('创建模板');
  const field = (key) =>
    h.app
      .querySelectorAll('label')
      .find((n) => n.title === key)
      .parent.querySelector('input');
  assert.ok(!field('name').readOnly);
  await click('创建并发布');
  assert.equal(posts.length, 0);
  field('name').value = 'new-demo';
  field('image').value = 'service:v1';
  click('JSON');
  const editor = h.app.querySelector('textarea');
  const draft = JSON.parse(editor.value);
  assert.equal(draft.name, 'new-demo');
  assert.equal(draft.image, 'service:v1');
  assert.equal('version' in draft, false);
  editor.value = JSON.stringify({ ...draft, name: 'renamed' });
  click('表单');
  assert.equal(field('name').value, 'renamed');
  field('name').value = 'new-demo';
  await click('创建并发布');
  assert.deepEqual(posts, [['/api/console/v1/tenants/t/templates/new-demo/versions', { template: draft }]]);
  assert.equal(h.context.location.hash, '/tenants/t/templates/new-demo?kind=versions&ref=1');
});
test('template enum fields use API values and preserve unrelated environment keys', () => {
  const h = harness();
  const draft = {
    name: 'demo',
    version: '1',
    env: { type: 'custom', kind: 'key', storage: 'plain' },
    volumes: [{ access_mode: 'shared', source: { type: 'directory', path: 'work' } }],
    mounts: [{ type: 'bind', options: ['rw'] }],
    service: [{ protocol: 'ws', port: 8888 }],
    lifecycle: {
      idle_action: 'delete',
      idle_timeout_seconds: 30,
      pause: { retention: { kind: 'forever' }, storage: 'local', timeout_seconds: 300 },
    },
  };
  h.context.draft = draft;
  h.run("publishEditor('t','demo',draft)");
  const select = (key) => h.app.querySelectorAll('select').find((n) => n.ariaLabel === key);
  const { click } = h;
  const choices = (key) => select(key).children.map((n) => n.value);
  assert.deepEqual(choices('访问模式'), ['shared', 'exclusive']);
  assert.deepEqual(choices('卷来源类型'), ['directory']);
  assert.deepEqual(choices('挂载类型'), ['bind']);
  assert.deepEqual(choices('服务协议'), ['http', 'ws', 'ssh']);
  assert.deepEqual(choices('空闲动作'), ['delete', 'pause']);
  assert.deepEqual(choices('快照存储'), ['configured', 'local', 'shared']);
  assert.deepEqual(choices('保留策略'), ['ttl', 'forever']);
  select('访问模式').value = 'exclusive';
  select('空闲动作').value = 'pause';
  select('快照存储').value = 'shared';
  select('保留策略').value = 'ttl';
  select('保留策略').onchange();
  click('JSON');
  const json = h.app.querySelector('textarea'),
    data = JSON.parse(json.value);
  assert.deepEqual(data.lifecycle.pause.retention, { kind: 'ttl', ttl_seconds: 90000 });
  assert.equal(data.lifecycle.pause.storage, 'shared');
  assert.equal(data.volumes[0].access_mode, 'exclusive');
  assert.deepEqual(data.env, draft.env);
  assert.deepEqual(data.mounts, draft.mounts);
  click('表单');
  select('保留策略').value = 'forever';
  select('保留策略').onchange();
  click('JSON');
  assert.deepEqual(JSON.parse(json.value).lifecycle.pause.retention, { kind: 'forever' });
});

test('a source without volumes or lifecycle can opt in without changing untouched fields', () => {
  const h = harness();
  h.run("publishEditor('t','demo',{name:'demo',version:'1',image:'demo:v1'})");
  const { click } = h;
  click('JSON');
  const editor = h.app.querySelector('textarea');
  assert.deepEqual(JSON.parse(editor.value), {
    name: 'demo',
    image: 'demo:v1',
    auto_prepare_snapshot: false,
  });
  click('表单');
  click('生命周期');
  click('添加生命周期');
  assert.ok(h.app.querySelectorAll('select').some((n) => n.ariaLabel === '空闲动作'));
  click('存储卷');
  click('添加存储卷');
  assert.ok(h.app.querySelectorAll('select').some((n) => n.ariaLabel === '访问模式'));
  click('JSON');
  const data = JSON.parse(editor.value);
  assert.equal(data.volumes.length, 1);
  assert.equal(data.lifecycle.idle_action, 'delete');
  assert.ok(!('network' in data));
});

test('alias rules can change targets, add exact IDs, reorder and save in display order', async () => {
  let submitted;
  const alias = {
    revision: 'rev',
    config: {
      alias: 'prod',
      seed: 'fixed',
      rules: [{ pattern: '^test\\..*$', version: '17' }],
      versions: [
        { version: '12', weight: 100 },
        { version: '17', weight: 0 },
      ],
    },
  };
  const h = harness(async (path, options) => {
    if (options.method === 'PUT') {
      submitted = JSON.parse(options.body);
      return response({});
    }
    return response(
      path.includes('/aliases?')
        ? { aliases: [alias], total: 1 }
        : path.endsWith('/aliases/prod')
          ? { alias }
          : path.includes('/versions?')
            ? { versions: [{ version: '12' }] }
            : { template: { name: 'app', version: '12' } },
    );
  });
  await h.run("template('t','app',new URLSearchParams('kind=aliases&ref=prod&tab=aliases'))");
  const all = () => descendants(h.app);
  assert.ok(all().some((n) => n.textContent === '规则 1 → v17'));
  await all()
    .find((n) => n.textContent === '编辑别名')
    .onclick();
  const modal = () => descendants(h.app.querySelector('dialog')),
    fields = (name) => modal().filter((n) => n.name === name);
  assert.equal(fields('rule_kind')[0].value, 'prefix');
  assert.equal(fields('rule_value')[0].value, 'test.');
  fields('rule_version')[0].value = '12';
  fields('rule_value')[0].value = 'user.';
  modal()
    .find((n) => n.textContent === '添加规则')
    .onclick();
  fields('rule_value')[1].value = 'a|b\nc+1';
  fields('rule_version')[1].value = '17';
  modal()
    .filter((n) => n.textContent === '上移')[1]
    .onclick();
  await modal()
    .find((n) => n.textContent === '保存别名')
    .onclick();
  assert.deepEqual(submitted.rules, [
    { pattern: '^(a\\|b|c\\+1)$', version: '17' },
    { pattern: '^user\\..*$', version: '12' },
  ]);
  assert.equal(submitted.expected_revision, 'rev');
});
test('rules round trip literals and block invalid drafts until targets are fixed or rules removed', async () => {
  let sent;
  const h = harness(async (path, options) => {
    sent = JSON.parse(options.body);
    return response({});
  });
  const patterns = ['^a\\.\\*$', '^\\(test\\)$', '^(a\\|b|b\\\\c)$', '^demo\\+.*$', '^\\^x\\$$'];
  for (const pattern of patterns) {
    h.context.pattern = pattern;
    assert.equal(h.run('encodeAliasPattern(decodeAliasPattern(pattern))'), pattern);
  }
  h.run(
    "aliasEditor('t','app',{revision:'r',config:{alias:'prod',seed:'fixed',rules:[{pattern:'^a$',version:'2'}],versions:[{version:'1',weight:100},{version:'2',weight:0}]}})",
  );
  const all = () => descendants(h.app),
    click = (text) =>
      all()
        .find((n) => n.textContent === text)
        .onclick();
  const field = all().find((n) => n.name === 'rule_value');
  field.value = 'a\na';
  await click('保存别名');
  assert.equal(sent, undefined);
  field.value = 'a';
  all()
    .filter((n) => n.textContent === '移除')[1]
    .onclick();
  await click('保存别名');
  assert.equal(sent, undefined);
  click('删除规则');
  await click('保存别名');
  assert.deepEqual(sent.rules, []);
  assert.deepEqual(sent.versions, [{ version: '1', weight: 100 }]);
});
test('new aliases can include an ordered rule before the first save', async () => {
  let sent;
  const h = harness(async (path, options) => {
    sent = JSON.parse(options.body);
    return response({});
  });
  h.run("aliasEditor('t','app')");
  const all = () => descendants(h.app);
  all().find((n) => n.placeholder === '别名').value = 'prod';
  all()
    .find((n) => n.textContent === '添加规则')
    .onclick();
  all().find((n) => n.name === 'rule_value').value = 'a.b';
  await all()
    .find((n) => n.textContent === '保存别名')
    .onclick();
  assert.deepEqual(sent.rules, [{ pattern: '^a\\.b$', version: '1' }]);
  assert.equal(sent.expected_revision, null);
});
test('alias binding detail keeps the actual version without policy diagnostics', async () => {
  const h = harness(async (path) =>
    response(
      path.includes('/environment/')
        ? { environment: { status: 'paused' } }
        : path.includes('/files/')
          ? { mounts: [] }
          : {
              binding: {
                scope: { binding_id: 'abc' },
                current: { version: '12', environment_id: 'env' },
                generation: '1',
              },
              rollout: { binding_id: 'abc', target_version: '17', matched_rule: 1 },
            },
    ),
  );
  await h.run("bindingModal('t','app','aliases','prod','abc')");
  const texts = descendants(h.app).map((n) => n.textContent);
  assert.ok(texts.includes('实际版本') && texts.includes('12'));
  assert.ok(!texts.some((text) => /别名目标|命中规则|按权重分配/.test(text)));
});

test('one explicit batch updates only this page and keeps status filtering local', async () => {
  const calls = [];
  const item = (id, status, changes = {}) => {
    const { scope, generation, current } = bindingRow(id);
    return { ...scope, generation, environment_id: current.environment_id, status, ...changes };
  };
  const h = harness(async (path) => {
    calls.push(path);
    if (path.includes('/bindings?'))
      return response({ bindings: ['a', 'b', 'c', 'd'].map((id) => bindingRow(id)), total: 4 });
    if (path.includes('/bindings/environment-statuses?'))
      return response({
        partial: false,
        items: [
          item('b', 'paused'),
          item('a', 'running'),
          item('c', 'paused', { generation: '8' }),
          item('d', 'absent'),
          item('a', 'paused', { template: 'other' }),
          item('b', 'running', { template_ref: { alias: '1' } }),
        ],
      });
    return response({ versions: [{ version: '1' }], template: { name: 'app', version: '1' } });
  });
  await h.run("template('t','app',new URLSearchParams('ref=1&tab=bindings&page_size=5'))");
  const all = () => descendants(h.app),
    batch = all().find((n) => n.textContent === '获取本页环境状态');
  const before = calls.length;
  assert.ok(batch);
  await batch.onclick();
  assert.equal(calls.length, before + 1);
  assert.equal(
    calls.at(-1),
    calls.find((p) => p.includes('/bindings?')).replace('/bindings?', '/bindings/environment-statuses?'),
  );
  assert.deepEqual(
    all()
      .filter((n) => n.className?.startsWith('binding-state'))
      .map((n) => n.textContent),
    ['运行中', '已暂停', '绑定已变化，请刷新', '不存在'],
  );
  const filter = all().find((n) => n.name === 'environment_status');
  assert.equal(filter.children.filter((n) => n.textContent === '不存在').length, 1);
  assert.ok(!all().some((n) => n.textContent.includes('目录未匹配')));
  for (const [status, id] of [
    ['paused', 'b'],
    ['absent', 'd'],
  ]) {
    filter.value = status;
    filter.onchange();
    assert.deepEqual(visibleBindingIds(h.app), [id]);
  }
  assert.equal(calls.length, before + 1);
});
test('a slow batch cannot replace newer detail or another page and errors preserve visible state', async () => {
  let finish,
    attempts = 0;
  const binding = bindingRow('a');
  const payload = {
    items: [{ ...binding.scope, generation: '7', environment_id: 'env-a', status: 'running' }],
    partial: false,
  };
  const h = harness(async (path) => {
    if (path.includes('/bindings?'))
      return response({ bindings: [binding], next_page_token: 'next', total: 2 });
    if (path.includes('/bindings/environment-statuses?')) {
      attempts++;
      if (attempts === 2) throw new Error('offline');
      if (attempts === 4) {
        assert.ok(path.includes('page_token=next'));
        return response({ partial: true, items: [{ ...payload.items[0], status: 'unknown' }] });
      }
      return new Promise((resolve) => {
        finish = () => resolve(response(payload));
      });
    }
    if (path.includes('/files/')) return response({ mounts: [] });
    if (path.includes('/environment/')) return response({ environment: { status: 'paused' } });
    if (path.endsWith('/bindings/app/versions/1/a')) return response({ binding });
    return response({ versions: [{ version: '1' }], template: { name: 'app', version: '1' } });
  });
  await h.run("template('t','app',new URLSearchParams('ref=1&tab=bindings&page_size=1'))");
  const all = () => descendants(h.app),
    batch = all().find((n) => n.textContent === '获取本页环境状态');
  const states = () =>
    all()
      .filter((n) => n.className?.startsWith('binding-state'))
      .map((n) => n.textContent);
  const first = batch.onclick();
  assert.ok(batch.disabled);
  await batch.onclick();
  assert.equal(attempts, 1);
  await all()
    .find((n) => n.textContent === '查看详情')
    .onclick();
  h.app.querySelector('dialog').close();
  finish();
  await first;
  assert.deepEqual(states(), ['已暂停']);
  await batch.onclick();
  assert.deepEqual(states(), ['已暂停']);
  assert.equal(batch.disabled, false);
  const slow = batch.onclick();
  await all()
    .find((n) => n.textContent === '下一页')
    .onclick();
  finish();
  await slow;
  assert.deepEqual(states(), []);
  assert.equal(attempts, 3);
  await batch.onclick();
  assert.deepEqual(states(), ['未知']);
  assert.ok(all().some((n) => n.textContent.includes('查询上限')));
});

test('indexed pages show page counts and reuse the pinned row when opening details', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    if (path.includes('/environment/current?')) return response({ environment: { status: 'running' } });
    if (path.includes('/bindings?'))
      return response({
        bindings: [
          {
            scope: { binding_id: 'b' },
            phase: 'active',
            generation: '7',
            current: { environment_id: 'e', version: '1' },
          },
        ],
        next_page_token: 'p2',
      });
    throw Error('unexpected lookup ' + path);
  });
  h.run('session={shared_files_enabled:false}');
  await h.run(
    "list(app,'/tenants/t/bindings','bindings',[],v=>bindingListRow(v,'t','app','versions','1',()=>{},()=>{}))",
  );
  assert.ok(h.byText('本页 1 条'));
  assert.equal(h.byText('下一页').disabled, false);
  await h.click('查看详情');
  assert.equal(calls.length, 2);
  assert.match(calls[1], /environment\/current\?expected_generation=7&environment_id=e/);
  assert.ok(!h.byText('加载文件'));
});
test('filtered alias navigation keeps the cursor scope and updates selection on each page', async () => {
  const h = harness(async (path) => {
    if (path.includes('/aliases?')) {
      const second = path.includes('page_token=p2');
      return response({
        aliases: [
          { config: { alias: second ? 'prod2' : 'prod1', versions: [], seed: 'seed' }, revision: 'r' },
        ],
        total: 2,
        next_page_token: second ? null : 'p2',
      });
    }
    if (path.includes('/versions?')) return response({ versions: [{ version: '1' }] });
    return response({ template: { name: 'app', version: '1' } });
  });
  await h.run(
    "template('t','app',new URLSearchParams('kind=versions&ref=1&tab=aliases&alias=prod&page_size=1'))",
  );
  assert.ok(h.byText('当前别名 · prod1'));
  await h.click('下一页');
  assert.ok(h.byText('当前别名 · prod2'));
  const query = new URLSearchParams(h.byText('当前选择').href.split('?')[1]);
  assert.deepEqual(
    ['alias', 'page_size', 'page_token'].map((key) => query.get(key)),
    ['prod', '1', 'p2'],
  );
  await h.click('上一页');
  assert.ok(h.byText('当前别名 · prod1'));
});

test('draft dismissal preserves pending dictionary input and confirms discarding an added entry', () => {
  const h = harness();
  h.run("publishEditor('t','app',{name:'app',image:'app:1',env:{}})");
  const dialog = h.app.querySelector('dialog');
  const find = (text) => descendants(dialog).find((n) => n.textContent === text);
  const key = descendants(dialog).find((n) => n.placeholder === '新键');
  key.value = 'REGION';
  let focused = false;
  key.focus = () => (focused = true);
  dialog.oncancel({ preventDefault() {} });
  dialog.dismiss();
  assert.equal(dialog.querySelectorAll('dialog').length, 1);
  assert.equal(focused, false);
  assert.equal(find('基本信息').ariaPressed, 'true');
  assert.ok(!descendants(dialog).some((n) => n.className === 'error' && n.textContent));
  find('继续编辑').onclick();
  assert.ok(dialog.open);
  assert.equal(key.value, 'REGION');
  find('环境变量').onclick();
  key.onkeydown({ key: 'Enter', preventDefault() {} });
  assert.ok(find('REGION'));
  find('取消').onclick();
  find('放弃更改').onclick();
  assert.equal(dialog.open, false);
});
test('unsaved alias rules survive cancellation', () => {
  const h = harness();
  h.run("aliasEditor('t','app',null,['1'])");
  const dialog = h.app.querySelector('dialog');
  descendants(dialog)
    .find((n) => n.textContent === '添加规则')
    .onclick();
  dialog.dismiss();
  assert.ok(dialog.open);
  assert.ok(descendants(dialog).some((n) => n.textContent === '继续编辑'));
});
test('aborted routes use the same local error as stale responses', async () => {
  const h = harness(
    (path, { signal }) =>
      new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason))),
  );
  h.run('beginRoute()');
  const pending = h.run("api('/templates')");
  h.run('beginRoute()');
  await assert.rejects(pending, { name: 'AbortError', message: '页面已切换' });
});
test('weights use available versions and recalculate percentages', () => {
  const h = harness();
  h.run(
    "aliasEditor('t','app',{revision:'r',config:{alias:'prod',versions:[{version:'1',weight:1},{version:'2',weight:3}]}},['3','2','1'])",
  );
  const rows = descendants(h.app).filter((n) => n.className === 'alias-weight-row');
  assert.deepEqual(
    rows[0].querySelector('select').children.map((n) => n.value),
    ['', '3', '2', '1'],
  );
  const weight = rows[0].querySelector('input');
  assert.match(rows[0].querySelector('output').textContent, /25%/);
  weight.value = '3';
  weight.oninput();
  assert.match(rows[1].querySelector('output').textContent, /50%/);
});
test('tenant search disambiguates same ID without loading any environment', async () => {
  const calls = [];
  const h = harness(async (path) => {
    calls.push(path);
    return response({
      bindings: ['app1', 'app2'].map((template) => ({
        scope: { template, binding_id: 'user', template_ref: { alias: 'prod' } },
        phase: 'active',
      })),
      total: 2,
    });
  });
  h.run("searchBindings('t')");
  const input = descendants(h.app).find((n) => n.ariaLabel === '租户内 Binding ID');
  input.value = 'user';
  assert.equal(calls.length, 0);
  await input.parent.onsubmit({ preventDefault() {} });
  assert.equal(calls.length, 1);
  assert.match(calls[0], /bindings\?binding_id=user/);
  assert.equal(h.app.querySelectorAll('a').length, 2);
});
test('a unique tenant result preserves the exact Binding ID through search, navigation and detail', async () => {
  for (const id of ['user:a/中文%2F', ' user ']) {
    const calls = [];
    const binding = { scope: { template: 'demo', binding_id: id, template_ref: { version: '3' } } };
    const h = harness(async (path) => {
      if (path.endsWith('/session'))
        return response({ role: 'tenant_admin', subject_id: 't', landing_path: '/tenants/t/templates' });
      if (path.includes('/bindings')) calls.push(path);
      return response(path.includes('/bindings?') ? { bindings: [binding] } : { binding });
    });
    h.run("searchBindings('t')");
    const input = descendants(h.app).find((n) => n.ariaLabel === '租户内 Binding ID');
    input.value = id;
    await input.parent.onsubmit({ preventDefault() {} });
    assert.equal(new URLSearchParams(calls[0].split('?')[1]).get('binding_id'), id);
    const path = '/tenants/t/bindings/demo/versions/3/' + encodeURIComponent(id);
    assert.equal(h.context.location.hash, '#' + path);
    await h.run('route()');
    assert.equal(calls[1], '/api/console/v1' + path);
  }
});
test('empty binding catalog shows a single empty state and the normal page sizes', async () => {
  const h = harness(async () => response({ bindings: [] }));
  h.app.replaceChildren();
  await h.run("list(app,'/bindings','bindings',['Binding'],v=>[v])");
  assert.equal(descendants(h.app).filter((n) => n.textContent === '暂无 Binding').length, 1);
  assert.deepEqual(
    h.app.querySelectorAll('option').map((o) => o.value),
    ['10', '20', '50', '100'],
  );
});
test('cancelling refresh preserves the open terminal and data cache', () => {
  const h = harness();
  h.context.confirm = () => false;
  h.run(
    "terminal={active:()=>true,close:()=>{throw Error('unexpected close')}};versionCatalogs.set('example',{});document.querySelector('#refresh').onclick()",
  );
  assert.equal(h.run("versionCatalogs.has('example')"), true);
});
test('only the most recent copy starts a label reset timer', async () => {
  const h = harness();
  h.context.navigator.clipboard = { writeText: async () => {} };
  const timers = new Map();
  let id = 0;
  h.context.setTimeout = (fn) => {
    timers.set(++id, fn);
    return id;
  };
  h.context.clearTimeout = (n) => timers.delete(n);
  const button = h.run("copyValue('demo')");
  await button.onclick();
  await button.onclick();
  assert.equal(timers.size, 1);
  assert.equal(button.textContent, '已复制');
  timers.get(2)();
  assert.equal(button.textContent, '复制 ID');
});
test('login displays the server retry delay', async () => {
  const h = harness(async () => ({
    ok: false,
    status: 429,
    headers: { get: (k) => (k === 'Retry-After' ? '17' : null) },
    json: async () => ({ error: { kind: 'login_rate_limited' } }),
  }));
  h.app.querySelector('input').value = 'operator';
  await h.app.querySelector('form').onsubmit({ preventDefault() {} });
  assert.ok(descendants(h.app).some((n) => n.textContent.includes('17 秒后')));
});
test('terminal shows the specific input overflow reason on close', () => {
  const h = terminalHarness();
  h.open();
  h.sockets[0].onmessage({ data: JSON.stringify({ type: 'closed', reason: 'terminal_input_overflow' }) });
  assert.ok(descendants(h.context.parent).some((n) => n.textContent.includes('输入缓冲区已满')));
});
test('stalled login aborts, clears credentials and can be retried without automatic resubmission', async () => {
  let timeout,
    calls = 0;
  const h = harness(async (_url, { signal }) => {
    if (++calls > 1) return response({ role: 'tenant_admin', landing_path: '#/tenants/demo/templates' });
    return new Promise((_, reject) => {
      signal.addEventListener('abort', () => reject(signal.reason), { once: true });
    });
  });
  h.context.setTimeout = (fn, ms) => {
    assert.equal(ms, 10000);
    timeout = fn;
    return 1;
  };
  h.context.clearTimeout = () => {
    timeout = undefined;
  };
  const form = h.app.querySelector('form');
  const [account, token] = form.querySelectorAll('input');
  const submit = form.querySelector('button');
  account.value = 'demo';
  token.value = 'example';
  const pending = form.onsubmit({ preventDefault() {} });
  assert.equal(submit.disabled, true);
  assert.equal(typeof timeout, 'function');
  timeout();
  await pending;
  assert.equal(timeout, undefined);
  assert.equal(submit.disabled, false);
  assert.equal(account.value, 'demo');
  assert.equal(token.value, '');
  assert.ok(descendants(h.app).some((n) => n.textContent.includes('登录请求超时')));
  assert.equal(calls, 1);
  token.value = 'example';
  await form.onsubmit({ preventDefault() {} });
  assert.equal(calls, 2);
  assert.equal(h.context.location.hash, '#/tenants/demo/templates');
  assert.equal(timeout, undefined);
});
test('leaving login cancels the request without showing a timeout', async () => {
  const h = harness(
    async (_url, { signal }) =>
      new Promise((_, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      }),
  );
  const form = h.app.querySelector('form');
  const pending = form.onsubmit({ preventDefault() {} });
  h.run('beginRoute()');
  await pending;
  assert.equal(form.querySelector('button').disabled, false);
  assert.ok(!descendants(h.app).some((n) => n.textContent.includes('登录请求超时')));
});
test('invalid responses never show raw proxy errors and oversized URL pages are bounded', async () => {
  let url;
  const h = harness(async (path) => {
    url = path;
    return {
      ok: false,
      status: 502,
      json: async () => {
        throw new SyntaxError('unexpected <html>');
      },
    };
  });
  await assert.rejects(
    h.run("list(app,'/templates','templates',[],()=>[],new URLSearchParams('page_size=999999'))"),
    { kind: 'invalid_response', message: /502/ },
  );
  assert.equal(url, '/api/console/v1/templates?page_size=100');
});
test('timeout while reading a write response reports uncertainty and never retries', async () => {
  let timeout,
    calls = 0;
  const h = harness(async (_path, { signal }) => {
    calls++;
    return {
      ok: true,
      status: 200,
      json: () => new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason))),
    };
  });
  h.context.setTimeout = (fn) => {
    timeout = fn;
    return 1;
  };
  const pending = h.run("api('/templates',{method:'POST'})");
  await new Promise(setImmediate);
  timeout();
  await assert.rejects(pending, /结果未知/);
  assert.equal(calls, 1);
});
test('terminal rejects non-text output and drops its handle', () => {
  const h = terminalHarness();
  h.open();
  h.sockets[0].onmessage({ data: JSON.stringify({ type: 'output', data: 42 }) });
  assert.equal(h.run('terminal'), null);
});
test('invalid weights do not show a misleading percentage', () => {
  const h = harness();
  h.run("aliasEditor('t','app')");
  const row = descendants(h.app).find((n) => n.className === 'alias-weight-row');
  const weight = row.querySelector('input');
  weight.value = '-3';
  weight.oninput();
  assert.match(row.querySelector('output').textContent, /权重无效/);
});

test('pause deadline covers the server checkpoint budget', async () => {
  const h = harness(async () => response({}));
  let budget;
  h.context.setTimeout = (_fn, ms) => {
    budget = ms;
    return 1;
  };
  await h.run("api('/bindings/test/environment/current/pause',{method:'POST'})");
  assert.ok(budget >= 180000);
});

test('binding conflicts and unconfirmed receipts prevent a second delete', async () => {
  for (const [status, kind] of [
    [409, 'binding_delete_conflict'],
    [503, 'upstream_request_failed'],
    [502, 'upstream_response_invalid'],
    [200, 'unknown'],
    [200, undefined],
  ]) {
    let calls = 0;
    const h = harness(async () => {
      calls++;
      return status === 200 ? response({ status: kind }) : errorResponse(status, kind, '请刷新核实');
    });
    h.run("bindingDeleteModal('t','demo','versions','1',{scope:{binding_id:'b'},generation:'1'},()=>{})");
    const dialog = h.app.querySelector('dialog');
    const field = dialog.querySelector('input');
    field.value = 'b';
    field.oninput();
    const remove = descendants(dialog).find((n) => n.textContent === '确认强制删除');
    await remove.onclick();
    assert.ok(dialog.open);
    assert.ok(
      descendants(dialog).some((n) => n.textContent.includes(status === 200 ? '删除结果未知' : '请刷新核实')),
    );
    field.oninput();
    assert.ok(remove.disabled);
    await remove.onclick();
    assert.equal(calls, 1);
  }
});
