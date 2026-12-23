import {
  app,
  directoryQuery,
  rememberQuery,
  validBindingId,
  enc,
  node,
  link,
  button,
  section,
  failure,
  actor,
  nav,
} from './ui.js';
import { terminal } from './terminal.js';
import {
  session,
  versionCatalogs,
  workspaceDirectory,
  expireSession,
  api,
  login,
  rememberDirectory,
  beginRoute,
  epoch,
} from './api.js';
import { newTemplateDraft, publishEditor } from './editor.js';
import { binding } from './bindings.js';
import { list } from './catalog.js';
import { template } from './workspace.js';
let lastRoutePath;
async function workspaceNavigation(t, name, bindingId) {
  nav.hidden = false;
  nav.className = 'workspace-nav';
  const brand = link(
    'Agent DX',
    session.role === 'platform_admin' ? '/tenants' : `/tenants/${enc(t)}/templates`,
  );
  brand.className = 'nav-brand';
  brand.append(node('span', 'CONSOLE'));
  nav.append(brand, node('p', '工作空间', { className: 'nav-label' }));
  if (session.role === 'platform_admin') {
    const all = link('租户目录', '/tenants');
    all.className = 'nav-item' + (!t ? ' is-active' : '');
    if (!t) all.ariaCurrent = 'page';
    nav.append(all);
  }
  const breadcrumbs = document.querySelector('#breadcrumbs');
  breadcrumbs.replaceChildren();
  if (t) {
    const select = node('select', undefined, { ariaLabel: '切换租户', className: 'tenant-switch', value: t });
    select.append(node('option', t, { value: t }));
    select.onchange = () => {
      if (select.value !== t) location.hash = `/tenants/${enc(select.value)}/templates`;
    };
    if (session.role === 'platform_admin') nav.append(select);
    else nav.append(node('strong', session.tenant_display_name || t, { className: 'nav-tenant' }));
    const templatesLink = link('模板管理', `/tenants/${enc(t)}/templates`);
    templatesLink.className = 'nav-item is-active';
    templatesLink.ariaCurrent = 'page';
    nav.append(templatesLink);
    const tenantLink = link(session.tenant_display_name || t, `/tenants/${enc(t)}/templates`);
    tenantLink.title = t;
    breadcrumbs.append(tenantLink, node('span', '/'), node('strong', name || '模板目录'));
    if (bindingId) breadcrumbs.append(node('span', '/'), node('strong', `Binding · ${bindingId}`));
    const search = button('查找 Binding', () => {
      closeMenu();
      searchBindings(t);
    });
    search.className = 'nav-item nav-search';
    nav.append(search);
    if (session.role === 'platform_admin') {
      const current = epoch;
      try {
        if (!workspaceDirectory) {
          let token;
          const entries = [],
            seen = new Set();
          do {
            const query = new URLSearchParams({ page_size: '100' });
            if (token) query.set('page_token', token);
            const page = await api('/tenants?' + query);
            entries.push(...(page.tenants || []));
            token = page.next_page_token;
            if (token && seen.has(token)) throw new Error('租户分页游标重复');
            if (token) seen.add(token);
          } while (token);
          rememberDirectory(entries);
        }
        if (current !== epoch) return;
        tenantLink.textContent = workspaceDirectory.find((v) => v.tenant_id === t)?.display_name || t;
        select.replaceChildren(
          ...workspaceDirectory.map((v) =>
            node('option', v.display_name ? `${v.display_name} · ${v.tenant_id}` : v.tenant_id, {
              value: v.tenant_id,
            }),
          ),
        );
        select.value = t;
      } catch (error) {
        if (error.name !== 'AbortError') {
          select.title = '暂时无法加载租户切换列表，可返回租户目录重试';
        }
      }
    }
  } else breadcrumbs.append(node('strong', '租户目录'));
  if (session.expires_at)
    nav.append(
      node(
        'div',
        '会话到期 ' +
          new Date(session.expires_at * 1000).toLocaleString('zh-CN', {
            month: 'numeric',
            day: 'numeric',
            hour: '2-digit',
            minute: '2-digit',
          }),
        { className: 'nav-footer' },
      ),
    );
}
function searchBindings(t) {
  const dialog = node('dialog', undefined, {
    className: 'version-dialog search-dialog',
    ariaLabel: '查找 Binding',
  });
  const header = node('div', undefined, { className: 'version-dialog-header' });
  const form = node('form', undefined, { className: 'tenant-filters' }),
    input = node('input', undefined, {
      placeholder: '完整 Binding ID',
      ariaLabel: '租户内 Binding ID',
      required: true,
    });
  const submit = node('button', '查询', { type: 'submit', className: 'tenant-search' });
  const body = node('div', undefined, { className: 'version-dialog-body tenant-panel' }),
    results = node('div');
  header.append(
    node('h2', '查找 Binding'),
    button('关闭', () => dialog.close()),
  );
  form.append(input, submit);
  body.append(form, results);
  dialog.append(header, body);
  form.onsubmit = async (event) => {
    event.preventDefault();
    const id = input.value;
    if (!id.trim() || submit.disabled) return;
    results.replaceChildren();
    submit.disabled = true;
    try {
      const query = new URLSearchParams({ binding_id: id });
      const page = await list(
        results,
        `/tenants/${enc(t)}/bindings`,
        'bindings',
        ['模板', '引用', 'Binding ID'],
        (v) => {
          const { template, template_ref: ref, binding_id } = v.scope;
          const kind = ref.alias ? 'aliases' : 'versions',
            name = ref.alias || ref.version;
          return [
            template,
            (ref.alias ? '别名 ' : '版本 ') + name,
            link(
              binding_id,
              `/tenants/${enc(t)}/bindings/${enc(template)}/${kind}/${enc(name)}/${enc(binding_id)}`,
            ),
          ];
        },
        query,
      );
      if (dialog.open && page?.bindings.length === 1 && !page.next_page_token) {
        const target = results.querySelector('a');
        dialog.close();
        location.hash = target.getAttribute?.('href') || target.href;
      }
    } catch (error) {
      failure(results, error);
    } finally {
      submit.disabled = false;
    }
  };
  dialog.onclose = () => dialog.remove();
  app.append(dialog);
  dialog.showModal();
  input.focus?.();
}
async function tenants() {
  app.className = 'tenant-page';
  const heading = node('div', undefined, { className: 'tenant-heading' }),
    intro = node('div');
  intro.append(
    node('p', 'WORKSPACE DIRECTORY', { className: 'workspace-eyebrow' }),
    node('h1', '租户工作空间'),
    node('p', '选择一个租户，管理模板、版本与运行环境。', { className: 'workspace-description' }),
  );
  heading.append(intro, node('span', '平台管理视图', { className: 'workspace-context' }));
  app.append(heading);
  const area = section('租户目录');
  area.className = 'tenant-panel directory-panel';
  area.append(node('p', '按租户 ID 或名称筛选，快速定位工作空间。', { className: 'workspace-description' }));
  const form = node('form', undefined, { className: 'tenant-filters' }),
    inputs = {};
  for (const [name, title, placeholder] of [
    ['tenant_id', '租户 ID', '输入完整租户 ID'],
    ['name', '租户名称', '搜索租户名称'],
  ]) {
    const label = node('label', title),
      input = node('input', undefined, { name, placeholder, value: directoryQuery().get(name) || '' });
    inputs[name] = input;
    label.append(input);
    form.append(label);
  }
  const submit = node('button', '查询租户', { type: 'submit', className: 'tenant-search' }),
    reset = node('button', '重置', { type: 'button' }),
    status = node('p', '', { className: 'tenant-status', role: 'status' });
  form.append(submit, reset);
  area.append(form, status);
  const load = (query) =>
    list(
      area,
      '/tenants',
      'tenants',
      ['租户 ID', '租户名称', '操作'],
      (t) => {
        const identity = node('span', t.tenant_id, { className: 'tenant-id' }),
          name = node('div', undefined, { className: 'tenant-name' }),
          enter = link('进入工作空间 →', `/tenants/${enc(t.tenant_id)}/templates`);
        name.append(
          node('span', (t.display_name || t.tenant_id).slice(0, 1).toUpperCase(), {
            className: 'tenant-avatar',
          }),
          node('strong', t.display_name || t.tenant_id),
        );
        enter.className = 'tenant-enter';
        return [identity, name, enter];
      },
      query,
    );
  const search = async (query) => {
    if (submit.disabled) return;
    submit.disabled = true;
    submit.textContent = '正在查询…';
    status.textContent = '';
    try {
      await load(query);
    } catch (error) {
      if (error.name !== 'AbortError') status.textContent = '租户目录暂时无法加载，请重新查询。';
    } finally {
      submit.disabled = false;
      submit.textContent = '查询租户';
    }
  };
  form.onsubmit = (e) => {
    e.preventDefault();
    const query = new URLSearchParams();
    for (const [name, input] of Object.entries(inputs))
      if (input.value.trim()) query.set(name, input.value.trim());
    rememberQuery(query);
    return search(query);
  };
  reset.onclick = () => {
    for (const input of Object.values(inputs)) input.value = '';
    rememberQuery(new URLSearchParams());
    return search(new URLSearchParams());
  };
  const initial = new URLSearchParams();
  for (const key of ['tenant_id', 'name'])
    if (directoryQuery().has(key)) initial.set(key, directoryQuery().get(key));
  await search(initial);
}
async function templates(t) {
  const tenant = await api(`/tenants/${enc(t)}`);
  document.title = `/${t}/模板`;
  app.className = 'tenant-page template-page';

  const heading = node('div', undefined, { className: 'tenant-heading' }),
    intro = node('div'),
    context = node('span', t, { className: 'workspace-context' });
  const create = button('创建模板', () => publishEditor(t, null, newTemplateDraft()));
  create.className = 'template-create';
  const actions = node('div', undefined, { className: 'template-heading-actions' });
  actions.append(context, create);
  intro.append(
    node('p', 'TEMPLATE LIBRARY', { className: 'workspace-eyebrow' }),
    node('h1', '模板工作空间'),
    node('p', '管理不可变版本与别名，查看模板关联的运行环境。', { className: 'workspace-description' }),
  );
  heading.append(intro, actions);
  app.append(heading);
  const area = section('模板目录');
  area.className = 'tenant-panel directory-panel';
  area.append(
    node('p', '搜索模板名称，进入工作空间查看版本、别名与绑定。', { className: 'workspace-description' }),
  );
  const form = node('form', undefined, { className: 'tenant-filters' }),
    label = node('label', '模板名称'),
    input = node('input', undefined, {
      name: 'name',
      value: directoryQuery().get('name') || '',
      placeholder: '搜索模板名称…',
    }),
    submit = node('button', '查询模板', { type: 'submit', className: 'tenant-search' }),
    reset = node('button', '重置', { type: 'button' }),
    status = node('p', '', { className: 'tenant-status', role: 'status' });
  label.append(input);
  form.append(label, submit, reset);
  area.append(form, status);
  const load = async (query) => {
    if (submit.disabled) return;
    submit.disabled = true;
    submit.textContent = '正在查询…';
    status.textContent = '';
    try {
      await list(
        area,
        `/tenants/${enc(t)}/templates`,
        'templates',
        ['模板名称', '最新版本 / 资源', '操作'],
        (v) => {
          const identity = node('div', undefined, { className: 'tenant-name' }),
            summary = v.configuration_summary,
            version = node(
              'span',
              summary
                ? `${v.name}:${v.latest_version} · CPU ${summary.cpu_millis}m · 内存 ${summary.memory_mib} MiB · 服务 ${summary.service_count} 个`
                : `v${v.latest_version || '—'}`,
            ),
            url =
              `/tenants/${enc(t)}/templates/${enc(v.name)}` +
              (v.latest_version ? `?kind=versions&ref=${enc(v.latest_version)}` : ''),
            enter = link('管理模板 →', url);
          identity.append(node('span', 'T', { className: 'tenant-avatar' }), link(v.name, url));
          enter.className = 'tenant-enter';
          return [identity, version, enter];
        },
        query,
      );
    } catch (error) {
      if (error.name !== 'AbortError')
        status.textContent =
          error.kind === 'console_rate_limited'
            ? error.message
            : '模板目录暂时无法加载，请检查上游服务后重新查询。';
    } finally {
      submit.disabled = false;
      submit.textContent = '查询模板';
    }
  };
  form.onsubmit = (e) => {
    e.preventDefault();
    const query = new URLSearchParams();
    if (input.value.trim()) query.set('name', input.value.trim());
    rememberQuery(query);
    return load(query);
  };
  reset.onclick = () => {
    input.value = '';
    rememberQuery(new URLSearchParams());
    return load(new URLSearchParams());
  };
  context.textContent = tenant.display_name || t;
  const initial = new URLSearchParams();
  if (input.value) initial.set('name', input.value);
  await load(initial);
}
async function route() {
  closeMenu();
  beginRoute();
  app.replaceChildren();
  nav.replaceChildren();
  nav.hidden = true;
  document.querySelector('#menu').ariaExpanded = 'false';
  const routePath = location.hash.split('?')[0];
  if (routePath !== lastRoutePath) window.scrollTo?.({ top: 0, behavior: 'instant' });
  lastRoutePath = routePath;
  const currentRoute = epoch,
    loading = node('div', '正在加载工作空间…', { className: 'route-loading', role: 'status' });
  app.append(loading);
  app.ariaBusy = 'true';
  let parts = [],
    search = '',
    valid = false;
  const raw = location.hash.slice(1);
  try {
    const split = raw.indexOf('?'),
      path = split < 0 ? raw : raw.slice(0, split);
    search = split < 0 ? '' : raw.slice(split + 1);
    parts = path.slice(1).split('/').map(decodeURIComponent);
    valid =
      path.startsWith('/') &&
      parts.every((part, index) =>
        index === 6 && parts[2] === 'bindings' ? validBindingId(part) : part && !/[\/\x00-\x1f]/.test(part),
      ) &&
      ((parts[0] === 'login' && parts.length === 1) ||
        (parts[0] === 'tenants' &&
          (parts.length === 1 ||
            (parts[2] === 'templates' && [3, 4].includes(parts.length)) ||
            (parts[2] === 'bindings' && parts.length === 7 && ['versions', 'aliases'].includes(parts[4])))));
  } catch {
    valid = false;
  }
  const redirect = (path) => {
    const target = '#' + path.replace(/^#+/, '');
    if (location.replace) location.replace(target);
    else location.hash = target;
  };
  try {
    if (valid && parts[0] === 'login') {
      login();
      return;
    }
    app.className = 'tenant-page';
    document.querySelector('#logout').hidden = false;
    await api('/session');
    if (!valid) {
      redirect(session.landing_path);
      return;
    }
    actor.textContent = `${session.subject_id} · ${session.role === 'platform_admin' ? '平台管理员' : '租户管理员'}`;
    const t = parts[1];
    void workspaceNavigation(t, parts[3], parts[6]);
    if (!t) {
      await tenants();
      return;
    }
    if (parts[2] === 'templates') {
      if (parts[3]) await template(t, parts[3], new URLSearchParams(search));
      else await templates(t);
    } else await binding(t, ...parts.slice(3));
  } catch (error) {
    if (!valid && error.name === 'AbortError' && !session) {
      redirect('/login');
      return;
    }
    failure(app, error);
    if (error.name !== 'AbortError') app.append(button('重新加载', () => route()));
  } finally {
    loading.remove();
    if (currentRoute === epoch) app.ariaBusy = 'false';
  }
}
document.querySelector('#logout').onclick = async () => {
  const control = document.querySelector('#logout');
  if (control.disabled) return;
  control.disabled = true;
  try {
    await api('/session', { method: 'DELETE' });
    expireSession('已安全退出，请重新登录。');
  } catch (error) {
    if (error.name !== 'AbortError') failure(app, new Error('退出请求未完成，请重试。'));
  } finally {
    control.disabled = false;
  }
};
document.querySelector('#refresh').onclick = () => {
  if (terminal?.active() && !confirm('刷新会断开当前终端连接，确定继续？')) return;
  versionCatalogs.clear();
  rememberDirectory(undefined);
  return route();
};
const menu = document.querySelector('#menu'),
  overlay = document.querySelector('#nav-overlay');
function closeMenu() {
  nav.className = (nav.className || '').replace(' is-open', '');
  menu.ariaExpanded = 'false';
  overlay.hidden = true;
}
overlay.onclick = closeMenu;
menu.onclick = () => {
  if (nav.className.includes('is-open')) return closeMenu();
  nav.className = 'workspace-nav is-open';
  menu.ariaExpanded = 'true';
  overlay.hidden = false;
};
window.addEventListener?.('keydown', (event) => {
  if (event.key === 'Escape' && menu.ariaExpanded === 'true') {
    closeMenu();
    menu.focus?.();
  }
});
window.addEventListener('hashchange', route);
route();
