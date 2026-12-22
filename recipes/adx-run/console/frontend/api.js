import { app, node, actor, nav, base } from './ui.js';
import { closeTerminal } from './terminal.js';
let session,
  epoch = 0,
  controller;
let expiryTimer;
let loginNotice = '';
const versionCatalogs = new Map();
let workspaceDirectory;
async function versionCatalog(path) {
  const cached = versionCatalogs.get(path);
  if (cached && Date.now() - cached.time < 60000) return cached.versions;
  const versions = [],
    seen = new Set();
  let token;
  do {
    const q = new URLSearchParams({ page_size: '100' });
    if (token) q.set('page_token', token);
    const page = await api(`${path}/versions?${q}`);
    versions.push(...(page.versions || []));
    token = page.next_page_token;
    if (token && seen.has(token)) throw new Error('版本分页游标重复，请重试');
    if (token) seen.add(token);
  } while (token);
  versionCatalogs.set(path, { time: Date.now(), versions });
  return versions;
}
function expireSession(message = '登录已过期，请重新登录。') {
  clearTimeout(expiryTimer);
  beginRoute();
  session = null;
  versionCatalogs.clear();
  workspaceDirectory = undefined;
  loginNotice = message;
  nav.replaceChildren();
  actor.textContent = '';
  location.hash = '/login';
  login();
}
function setSession(value) {
  if (session && (session.subject_id !== value.subject_id || session.role !== value.role)) {
    versionCatalogs.clear();
    workspaceDirectory = undefined;
  }
  session = value;
  clearTimeout(expiryTimer);
  if (value.expires_at)
    expiryTimer = setTimeout(expireSession, Math.max(0, value.expires_at * 1000 - Date.now()));
  return value;
}
function routeChanged() {
  const error = new Error('页面已切换');
  error.name = 'AbortError';
  return error;
}
async function api(path, options = {}) {
  if (path.includes('/aliases?')) {
    const [target, raw] = path.split('?'),
      query = new URLSearchParams(raw);
    if (query.has('alias')) {
      query.set('name', query.get('alias'));
      query.delete('alias');
      path = target + '?' + query;
    }
  }
  const requestEpoch = epoch;
  const loginRequest = path === '/session' && options.method === 'POST';
  const routeSignal = controller?.signal,
    attempt = new AbortController();
  const cancel = () => attempt.abort();
  routeSignal?.addEventListener('abort', cancel, { once: true });
  const budget = path === '/session' ? 10_000 : path.endsWith('/pause') ? 180_000 : 60_000;
  const timeout = setTimeout(cancel, budget);
  let response, data;
  try {
    response = await fetch(base + path, {
      credentials: 'same-origin',
      ...options,
      signal: attempt.signal,
      headers: { 'content-type': 'application/json', ...options.headers },
    });
    data = response.status === 204 ? null : await response.json();
  } catch (error) {
    if (routeSignal?.aborted || requestEpoch !== epoch) throw routeChanged();
    const write = options.method && options.method !== 'GET' && !loginRequest;
    const invalid = error.name === 'SyntaxError';
    const timedOut = attempt.signal.aborted;
    const reason = timedOut
      ? '请求超时'
      : invalid
        ? `服务响应格式异常（HTTP ${response.status}）`
        : '网络连接中断';
    const failure = new Error(reason + (write ? '，操作结果未知，请刷新核实。' : '，请稍后重试。'));
    failure.kind = timedOut ? 'request_timeout' : invalid ? 'invalid_response' : 'network_error';
    throw failure;
  } finally {
    clearTimeout(timeout);
    routeSignal?.removeEventListener('abort', cancel);
  }
  if (requestEpoch !== epoch) throw routeChanged();
  if (!response.ok) {
    const error = new Error(data?.error?.message || '请求失败');
    error.kind = data?.error?.kind;
    error.status = response.status;
    if (error.kind === 'login_rate_limited') {
      const delay = Number(response.headers?.get('Retry-After'));
      error.message =
        Number.isSafeInteger(delay) && delay > 0
          ? '登录过于频繁，请在 ' + delay + ' 秒后重试。'
          : '登录过于频繁，请稍后再试。';
    }
    if (response.status === 401 && !loginRequest) {
      expireSession();
      error.name = 'AbortError';
    }
    throw error;
  }
  if (path === '/session' && data) setSession(data);
  return data;
}
function login() {
  document.title = 'ADX 管理台';
  app.replaceChildren();
  app.className = 'login-page';
  nav.hidden = true;
  actor.textContent = '';
  document.querySelector('#breadcrumbs').replaceChildren();
  document.querySelector('#logout').hidden = true;
  const shell = node('div', undefined, { className: 'login-shell' }),
    brand = node('aside', undefined, { className: 'login-brand' });
  const lockup = node('div', undefined, { className: 'login-lockup' }),
    wordmark = node('div', 'Agent DX', { className: 'login-wordmark' });
  wordmark.append(node('span', 'CONSOLE'));
  lockup.append(node('span', 'A', { className: 'login-monogram' }), wordmark);
  const story = node('div', undefined, { className: 'login-story' }),
    headline = node('h2', '从模板发布\n到运行状态。', { className: 'brand-headline' });
  headline.append(node('span', '尽在掌握。'));
  story.append(
    node('div', 'YOUR AGENTS, IN VIEW', { className: 'brand-eyebrow' }),
    headline,
    node('p', '查询版本，管理别名，查看每个 AgentBinding\n及其关联 Environment 的当前状态。', {
      className: 'brand-description',
    }),
  );
  const flow = node('div', undefined, { className: 'brand-flow' });
  for (const [index, text] of ['Template', 'AgentBinding', 'Environment'].entries()) {
    if (index) flow.append(node('i', '→'));
    flow.append(node('span', text));
  }
  story.append(flow);
  brand.append(lockup, story, node('div', 'Agent DX administration', { className: 'brand-footer' }));
  const area = node('section', undefined, { className: 'login-card' }),
    form = node('form'),
    kind = node('select', undefined, { id: 'login-kind', value: 'tenant_admin' }),
    id = node('input', undefined, {
      id: 'login-id',
      placeholder: '请输入管理员或租户 ID',
      required: true,
      autocomplete: 'username',
    }),
    token = node('input', undefined, {
      id: 'login-token',
      placeholder: '请输入管理凭据',
      type: 'password',
      required: true,
      autocomplete: 'current-password',
    }),
    submit = node('button', '登录管理台', { type: 'submit', className: 'login-submit' }),
    notice = node('p', loginNotice, { className: 'login-notice', role: 'status' });
  area.append(
    node('p', 'WORKSPACE ACCESS', { className: 'login-eyebrow' }),
    node('h1', '进入管理台'),
    node('p', '使用您的管理身份，连接 Agent DX 工作空间。', { className: 'login-subtitle' }),
    notice,
  );
  for (const [value, text] of [
    ['tenant_admin', '租户管理员'],
    ['platform_admin', '平台管理员'],
  ])
    kind.append(node('option', text, { value }));
  for (const [text, input] of [
    ['登录身份', kind],
    ['账号 ID', id],
    ['管理凭据', token],
  ]) {
    const label = node('label', text, { htmlFor: input.id });
    form.append(label, input);
  }
  form.append(submit);
  form.onsubmit = async (e) => {
    e.preventDefault();
    if (submit.disabled) return;
    submit.disabled = true;
    submit.textContent = '正在验证身份…';
    notice.textContent = '';
    notice.className = 'login-notice';
    try {
      const body = {
        login_type: kind.value,
        token: token.value,
        [kind.value === 'platform_admin' ? 'admin_id' : 'tenant_id']: id.value.trim(),
      };
      session = await api('/session', { method: 'POST', body: JSON.stringify(body) });
      loginNotice = '';
      token.value = '';
      location.hash = session.landing_path;
    } catch (error) {
      if (error.kind === 'request_timeout') {
        notice.className = 'login-notice is-error';
        notice.textContent = '登录请求超时，请检查网络后重新输入管理凭据并登录。';
      } else if (error.name !== 'AbortError') {
        notice.className = 'login-notice is-error';
        notice.textContent =
          error.kind === 'login_rate_limited'
            ? error.message
            : error.kind === 'invalid_credentials'
              ? '账号或管理凭据不正确，请检查后重试。'
              : error.kind === 'origin_forbidden'
                ? '访问地址与服务配置不一致，请联系管理员。'
                : '登录暂未成功，请检查网络或稍后重试。';
      }
    } finally {
      token.value = '';
      submit.disabled = false;
      submit.textContent = '登录管理台';
    }
  };
  area.append(form, node('p', '管理凭据仅用于身份验证，请妥善保管。', { className: 'login-footnote' }));
  shell.append(brand, area);
  app.append(shell);
}

function rememberDirectory(entries) {
  workspaceDirectory = entries;
}
function beginRoute() {
  epoch++;
  controller?.abort();
  controller = new AbortController();
  closeTerminal();
}

export {
  api,
  beginRoute,
  epoch,
  expireSession,
  login,
  rememberDirectory,
  session,
  versionCatalog,
  versionCatalogs,
  workspaceDirectory,
};
