const app = document.querySelector('#app'),
  nav = document.querySelector('#nav'),
  actor = document.querySelector('#actor');
function directoryQuery() {
  return new URLSearchParams(location.hash.split('?')[1] || '');
}
function rememberQuery(query) {
  const path = location.hash.split('?')[0];
  history.replaceState(null, '', path + (query.size ? '?' + query : ''));
}
function validBindingId(id) {
  return (
    id.trim().length > 0 &&
    !/[\u0000-\u001f\u007f-\u009f]/.test(id) &&
    new TextEncoder().encode(id).length <= 512
  );
}
function copyValue(value, label = '复制 ID') {
  let timer,
    seq = 0;
  const control = button(label, async () => {
    clearTimeout(timer);
    const id = ++seq;
    try {
      if (!navigator.clipboard) throw new Error('clipboard unavailable');
      await navigator.clipboard.writeText(String(value));
      if (id !== seq) return;
      control.textContent = '已复制';
    } catch {
      if (id !== seq) return;
      control.textContent = '请手动复制';
    }
    timer = setTimeout(() => {
      control.textContent = label;
    }, 1800);
  });
  control.className = 'copy-value';
  control.ariaLabel = label;
  control.title = String(value);
  return control;
}
const enc = encodeURIComponent,
  base = '/api/console/v1';
function node(tag, text, attrs = {}) {
  const el = document.createElement(tag);
  if (text !== undefined) el.textContent = text;
  Object.assign(el, attrs);
  return el;
}
function link(text, path) {
  return node('a', text, { href: '#' + path });
}
function button(text, fn) {
  return node('button', text, { onclick: fn });
}
function emptyState(title, description) {
  const box = node('div', undefined, { className: 'template-empty' });
  box.append(node('h3', title), node('p', description));
  return box;
}
function guardEditor(dialog, submit, first, read) {
  // Compare actual draft values only on dismissal. Object key order is cosmetic.
  const snapshot = () =>
    JSON.stringify(read(), (_, value) =>
      value && typeof value === 'object' && !Array.isArray(value)
        ? Object.fromEntries(
            Object.keys(value)
              .sort()
              .map((key) => [key, value[key]]),
          )
        : value,
    );
  const original = snapshot();
  dialog.dismiss = () => {
    if (submit.disabled || dialog.querySelector('dialog')?.open) return;
    try {
      if (snapshot() === original) {
        dialog.close();
        return;
      }
    } catch {
      // Invalid JSON and unfinished form entries are unsaved edits too.
    }
    const prompt = node('dialog', undefined, {
      className: 'version-dialog discard-dialog',
      ariaLabel: '放弃未保存的更改？',
    });
    const body = node('div', undefined, { className: 'version-dialog-body' });
    body.append(node('h2', '放弃未保存的更改？'), node('p', '关闭后将丢失本次编辑的内容。'));
    const actions = node('div', undefined, { className: 'version-dialog-footer' });
    const keep = button('继续编辑', () => prompt.close());
    const discard = button('放弃更改', () => {
      prompt.close();
      dialog.close();
    });
    discard.className = 'binding-danger';
    actions.append(keep, discard);
    prompt.append(body, actions);
    prompt.onclose = () => prompt.remove();
    dialog.append(prompt);
    prompt.showModal();
    keep.focus?.();
  };
  dialog.oncancel = (event) => {
    event.preventDefault();
    dialog.dismiss();
  };
  dialog.onclose = () => dialog.remove();
  dialog.showModal();
  first?.focus?.();
}
function bindingReturn(t, name, kind, ref) {
  const expected = `/tenants/${enc(t)}/templates/${enc(name)}`,
    candidate = new URLSearchParams(location.hash.split('?')[1] || '').get('return');
  return candidate?.split('?')[0] === expected ? candidate : `${expected}?kind=${enc(kind)}&ref=${enc(ref)}`;
}
function section(title, parent = app) {
  const el = node('section');
  el.append(node('h2', title));
  parent.append(el);
  return el;
}
function failure(parent, error) {
  if (error.name !== 'AbortError')
    parent.append(node('p', `${error.message} (${error.kind || 'error'})`, { className: 'error' }));
}
function newestFirst(a, b) {
  return b.length - a.length || b.localeCompare(a);
}
function table(parent, columns, rows) {
  const t = node('table'),
    head = node('tr');
  columns.forEach((c) => {
    const th = node('th', c instanceof Node ? undefined : c);
    if (c instanceof Node) th.append(c);
    head.append(th);
  });
  t.append(head);
  for (const row of rows) {
    const tr = node('tr');
    row.onRender?.(tr);
    for (const [index, cell] of row.entries()) {
      const td = node('td');
      td.setAttribute?.('data-label', typeof columns[index] === 'string' ? columns[index] : '');
      td.append(cell instanceof Node ? cell : document.createTextNode(cell ?? '未知'));
      tr.append(td);
    }
    t.append(tr);
  }
  parent.append(t);
  return t;
}
async function guarded(parent, fn) {
  try {
    await fn();
  } catch (error) {
    failure(parent, error);
  }
}
function filters(parent, names, load) {
  const form = node('form'),
    inputs = {};
  for (const name of names) {
    const input = node('input', undefined, { placeholder: name, name });
    inputs[name] = input;
    form.append(input);
  }
  form.append(node('button', '查询', { type: 'submit' }));
  form.onsubmit = (e) => {
    e.preventDefault();
    const q = new URLSearchParams();
    for (const [key, input] of Object.entries(inputs)) if (input.value) q.set(key, input.value);
    return load(q);
  };
  parent.append(form);
  return new URLSearchParams();
}

export {
  actor,
  app,
  base,
  bindingReturn,
  button,
  copyValue,
  directoryQuery,
  emptyState,
  enc,
  failure,
  filters,
  guardEditor,
  guarded,
  link,
  nav,
  newestFirst,
  node,
  rememberQuery,
  section,
  table,
  validBindingId,
};
