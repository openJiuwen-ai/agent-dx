import { node, button, emptyState, table, guarded } from './ui.js';
import { api, rememberDirectory, epoch } from './api.js';
const listRequests = new WeakMap();
async function list(parent, path, key, columns, row, query = new URLSearchParams(), history = [], onPage) {
  if (query.has('page_size')) {
    const requested = Number(query.get('page_size'));
    query.set(
      'page_size',
      String(Number.isInteger(requested) && requested > 0 ? Math.min(requested, 100) : 50),
    );
  }
  const current = epoch,
    sequence = (listRequests.get(parent)?.sequence || 0) + 1,
    previous = listRequests.get(parent);
  previous?.loading?.remove();
  const loading = node('div', '正在加载…', { className: 'list-loading', role: 'status' });
  parent.append(loading);
  parent.ariaBusy = 'true';
  listRequests.set(parent, { sequence, area: previous?.area, loading });
  try {
    const value = await api(path + '?' + query);
    if (current !== epoch || listRequests.get(parent)?.sequence !== sequence) return;
    if (key === 'tenants' && !query.toString() && !value.next_page_token) rememberDirectory(value.tenants);
    previous?.area?.remove();
    const area = node('div', undefined, { className: 'list-result' });
    listRequests.set(parent, { sequence, area });
    parent.append(area);
    const tableView = table(area, columns, value[key].map(row));
    if (!value[key].length) {
      tableView.hidden = true;
      const title = { tenants: '暂无租户', bindings: '暂无 Binding', templates: '当前没有匹配的模板' }[key];
      if (title) area.append(emptyState(title, '请检查筛选条件或切换查询范围。'));
    }
    const rendered = onPage?.(tableView, value[key], query, value.next_page_token, () =>
      guarded(parent, () => list(parent, path, key, columns, row, query, history, onPage)),
    );
    for (const anchor of area.querySelectorAll('a')) {
      const href = anchor.getAttribute?.('href') ?? anchor.href;
      if (!href?.startsWith('#')) continue;
      const [target, raw] = href.slice(1).split('?'),
        params = new URLSearchParams(raw);
      if (key === 'bindings' && params.has('return')) {
        const [back, backRaw] = params.get('return').split('?'),
          backQuery = new URLSearchParams(backRaw);
        if (query.has('page_token')) backQuery.set('binding_page_token', query.get('page_token'));
        else backQuery.delete('binding_page_token');
        params.set('return', back + '?' + backQuery);
      } else if (key === 'versions' || key === 'aliases') {
        for (const filter of ['page_token', 'page_size', key === 'aliases' ? 'alias' : 'version']) {
          if (query.has(filter)) params.set(filter, query.get(filter));
          else params.delete(filter);
        }
      }
      anchor.href = '#' + target + (params.size ? '?' + params : '');
    }
    const footer = node('div', undefined, { className: 'list-pagination' });
    const size = Number(query.get('page_size') || 50);
    const sizes = node('select', undefined, { ariaLabel: '每页条数' });
    for (const n of [...new Set([10, 20, 50, 100, size])].sort((a, b) => a - b)) {
      sizes.append(node('option', `${n} 条 / 页`, { value: String(n) }));
    }
    sizes.value = String(size);
    const navigate = (params, stack) =>
      guarded(parent, () => list(parent, path, key, columns, row, params, stack, onPage));
    sizes.onchange = () => {
      const next = new URLSearchParams(query);
      next.set('page_size', sizes.value);
      next.delete('page_token');
      return navigate(next, []);
    };
    const previousPage = button('上一页', () =>
      navigate(new URLSearchParams(history.at(-1)), history.slice(0, -1)),
    );
    const nextPage = button('下一页', () => {
      const next = new URLSearchParams(query);
      next.set('page_token', value.next_page_token);
      return navigate(next, [...history, query.toString()]);
    });
    previousPage.disabled = !history.length;
    nextPage.disabled = !value.next_page_token;
    const pageNumber = history.length + 1,
      hasTotal = Number.isInteger(value.total);
    const count = hasTotal ? `总数 ${value.total}` : `本页 ${value[key].length} 条`;
    const position = hasTotal ? `${pageNumber} / ${Math.max(1, Math.ceil(value.total / size))}` : pageNumber;
    footer.append(
      node('span', count, { className: 'result-count' }),
      sizes,
      previousPage,
      node('span', `第 ${position} 页`),
      nextPage,
    );
    area.append(footer);
    await rendered;
    return value;
  } finally {
    loading.remove();
    if (listRequests.get(parent)?.sequence === sequence) parent.ariaBusy = 'false';
  }
}

export { list };
