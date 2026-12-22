import { node, button, emptyState, failure, table, guarded, base } from './ui.js';
import { api } from './api.js';
async function files(parent, path, context) {
  const loading = node('p', '正在获取挂载目录…', { role: 'status' });
  parent.append(loading);
  const mounts = await api(path + '/files/mounts?' + context).finally(() => loading.remove());
  parent.append(node('h3', '共享存储只读'));
  if (!mounts.mounts.length) parent.append(emptyState('没有可浏览的授权目录', '请检查存储卷及挂载映射。'));
  for (const mount of mounts.mounts) {
    if (mount.availability !== 'available') {
      parent.append(node('p', `${mount.target}: ${mount.availability}`));
      continue;
    }
    const area = node('div'),
      previewArea = node('div');
    let previewSequence = 0;
    parent.append(area);
    const show = async (relative) => {
      const ticket = ++previewSequence;
      previewArea.replaceChildren();
      area.replaceChildren(node('h4', mount.target));
      const toolbar = node('form', undefined, { className: 'binding-file-toolbar' }),
        root = node('input', undefined, { value: mount.target, readOnly: true }),
        relativePath = node('input', undefined, { value: relative, placeholder: '相对授权根的目录路径' }),
        rootLabel = node('label', '授权根'),
        pathLabel = node('label', '相对路径'),
        browse = node('button', '浏览', { type: 'submit' });
      rootLabel.append(root);
      pathLabel.append(relativePath);
      toolbar.append(rootLabel, pathLabel, browse);
      toolbar.onsubmit = async (event) => {
        event.preventDefault();
        if (browse.disabled) return;
        browse.disabled = true;
        try {
          await guarded(area, () => show(relativePath.value));
        } finally {
          browse.disabled = false;
        }
      };
      area.append(toolbar);
      const q = new URLSearchParams(context);
      q.set('mount_id', mount.mount_id);
      q.set('path', relative);
      q.set('mode', 'list');
      const trail = node('div', undefined, { className: 'file-trail', ariaLabel: '当前目录' });
      trail.append(button(mount.target, () => guarded(area, () => show(''))));
      const segments = relative.split('/').filter(Boolean);
      segments.forEach((part, index) =>
        trail.append(
          node('span', '/'),
          button(part, () => guarded(area, () => show(segments.slice(0, index + 1).join('/')))),
        ),
      );
      const loading = node('p', '正在读取目录…', { role: 'status' });
      area.append(trail, loading);
      const data = await api(path + '/files?' + q).finally(() => loading.remove());
      if (ticket !== previewSequence) return;
      if (!data.entries.length) {
        area.append(emptyState('目录为空', '此目录下暂时没有文件。'));
        return;
      }
      if (relative)
        area.append(
          button('返回上层', () => guarded(area, () => show(relative.split('/').slice(0, -1).join('/')))),
        );
      table(
        area,
        ['名称', '类型', '大小', '操作'],
        data.entries.map((entry) => {
          const actions = node('span'),
            child = [relative, entry.name].filter(Boolean).join('/');
          if (entry.accessible) {
            if (entry.kind === 'dir') actions.append(button('打开', () => guarded(area, () => show(child))));
            else {
              const file = new URLSearchParams(q);
              file.set('path', child);
              file.set('mode', 'read');
              actions.append(
                button('预览', async () => {
                  const sequence = ++previewSequence;
                  previewArea.replaceChildren(node('p', '正在读取预览…', { role: 'status' }));
                  try {
                    const preview = await api(path + '/files?' + file);
                    if (sequence === previewSequence) previewArea.replaceChildren(node('pre', preview.text));
                  } catch (error) {
                    if (sequence === previewSequence) {
                      previewArea.replaceChildren();
                      failure(previewArea, error);
                    }
                  }
                }),
              );
              const download = new URLSearchParams(file);
              download.delete('mode');
              actions.append(node('a', '下载', { href: base + path + '/files/download?' + download }));
            }
          }
          return [entry.name, entry.kind, entry.size, actions];
        }),
      );
      area.append(previewArea);
    };
    await show('');
  }
}

export { files };
