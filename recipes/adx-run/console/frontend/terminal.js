import { node, button, base } from './ui.js';
import { Terminal } from '@xterm/xterm';
import { FitAddon } from '@xterm/addon-fit';
import '@xterm/xterm/css/xterm.css';
let terminal;
function closeTerminal() {
  terminal?.close();
  terminal = null;
}
function openTerminal(parent, path) {
  const [target, raw] = path.split('?'),
    query = new URLSearchParams(raw);
  query.delete('slot');
  path = target + '?' + query;
  if (terminal?.target === path && terminal.parent === parent && terminal.active()) {
    terminal.focus();
    return;
  }
  terminal?.close();
  for (const old of parent.querySelectorAll('div')) if (old.className === 'terminal-panel') old.remove();
  const panel = node('div', undefined, { className: 'terminal-panel' }),
    status = node('p', '正在连接终端…', { className: 'terminal-status', role: 'status' }),
    output = node('div', undefined, { className: 'terminal-output' }),
    controls = node('div', undefined, { className: 'binding-actions' }),
    display = new Terminal({ scrollback: 2000 }),
    fit = new FitAddon();
  let ready = false,
    disposed = false,
    fullscreen = false,
    ws,
    observer;
  const send = (frame) => {
    if (ready && ws?.readyState === 1) ws.send(JSON.stringify(frame));
  };
  const resize = () => {
    if (disposed) return;
    fit.fit();
    send({ type: 'resize', cols: display.cols, rows: display.rows });
  };
  const release = () => {
    if (disposed) return;
    fullscreen = false;
    panel.className = 'terminal-panel';
    size.textContent = '适配终端尺寸';
    disposed = true;
    if (terminal === handle) terminal = null;
    ready = false;
    observer?.disconnect();
    display.dispose();
  };
  const handle = {
    target: path,
    parent,
    active: () => !disposed,
    focus: () => display.focus?.(),
    close: () => {
      release();
      panel.remove();
      if (ws && ws.readyState < 2) ws.close();
    },
  };
  terminal = handle;
  const size = button('适配终端尺寸', () => {
    fullscreen = !fullscreen;
    panel.className = fullscreen ? 'terminal-panel is-fullscreen' : 'terminal-panel';
    size.textContent = fullscreen ? '取消适配终端尺寸' : '适配终端尺寸';
    resize();
    display.focus?.();
  });
  size.disabled = true;
  controls.append(
    button('关闭终端', () => handle.close()),
    size,
  );
  panel.append(status, output, controls);
  parent.append(panel);
  display.loadAddon(fit);
  display.open(output);
  fit.fit();
  display.onData((data) => send({ type: 'input', data }));
  display.onResize(({ cols, rows }) => send({ type: 'resize', cols, rows }));
  const fail = (message) => {
    if (disposed) return;
    status.textContent = message;
    status.className = 'terminal-status error';
    size.disabled = true;
    release();
  };
  try {
    ws = new WebSocket(`${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}${base}${path}`);
  } catch (error) {
    fail('终端连接失败，请检查网络与终端配置后重试。');
    return;
  }
  if (typeof ResizeObserver !== 'undefined') {
    observer = new ResizeObserver(resize);
    observer.observe(output);
  }
  ws.onmessage = (event) => {
    if (disposed) return;
    let frame;
    try {
      frame = JSON.parse(event.data);
      if (
        !frame ||
        typeof frame.type !== 'string' ||
        (frame.type === 'output' && typeof frame.data !== 'string')
      )
        throw new Error('invalid frame');
    } catch (error) {
      fail('终端响应格式无效，请重新连接。');
      ws.close();
      return;
    }
    if (frame.type === 'ready') {
      ready = true;
      status.textContent = '终端已连接';
      size.disabled = false;
      resize();
      display.focus?.();
    }
    if (frame.type === 'output') display.write(frame.data);
    if (frame.type === 'closed') {
      if (frame.reason === 'terminal_input_overflow') fail('终端输入缓冲区已满。请重新连接并分批粘贴。');
      else fail(`终端已关闭：${frame.reason || '连接结束'}。请重新连接。`);
      ws.close();
    }
  };
  ws.onerror = () => fail('终端连接失败，请检查终端 profile、环境内 helper 和 Gateway 连通性后重试。');
  ws.onclose = (event) => {
    if (!disposed) fail(`终端连接已断开（${event.code || '未知'}），请重新连接。`);
  };
}

export { closeTerminal, openTerminal, terminal };
