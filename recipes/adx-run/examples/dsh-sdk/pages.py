"""HTML pages served by the DSH SDK proxy gateway example."""

from html import escape

LOGIN_PAGE = """<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>DSH SDK 代理网关</title>
  <style>
    :root { color-scheme: light dark; font-family: system-ui, sans-serif; }
    body {
      margin: 0; min-height: 100vh; display: grid; place-items: center;
      background: light-dark(#f6f7f9, #17181c); color: light-dark(#1f2328, #eceff4);
    }
    main { width: min(360px, calc(100vw - 32px)); display: grid; gap: 18px; }
    h1 { font-size: 20px; margin: 0; }
    form {
      display: grid; gap: 10px; padding: 16px; border-radius: 10px;
      border: 1px solid light-dark(#d5d9df, #333844);
    }
    h2 { font-size: 14px; margin: 0; color: light-dark(#57606a, #aab2bf); }
    label { display: grid; gap: 4px; font-size: 13px; }
    input {
      padding: 8px 10px; border-radius: 6px; font: inherit; color: inherit;
      border: 1px solid light-dark(#c8cdd5, #3d4350); background: light-dark(#fff, #1f2228);
    }
    button {
      padding: 8px 10px; border-radius: 6px; border: 0; background: #2f6fed;
      color: #fff; font: inherit; cursor: pointer;
    }
    #error { min-height: 1.5em; margin: 0; color: #d1242f; font-size: 13px; }
  </style>
</head>
<body>
  <main>
    <h1>DeepSeek Harness SDK 代理网关</h1>
    <form id="login-form">
      <h2>登录已有账号</h2>
      <label>用户名 <input name="username" autocomplete="username" required></label>
      <label>密码 <input name="password" type="password" autocomplete="current-password" required></label>
      <button type="submit">登录</button>
    </form>
    <form id="register-form">
      <h2>注册并登录</h2>
      <label>用户名 <input name="username" autocomplete="username" required></label>
      <label>密码 <input name="password" type="password" autocomplete="new-password" required></label>
      <button type="submit">注册并登录</button>
    </form>
    <p id="error"></p>
  </main>
  <script>
    const error = document.getElementById('error');
    async function submit(path, form) {
      error.textContent = '';
      const data = new FormData(form);
      try {
        const response = await fetch(path, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ username: data.get('username'), password: data.get('password') }),
        });
        if (!response.ok) {
          let message = response.statusText;
          try { message = (await response.json()).error || message; } catch {}
          throw new Error(message);
        }
        location.href = '/';
      } catch (cause) {
        error.textContent = cause.message;
      }
    }
    document.getElementById('login-form').addEventListener('submit', (event) => {
      event.preventDefault();
      submit('/__portal/login', event.currentTarget);
    });
    document.getElementById('register-form').addEventListener('submit', (event) => {
      event.preventDefault();
      submit('/__portal/register', event.currentTarget);
    });
  </script>
</body>
</html>
"""

PORTAL_PAGE = """<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>DSH SDK 代理网关</title>
  <style>
    :root { color-scheme: light dark; font-family: system-ui, sans-serif; }
    html, body { margin: 0; height: 100%; }
    body {
      display: flex; flex-direction: column;
      background: light-dark(#f6f7f9, #17181c); color: light-dark(#1f2328, #eceff4);
    }
    header {
      display: flex; align-items: center; gap: 14px; padding: 8px 14px; font-size: 13px;
      border-bottom: 1px solid light-dark(#d5d9df, #333844);
    }
    header strong { margin-right: auto; }
    header code { color: light-dark(#57606a, #aab2bf); }
    header button {
      padding: 4px 10px; border-radius: 6px; font: inherit; color: inherit; cursor: pointer;
      border: 1px solid light-dark(#c8cdd5, #3d4350); background: transparent;
    }
    main {
      flex: 1; width: min(860px, calc(100vw - 32px)); margin: 0 auto;
      display: flex; flex-direction: column; min-height: 0;
    }
    #messages { flex: 1; overflow-y: auto; padding: 16px 0; display: flex; flex-direction: column; gap: 12px; }
    .message {
      padding: 10px 12px; border-radius: 10px; max-width: 85%; line-height: 1.5;
      white-space: pre-wrap; word-break: break-word;
    }
    .user { align-self: flex-end; background: #2f6fed; color: #fff; }
    .assistant {
      align-self: flex-start; background: light-dark(#fff, #222630);
      border: 1px solid light-dark(#d5d9df, #333844);
    }
    .assistant .tool { margin-top: 6px; font-size: 12px; color: light-dark(#57606a, #aab2bf); }
    .assistant .error { margin-top: 6px; color: #d1242f; }
    form#chat-form { display: flex; gap: 10px; padding: 12px 0; border-top: 1px solid light-dark(#d5d9df, #333844); }
    textarea {
      flex: 1; resize: vertical; min-height: 42px; max-height: 180px; padding: 8px 10px;
      border-radius: 8px; border: 1px solid light-dark(#c8cdd5, #3d4350);
      background: light-dark(#fff, #1f2228); color: inherit; font: inherit;
    }
    form#chat-form button { padding: 0 18px; }
    button:disabled { opacity: 0.6; cursor: default; }
    #status { font-size: 12px; color: light-dark(#57606a, #aab2bf); min-height: 1.4em; }
  </style>
</head>
<body data-binding="__BINDING_ID__">
  <header>
    <strong>DeepSeek Harness SDK 代理网关</strong>
    <span>用户：__USERNAME__</span>
    <code>Binding：__BINDING_ID__</code>
    <button id="new-chat" type="button">新对话</button>
    <button id="logout" type="button">退出登录</button>
  </header>
  <main>
    <div id="messages" aria-live="polite"></div>
    <div id="status"></div>
    <form id="chat-form">
      <textarea id="prompt" placeholder="输入消息，Enter 发送，Shift+Enter 换行" required></textarea>
      <button id="send" type="submit">发送</button>
    </form>
  </main>
  <script>
    const bindingId = document.body.dataset.binding;
    const storageKey = 'dsh-sdk-session-' + bindingId;
    let sessionId = localStorage.getItem(storageKey);
    const messages = document.getElementById('messages');
    const statusLine = document.getElementById('status');
    const form = document.getElementById('chat-form');
    const prompt = document.getElementById('prompt');
    const sendButton = document.getElementById('send');

    function appendMessage(role, text) {
      const element = document.createElement('div');
      element.className = 'message ' + role;
      const content = document.createElement('div');
      content.className = 'content';
      content.textContent = text;
      element.appendChild(content);
      messages.appendChild(element);
      messages.scrollTop = messages.scrollHeight;
      return element;
    }

    function addTool(assistant, event) {
      const line = document.createElement('div');
      line.className = 'tool';
      line.textContent = event.name + ' · ' + event.status + (event.error ? ' (失败)' : '');
      assistant.appendChild(line);
      messages.scrollTop = messages.scrollHeight;
    }

    function handleEvent(event, assistant, textNode) {
      if (event.type === 'session') {
        sessionId = event.sessionId;
        localStorage.setItem(storageKey, sessionId);
        return;
      }
      if (event.type === 'text') {
        textNode.appendData(event.text);
        messages.scrollTop = messages.scrollHeight;
        return;
      }
      if (event.type === 'tool' || event.type === 'subagent') {
        addTool(assistant, event);
        return;
      }
      if (event.type === 'error') {
        const errorLine = document.createElement('div');
        errorLine.className = 'error';
        errorLine.textContent = event.message || '请求失败';
        assistant.appendChild(errorLine);
        statusLine.textContent = '失败';
        return;
      }
      if (event.type === 'done') {
        statusLine.textContent = event.finishReason && event.finishReason !== 'completed'
          ? '完成（' + event.finishReason + '）'
          : '完成';
      }
    }

    async function sendMessage(message) {
      const assistant = appendMessage('assistant', '');
      const textNode = document.createTextNode('');
      assistant.querySelector('.content').appendChild(textNode);
      sendButton.disabled = true;
      statusLine.textContent = '思考中…';
      try {
        const response = await fetch('/app/api/chat', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ sessionId, message }),
        });
        if (!response.ok) {
          let detail = response.statusText;
          try { detail = (await response.json()).error || detail; } catch {}
          throw new Error(detail);
        }
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          let boundary = buffer.indexOf('\\n\\n');
          while (boundary >= 0) {
            const frame = buffer.slice(0, boundary);
            buffer = buffer.slice(boundary + 2);
            const dataLine = frame.split('\\n').find((line) => line.startsWith('data: '));
            if (dataLine) {
              handleEvent(JSON.parse(dataLine.slice(6)), assistant, textNode);
            }
            boundary = buffer.indexOf('\\n\\n');
          }
        }
      } catch (cause) {
        statusLine.textContent = '失败';
        const errorLine = document.createElement('div');
        errorLine.className = 'error';
        errorLine.textContent = cause.message;
        assistant.appendChild(errorLine);
      } finally {
        sendButton.disabled = false;
        prompt.focus();
      }
    }

    form.addEventListener('submit', (event) => {
      event.preventDefault();
      const message = prompt.value.trim();
      if (!message) return;
      prompt.value = '';
      appendMessage('user', message);
      sendMessage(message);
    });
    prompt.addEventListener('keydown', (event) => {
      if (event.key === 'Enter' && !event.shiftKey) {
        event.preventDefault();
        form.requestSubmit();
      }
    });
    document.getElementById('new-chat').addEventListener('click', () => {
      sessionId = null;
      localStorage.removeItem(storageKey);
      messages.replaceChildren();
      statusLine.textContent = '已开始新对话';
      prompt.focus();
    });
    document.getElementById('logout').addEventListener('click', async () => {
      await fetch('/__portal/logout', { method: 'POST' });
      location.href = '/';
    });
  </script>
</body>
</html>
"""


def portal_page(username: str, binding_id: str) -> str:
    """Render the logged-in chat page backed by the DSH SDK bridge."""
    return (
        PORTAL_PAGE.replace("__USERNAME__", escape(username))
        .replace("__BINDING_ID__", escape(binding_id))
    )
