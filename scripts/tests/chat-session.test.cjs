const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { test } = require('node:test');
const { createContext, runInContext } = require('node:vm');

const chat = readFileSync(join(__dirname, '../../api/chat/chat.js'), 'utf8');

function browser({ expiresAt = '2030-01-01T00:00:01Z', refreshStatuses = [] } = {}) {
  let now = Date.parse('2030-01-01T00:00:00Z');
  const sockets = [];
  const timers = new Map();
  const requests = [];
  const elements = new Map();
  const document = new EventTarget();
  document.hidden = true;
  document.getElementById = (id) => {
    if (!elements.has(id)) {
      elements.set(
        id,
        Object.assign(new EventTarget(), {
          dataset: {},
          classList: { toggle() {}, remove() {} },
          replaceChildren() {},
        }),
      );
    }
    return elements.get(id);
  };

  class WebSocket extends EventTarget {
    constructor() {
      super();
      sockets.push(this);
    }

    send(data) {
      this.auth = JSON.parse(data);
    }

    receive(frame) {
      this.dispatchEvent(new MessageEvent('message', { data: JSON.stringify(frame) }));
    }

    close() {
      this.dispatchEvent(new Event('close'));
    }
  }

  const context = createContext({
    Date: class extends Date {
      static now() {
        return now;
      }
    },
    document,
    location: { href: 'https://harbor.example/chat/' },
    WebSocket,
    URL,
    Headers,
    DOMException,
    setTimeout(callback, delay) {
      const id = Symbol();
      timers.set(id, { callback, delay });
      return id;
    },
    clearTimeout(id) {
      timers.delete(id);
    },
    setInterval() {},
    async fetch(path, options) {
      requests.push({ path, options });
      if (path !== '/v1/auth/refresh') {
        return options.headers.get('Authorization') === 'Bearer new-access'
          ? Response.json({ data: { id: 1 } })
          : new Response(null, { status: 401 });
      }
      const status = refreshStatuses.shift() ?? 200;
      return Response.json(
        {
          data: {
            access_token: 'new-access',
            refresh_token: 'new-refresh',
            expires_at: '2030-01-01T00:15:00Z',
          },
        },
        { status },
      );
    },
  });
  runInContext(chat, context);
  const session = {
    credentials: {
      access_token: 'old-access',
      refresh_token: 'old-refresh',
      expires_at: expiresAt,
    },
    cursor: 42,
    socket: null,
    delay: 1000,
  };
  context.session = session;
  runInContext('state.session = session; connect(session)', context);
  sockets[0].dispatchEvent(new Event('open'));
  sockets[0].receive({ type: 'ack', request_id: 'auth' });

  return {
    document,
    requests,
    session,
    sockets,
    expire() {
      now += 2000;
    },
    async show() {
      document.hidden = false;
      document.dispatchEvent(new Event('visibilitychange'));
      await new Promise(setImmediate);
    },
    async retry(delay = 1000) {
      const [id, timer] = [...timers].find(([, timer]) => timer.delay === delay);
      timers.delete(id);
      await timer.callback();
      await new Promise(setImmediate);
    },
    get currentSession() {
      return runInContext('state.session', context);
    },
    api() {
      return runInContext("api('/v1/users/me')", context);
    },
  };
}

test('an idle hidden tab refreshes on reconnect and resumes from its last event', async () => {
  const tab = browser();
  tab.expire();
  tab.sockets[0].close();
  await tab.retry();

  assert.deepEqual(
    tab.requests.map(({ path }) => path),
    ['/v1/auth/refresh'],
  );
  assert.deepEqual(JSON.parse(tab.requests[0].options.body), { refresh_token: 'old-refresh' });
  assert.equal(tab.sockets.length, 2);
  const socket = tab.sockets[1];
  socket.dispatchEvent(new Event('open'));
  assert.equal(socket.auth.access_token, 'new-access');
  assert.equal(socket.auth.after, 42);
  socket.receive({ type: 'ack', request_id: 'auth' });
  socket.receive({ type: 'event', event_id: 43, event: { kind: 'message.created' } });
  assert.equal(tab.session.cursor, 43);
});

test('returning to an expired tab reconnects when the old socket still appears open', async () => {
  const tab = browser();
  tab.expire();
  await tab.show();

  assert.deepEqual(
    tab.requests.map(({ path }) => path),
    ['/v1/auth/refresh'],
  );
  assert.equal(tab.sockets.length, 2);
  assert.equal(tab.session.socket, tab.sockets[1]);
});

test('a socket auth rejection triggers refresh even before the recorded expiration', async () => {
  const tab = browser({ expiresAt: '2030-01-01T00:15:00Z' });
  tab.sockets[0].receive({ type: 'error', error: { code: 'unauthorized' } });
  await tab.retry();

  assert.deepEqual(
    tab.requests.map(({ path }) => path),
    ['/v1/auth/refresh'],
  );
  assert.equal(tab.sockets.length, 2);
});

test('a rejected socket and an HTTP 401 share one refresh', async () => {
  const tab = browser({ expiresAt: '2030-01-01T00:15:00Z' });
  tab.sockets[0].receive({ type: 'error', error: { code: 'unauthorized' } });
  const [profile] = await Promise.all([tab.api(), tab.retry()]);

  assert.equal(profile.id, 1);
  assert.equal(tab.requests.filter(({ path }) => path === '/v1/auth/refresh').length, 1);
  assert.equal(tab.sockets.length, 2);
  tab.sockets[1].dispatchEvent(new Event('open'));
  assert.equal(tab.sockets[1].auth.access_token, 'new-access');
});

test('a temporary refresh failure retries with backoff and keeps the cursor', async () => {
  const tab = browser({ refreshStatuses: [503, 200] });
  tab.expire();
  tab.sockets[0].close();
  await tab.retry();

  assert.equal(tab.sockets.length, 1);
  assert.equal(tab.currentSession, tab.session);
  await tab.retry(2000);
  assert.equal(tab.sockets.length, 2);
  tab.sockets[1].dispatchEvent(new Event('open'));
  assert.equal(tab.sockets[1].auth.after, 42);
});

test('an expired refresh token returns to login and stops reconnecting', async () => {
  const tab = browser({ refreshStatuses: [401] });
  tab.expire();
  tab.sockets[0].close();
  await tab.retry();

  assert.equal(tab.currentSession, null);
  assert.equal(tab.sockets.length, 1);
  assert.equal(tab.document.getElementById('auth-error').textContent, '登录已失效，请重新登录。');
});
