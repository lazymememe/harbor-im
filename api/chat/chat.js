const $ = (id) => document.getElementById(id);
const state = {
  session: null,
  view: null,
  conversations: [],
  nextChatPage: '',
  chatPages: 1,
  listVersion: 0,
  drafts: new Map(),
  people: { friends: [], requests: [], matches: null },
  sentRequests: new Set(),
  names: new Map(),
  register: false,
};
const pageSize = 40;
const maxSendRetries = 3;
const sendRetryBaseDelay = 1000;
const attachmentLabels = { image: '图片', file: '文件', voice: '语音' };
const dateLabel = new Intl.DateTimeFormat('zh-CN', {
  month: 'long',
  day: 'numeric',
  weekday: 'short',
});
const dateKey = new Intl.DateTimeFormat('sv-SE');
const timeLabel = new Intl.DateTimeFormat('zh-CN', {
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

function element(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text != null) node.textContent = text;
  return node;
}

function button(label, className, handler) {
  const node = element('button', className, label);
  node.type = 'button';
  node.addEventListener('click', handler);
  return node;
}

function avatar(node, label, id) {
  node.textContent = Array.from(label.trim())[0]?.toUpperCase() || '?';
  node.className = `avatar tone-${Number(id) % 4 || 0}`;
  node.setAttribute('aria-hidden', 'true');
  return node;
}

function showStatus(text = '', error = false, node = $('notice')) {
  node.textContent = text;
  node.classList.toggle('error', error);
}

function report(error, node = $('notice')) {
  if (error.name !== 'AbortError') showStatus(error.message, true, node);
}

function runAction(node, action, status = $('notice')) {
  node.disabled = true;
  Promise.resolve()
    .then(action)
    .catch((error) => report(error, status))
    .finally(() => {
      node.disabled = false;
    });
}

function randomID() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('');
}

const errorLabels = {
  origin_denied: '当前站点地址未加入服务端允许列表。',
  assistant_not_configured: '智能助手尚未启用。',
  context_changed: '聊天记录已变化，请重新生成。',
  empty_context: '还没有可供参考的消息，可以输入草稿后润色。',
  invalid_model_output: '没有生成可用的候选，请再试一次。',
  assistant_content_blocked: '助手无法为这段内容生成建议。',
  assistant_details_unconfirmed: '请确认草稿中的具体信息后再润色。',
  rate_limited: '操作过于频繁，请稍后再试。',
  assistant_busy: '助手正在处理其他请求，请稍后再试。',
  blocked: '当前关系不允许进行此操作。',
  muted: '你当前无法在此会话发消息。',
  recall_expired: '此消息已超过撤回期限。',
  already_friends: '你们已经是好友。',
  invalid_file: '附件类型或大小不符合服务端限制。',
};

async function request(path, { method = 'GET', body, bytes, signal, responseType } = {}, token) {
  const headers = new Headers();
  if (token) headers.set('Authorization', `Bearer ${token}`);
  if (body !== undefined) headers.set('Content-Type', 'application/json');
  if (bytes) headers.set('Content-Type', bytes.type || 'application/octet-stream');
  let response;
  try {
    response = await fetch(path, {
      method,
      headers,
      signal,
      redirect: 'error',
      body: bytes || (body === undefined ? undefined : JSON.stringify(body)),
    });
  } catch (error) {
    if (error.name === 'AbortError') throw error;
    throw new Error('无法连接 Harbor，请检查网络后重试。');
  }
  if (response.ok && responseType === 'blob') return response.blob();
  const payload = await response.json().catch(() => null);
  if (response.ok && payload && 'data' in payload) return payload.data;
  const code = payload?.error?.code;
  const error = new Error(
    errorLabels[code] || payload?.error?.message || `请求失败（${response.status}）`,
  );
  error.status = response.status;
  error.code = code;
  throw error;
}

async function refreshSession(session) {
  if (!session.refreshing) {
    session.refreshing = request('/v1/auth/refresh', {
      method: 'POST',
      body: { refresh_token: session.credentials.refresh_token },
    })
      .then((credentials) => {
        if (state.session !== session) return;
        session.credentials = credentials;
        session.socketAuthRejected = false;
        closeSocket(session);
        connect(session);
      })
      .catch((error) => {
        if (state.session === session && error.status === 401)
          endSession('登录已失效，请重新登录。');
        throw error;
      })
      .finally(() => {
        session.refreshing = null;
      });
  }
  await session.refreshing;
}

async function api(path, options, session = state.session) {
  if (!session || state.session !== session)
    throw new DOMException('Session changed', 'AbortError');
  const token = session.credentials.access_token;
  try {
    return await request(path, options, token);
  } catch (error) {
    if (error.status !== 401 || state.session !== session) throw error;
    if (token === session.credentials.access_token) await refreshSession(session);
    if (state.session !== session || options?.signal?.aborted)
      throw new DOMException('Cancelled', 'AbortError');
    return request(path, options, session.credentials.access_token);
  }
}

function closeSocket(session) {
  clearTimeout(session.reconnect);
  clearTimeout(session.connectTimeout);
  session.reconnect = null;
  const socket = session.socket;
  session.socket = null;
  socket?.close();
}

function endSession(message = '') {
  const session = state.session;
  state.session = null;
  if (session) {
    closeSocket(session);
    clearTimeout(session.updateTimer);
  }
  cancelAssistant();
  state.view = null;
  state.conversations = [];
  state.nextChatPage = '';
  state.chatPages = 1;
  state.listVersion++;
  state.drafts.clear();
  state.people = { friends: [], requests: [], matches: null };
  state.sentRequests.clear();
  state.names.clear();
  if ($('dialog').open) $('dialog').close();
  $('password').value = '';
  $('people-query').value = '';
  $('chat-filter').value = '';
  $('draft').value = '';
  $('file-input').value = '';
  $('chat-list').replaceChildren();
  $('people-list').replaceChildren();
  $('message-list').replaceChildren();
  showStatus('', false, $('sidebar-status'));
  $('workspace').hidden = true;
  $('workspace').classList.remove('show-thread');
  $('auth-view').hidden = false;
  authMode(false);
  showStatus(message, Boolean(message), $('auth-error'));
}

function authMode(register) {
  state.register = register;
  $('auth-title').textContent = register ? '创建 Harbor 账号' : '登录 Harbor';
  $('auth-description').textContent = register
    ? '设置账号与昵称，开始使用 Harbor。'
    : '使用你的账号进入消息工作台。';
  $('auth-submit').textContent = register ? '注册并登录' : '登 录';
  $('auth-toggle').textContent = register ? '已有账号，直接登录' : '创建账号';
  $('name-field').hidden = !register;
  $('display-name').required = register;
  $('password').autocomplete = register ? 'new-password' : 'current-password';
  showStatus('', false, $('auth-error'));
}

async function signIn() {
  const register = state.register;
  const password = $('password').value;
  const passwordBytes = new TextEncoder().encode(password).length;
  if (passwordBytes < 12 || passwordBytes > 72) throw new Error('密码须为 12–72 字节。');
  const body = {
    username: $('username').value.trim(),
    password,
    device_id: randomID(),
    device_name: 'Harbor Web',
  };
  if (register) body.display_name = $('display-name').value.trim();
  const credentials = await request(`/v1/auth/${register ? 'register' : 'login'}`, {
    method: 'POST',
    body,
  });
  const profile = await request('/v1/users/me', {}, credentials.access_token);
  const session = { credentials, profile, cursor: null, socket: null, delay: 1000 };
  state.session = session;
  state.names.set(profile.id, profile.display_name || profile.username);
  $('password').value = '';
  $('my-name').textContent = profile.display_name || profile.username;
  avatar($('my-avatar'), $('my-name').textContent, profile.id);
  $('auth-view').hidden = true;
  $('workspace').hidden = false;
  showPanel('chats');
  openThread(null);
  connect(session);
  await loadConversations().catch((error) => report(error, $('sidebar-status')));
}

function connectionLabel(online) {
  $('connection').dataset.online = String(online);
  $('connection').textContent = online ? '实时连接已建立' : '正在重连';
}

function accessExpired(session) {
  return Date.parse(session.credentials.expires_at) <= Date.now();
}

function scheduleReconnect(session) {
  if (session.reconnect || state.session !== session) return;
  connectionLabel(false);
  session.reconnect = setTimeout(() => {
    session.reconnect = null;
    connect(session);
  }, session.delay);
  session.delay = Math.min(session.delay * 2, 12000);
}

async function connect(session) {
  if (state.session !== session || session.socket || session.connecting) return;
  clearTimeout(session.reconnect);
  session.reconnect = null;
  session.connecting = true;
  try {
    // The socket can close before the server's unauthorized frame arrives.
    if (session.refreshing || session.socketAuthRejected || accessExpired(session)) {
      await refreshSession(session);
      if (state.session !== session) return;
    }
    if (session.cursor === null) {
      const snapshot = await api('/v1/sync/snapshot', {}, session);
      if (state.session !== session) return;
      session.cursor = snapshot.cursor;
      queueUpdate(session, { reset: true });
    }
    const url = new URL('/v1/ws', location.href);
    url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
    const socket = new WebSocket(url);
    session.socket = socket;
    session.connectTimeout = setTimeout(() => socket.close(), 8000);
    socket.addEventListener('open', () => {
      if (session.socket !== socket || state.session !== session) return;
      socket.send(
        JSON.stringify({
          v: 1,
          op: 'auth',
          request_id: 'auth',
          access_token: session.credentials.access_token,
          after: session.cursor,
        }),
      );
    });
    socket.addEventListener('message', ({ data }) => {
      // Ignore frames from sockets superseded by reconnect or sign-in.
      if (session.socket !== socket || state.session !== session) return;
      const frame = JSON.parse(data);
      if (frame.type === 'ack' && frame.request_id === 'auth') {
        clearTimeout(session.connectTimeout);
        session.delay = 1000;
        connectionLabel(true);
        queueUpdate(session, { reset: true });
      } else if (frame.type === 'event') {
        const cursor = frame.event_id ?? frame.event?.event_id;
        if (cursor > session.cursor) {
          applyEvent(session, frame.event);
          session.cursor = cursor;
        }
      } else if (frame.type === 'error') {
        if (frame.error?.code === 'cursor_expired') session.cursor = null;
        if (frame.error?.code === 'unauthorized') session.socketAuthRejected = true;
        socket.close();
      }
    });
    socket.addEventListener('close', () => {
      if (session.socket !== socket) return;
      clearTimeout(session.connectTimeout);
      session.socket = null;
      scheduleReconnect(session);
    });
  } catch (_) {
    scheduleReconnect(session);
  } finally {
    session.connecting = false;
  }
}

function applyEvent(session, event) {
  if (!event) return;
  if (event.kind === 'friend.changed' && event.data?.peer_id === session.profile.id) {
    state.sentRequests.delete(event.data.user_id);
  }
  const view = state.view;
  const current = view && event.data?.conversation_id === view.chat.id;
  if (current && ['message.recalled', 'message.deleted'].includes(event.kind)) {
    view.version++;
    view.searchVersion++;
    const seq = event.data.seq;
    view.rows =
      event.kind === 'message.deleted'
        ? view.rows.filter((row) => row.seq !== seq)
        : view.rows.map((row) =>
            row.seq === seq ? { ...row, recalled: true, text: '', reply_seq: 0, file_id: '' } : row,
          );
    const draft = draftFor(view);
    if (draft.reply?.seq === seq) {
      draft.reply = null;
      renderDraft(view);
    }
    if (view.query) {
      view.searchRows = view.searchRows.filter((row) => row.seq !== seq);
    }
    renderMessages(view);
  }
  const relationship = event.kind.startsWith('friend.') || event.kind === 'profile.changed';
  if (
    event.kind.startsWith('message.') ||
    event.kind.startsWith('conversation.') ||
    event.kind.startsWith('group.') ||
    relationship ||
    event.kind === 'receipt.changed'
  ) {
    queueUpdate(session, {
      view: current ? view : null,
      reset: current && (event.kind === 'conversation.changed' || event.kind === 'group.changed'),
      people: relationship,
    });
  }
}

function queueUpdate(session, { view = null, reset = false, people = false } = {}) {
  session.updatedView = (reset && !view ? state.view : view) || session.updatedView;
  session.resetHistory ||= reset;
  session.updatePeople ||= people;
  if (session.updateTimer) return;
  session.updateTimer = setTimeout(async () => {
    session.updateTimer = null;
    if (state.session !== session) return;
    const target = session.updatedView;
    const resetHistory = session.resetHistory;
    const updatePeople = session.updatePeople;
    session.updatedView = null;
    session.resetHistory = false;
    session.updatePeople = false;
    const tasks = [loadConversations()];
    if (target && state.view === target) {
      tasks.push(loadMessages(target, { reset: resetHistory }));
      if (target.query) tasks.push(loadSearch(target, target.query));
    }
    if (updatePeople && !$('people-panel').hidden) tasks.push(loadPeople());
    const results = await Promise.allSettled(tasks);
    for (const result of results) {
      if (
        state.session === session &&
        result.status === 'rejected' &&
        result.reason.status !== 403
      ) {
        report(result.reason, target && state.view === target ? $('notice') : $('sidebar-status'));
      }
    }
  }, 140);
}

function chatName(chat) {
  if (chat.kind === 'group') return chat.name || `群聊 #${chat.id}`;
  return state.names.get(chat.peer_id) || chat.peer_display_name || `私聊 #${chat.id}`;
}

function formatActivity(value) {
  const date = new Date(value);
  if (!value || Number.isNaN(date.valueOf())) return '';
  return dateKey.format(date) === dateKey.format(new Date())
    ? timeLabel.format(date)
    : `${date.getMonth() + 1}/${date.getDate()}`;
}

async function loadConversations(pages = state.chatPages) {
  const session = state.session;
  if (!session) return;
  const version = ++state.listVersion;
  const items = [];
  let cursor = '';
  for (let page = 0; page < pages; page++) {
    let response;
    try {
      response = await api(
        `/v1/conversations?limit=${pageSize}&cursor=${encodeURIComponent(cursor)}`,
        {},
        session,
      );
    } catch (error) {
      if (error.code === 'list_changed' && version === state.listVersion) {
        state.chatPages = 1;
        return loadConversations(1);
      }
      throw error;
    }
    if (state.session !== session || version !== state.listVersion) return;
    items.push(...(response.items || []));
    cursor = response.next_cursor;
    if (!cursor) break;
  }
  state.conversations = items;
  state.nextChatPage = cursor;
  state.chatPages = Math.max(1, Math.ceil(items.length / pageSize));
  if (state.view) {
    const updated = items.find((item) => item.id === state.view.chat.id);
    if (updated) {
      state.view.chat = updated;
      renderHeader(state.view);
    }
  }
  renderConversationList();
}

function renderConversationList() {
  const query = $('chat-filter').value.trim().toLowerCase();
  const rows = state.conversations.filter((chat) => chatName(chat).toLowerCase().includes(query));
  $('chat-list').replaceChildren(
    ...rows.map((chat) => {
      const name = chatName(chat);
      const node = button('', 'chat-row', () => openThread(chat));
      node.setAttribute('aria-current', String(state.view?.chat.id === chat.id));
      const details = element('span', 'row-body');
      const draft = state.drafts.get(chat.id);
      const failed = draft?.outgoing.filter((message) => message.error).length || 0;
      const subtitle = draft?.text
        ? `草稿 · ${draft.text}`
        : failed
          ? `${failed} 条发送失败`
          : chat.kind === 'group'
            ? '群聊'
            : '私聊';
      details.append(element('strong', '', name), element('small', '', subtitle));
      const meta = element('span', 'row-meta', formatActivity(chat.activity_at));
      if (chat.unread)
        meta.append(element('span', 'unread', chat.unread > 99 ? '99+' : chat.unread));
      node.append(avatar(element('span'), name, chat.peer_id || chat.id), details, meta);
      return node;
    }),
  );
  if (!rows.length)
    $('chat-list').append(
      element('p', 'list-empty', query ? '没有匹配的会话。' : '还没有会话，点击 ＋ 开始。'),
    );
  $('more-chats').hidden = !state.nextChatPage;
}

function showPanel(name) {
  const chats = name === 'chats';
  $('chats-panel').hidden = !chats;
  $('people-panel').hidden = chats;
  $('chats-tab').classList.toggle('current', chats);
  $('people-tab').classList.toggle('current', !chats);
  $('chats-tab').setAttribute('aria-pressed', String(chats));
  $('people-tab').setAttribute('aria-pressed', String(!chats));
  showStatus('', false, $('sidebar-status'));
  if (!chats) loadPeople().catch((error) => report(error, $('sidebar-status')));
}

function renderHeader(view) {
  const name = chatName(view.chat);
  $('thread-name').textContent = name;
  $('thread-detail').textContent =
    view.chat.kind === 'group' ? view.chat.announcement || '群聊' : '私聊';
  avatar($('thread-avatar'), name, view.chat.peer_id || view.chat.id);
  $('open-members').hidden = view.chat.kind !== 'group';
}

function openThread(chat) {
  if (chat && state.view?.chat.id === chat.id) {
    $('workspace').classList.add('show-thread');
    maybeMarkRead(state.view);
    return;
  }
  cancelAssistant();
  const view = chat
    ? {
        chat,
        rows: [],
        version: 0,
        searchVersion: 0,
        searchRows: [],
        query: '',
        loading: true,
        hasOlder: false,
        receipt: Number(chat.read_seq) || 0,
      }
    : null;
  state.view = view;
  $('workspace').classList.toggle('show-thread', Boolean(view));
  $('empty-chat').hidden = Boolean(view);
  $('thread').hidden = !view;
  $('thread-search').hidden = true;
  $('open-search').setAttribute('aria-expanded', 'false');
  $('thread-query').value = '';
  $('file-input').value = '';
  showStatus();
  renderConversationList();
  if (!view) return;
  renderHeader(view);
  renderDraft(view);
  renderMessages(view);
  loadMessages(view, { reset: true }).catch((error) => {
    if (state.view === view) report(error);
  });
}

const messagePath = (view, suffix = '') => `/v1/conversations/${view.chat.id}/messages${suffix}`;

function nearEnd() {
  const scroll = $('message-scroll');
  return scroll.scrollHeight - scroll.clientHeight - scroll.scrollTop < 85;
}

function scrollToBottom() {
  const scroll = $('message-scroll');
  scroll.scrollTop = scroll.scrollHeight;
}

async function loadMessages(view, { reset = false } = {}) {
  const version = ++view.version;
  try {
    const cachedSeq = reset ? undefined : view.rows.at(-1)?.seq;
    const recent = [];
    let before;
    let fullPage;
    // Fetch back to the cache before publishing rows or advancing the read receipt.
    do {
      const cursor = before ? `&before=${before}` : '';
      const page = (await api(`${messagePath(view)}?limit=${pageSize}${cursor}`)) || [];
      if (state.view !== view || view.version !== version) return;
      if (before !== undefined && page.length && page[0].seq >= before) {
        throw new Error('消息分页异常，请稍后重试。');
      }
      recent.push(...page);
      fullPage = page.length === pageSize;
      before = page.at(-1)?.seq;
    } while (fullPage && cachedSeq !== undefined && before > cachedSeq + 1);

    const stick = reset || nearEnd();
    const older = !reset && fullPage ? view.rows.filter((row) => row.seq < before) : [];
    view.rows = [...older, ...recent.reverse()];
    view.hasOlder = older.length ? view.hasOlder : fullPage;
    view.loading = false;
    renderMessages(view);
    if (!view.query && stick) scrollToBottom();
    maybeMarkRead(view);
  } catch (error) {
    if (state.view !== view || view.version !== version) return;
    view.loading = false;
    if ([403, 404].includes(error.status)) {
      openThread(null);
      return;
    }
    renderMessages(view);
    throw error;
  }
}

async function loadOlder() {
  const view = state.view;
  if (!view || view.query || !view.rows.length) return;
  const version = view.version;
  const rows =
    (await api(`${messagePath(view)}?limit=${pageSize}&before=${view.rows[0].seq}`)) || [];
  if (state.view !== view || version !== view.version) return;
  const scroll = $('message-scroll');
  const offset = scroll.scrollHeight - scroll.scrollTop;
  view.rows.unshift(...rows.slice().reverse());
  view.hasOlder = rows.length === pageSize;
  renderMessages(view);
  scroll.scrollTop = scroll.scrollHeight - offset;
}

function authorName(view, id) {
  if (view.chat.kind === 'direct' && id !== state.session.profile.id) return chatName(view.chat);
  return state.names.get(id) || `用户 #${id}`;
}

function messageText(row) {
  if (row.recalled) return '消息已撤回';
  return row.text || attachmentLabels[row.kind] || '消息';
}

function renderMessages(view) {
  const rows = view.query ? view.searchRows : view.rows;
  const draft = draftFor(view);
  const received = new Set(
    [...view.rows, ...view.searchRows]
      .filter((row) => row.sender_id === state.session.profile.id)
      .map((row) => row.client_msg_id),
  );
  draft.outgoing = draft.outgoing.filter((pending) => !received.has(pending.id));
  const outgoing = view.query ? [] : draft.outgoing;
  const list = $('message-list');
  $('older-messages').hidden = Boolean(view.query) || !view.hasOlder;
  const fragment = document.createDocumentFragment();
  if (!rows.length && !outgoing.length) {
    const text = view.loading
      ? '正在加载消息…'
      : view.query
        ? '没有找到匹配的消息。'
        : '这里还没有消息。';
    fragment.append(element('p', 'list-empty', text));
  }
  let previousDay = '';
  for (const row of rows) {
    const date = new Date(row.created_at);
    if (row.created_at && !Number.isNaN(date.valueOf())) {
      const day = dateKey.format(date);
      if (day !== previousDay) fragment.append(element('p', 'day-label', dateLabel.format(date)));
      previousDay = day;
    }
    fragment.append(renderMessage(view, row));
  }
  for (const pending of outgoing) fragment.append(renderPendingMessage(view, pending));
  list.replaceChildren(fragment);
}

function renderPendingMessage(view, pending) {
  const profile = state.session.profile;
  const node = element('article', 'message own');
  const content = element('div', 'message-content');
  const bubble = element('div', 'bubble');
  if (pending.replySeq) bubble.append(element('p', 'quote', `引用消息 #${pending.replySeq}`));
  if (pending.file) bubble.append(element('p', '', `附件 · ${pending.file.name}`));
  if (pending.text) bubble.append(element('p', '', pending.text));
  const meta = element('div', 'message-meta');
  const status = pending.error
    ? `发送失败：${pending.error}`
    : pending.acknowledged
      ? '已发送'
      : pending.retry
        ? `自动重试（${pending.retry}/${maxSendRetries}）…`
        : '发送中…';
  const label = element('span', pending.error ? 'error' : '', status);
  label.setAttribute('role', 'status');
  meta.append(label);
  if (pending.error) {
    meta.append(
      button('重试', 'text-button', () => {
        sendPending(view, pending).catch((error) => {
          if (state.view === view) report(error);
        });
      }),
    );
  }
  content.append(bubble, meta);
  node.append(
    avatar(element('span'), profile.display_name || profile.username, profile.id),
    content,
  );
  return node;
}

function renderMessage(view, row) {
  const own = row.sender_id === state.session.profile.id;
  const name = authorName(view, row.sender_id);
  const node = element('article', own ? 'message own' : 'message');
  node.dataset.seq = row.seq;
  const content = element('div', 'message-content');
  if (!own && view.chat.kind === 'group') content.append(element('span', 'sender', name));
  const bubble = element('div', 'bubble');
  if (!row.recalled && row.reply_seq) {
    const original = view.rows.find((message) => message.seq === row.reply_seq);
    const quote = button(
      original ? messageText(original) : `引用消息 #${row.reply_seq}`,
      'quote',
      (event) => {
        runAction(event.currentTarget, () => showQuote(view, row.reply_seq));
      },
    );
    bubble.append(quote);
  }
  if (!row.recalled && row.file_id) {
    const file = button(
      `↓ ${row.text || attachmentLabels[row.kind] || '下载附件'}`,
      'button subtle',
      (event) => {
        runAction(event.currentTarget, () => download(row.file_id));
      },
    );
    bubble.append(file);
  } else {
    bubble.append(element('p', row.recalled ? 'recalled' : '', messageText(row)));
  }
  const meta = element('div', 'message-meta', formatActivity(row.created_at));
  if (!row.recalled) {
    meta.append(
      button('引用', 'text-button', () => {
        if (state.view !== view) return;
        draftFor(view).reply = row;
        renderDraft(view);
        $('draft').focus();
      }),
    );
    if (own) meta.append(button('撤回', 'text-button', () => confirmRecall(view, row)));
  }
  content.append(bubble, meta);
  node.append(avatar(element('span'), name, row.sender_id), content);
  return node;
}

async function showQuote(view, seq) {
  const target = $('message-list').querySelector(`[data-seq="${seq}"]`);
  if (target) {
    target.scrollIntoView({ block: 'nearest' });
    target.classList.add('flash');
    setTimeout(() => target.classList.remove('flash'), 1200);
    return;
  }
  const row = await api(messagePath(view, `/${seq}`));
  if (state.view !== view) return;
  openDialog('引用的消息').append(element('p', 'list-empty', messageText(row)));
}

function confirmRecall(view, row) {
  const body = openDialog('撤回这条消息？');
  body.append(element('p', 'list-empty', '会话中的其他人也会看到撤回提示。'));
  const confirm = button('确认撤回', 'button primary', () =>
    runAction(
      confirm,
      async () => {
        await api(messagePath(view, `/${row.seq}/recall`), { method: 'POST', body: {} });
        $('dialog').close();
        if (state.view === view) {
          await loadMessages(view, { reset: true });
          if (view.query) await loadSearch(view, view.query);
        }
      },
      $('dialog-status'),
    ),
  );
  body.append(confirm);
}

async function loadSearch(view, term) {
  const version = ++view.searchVersion;
  const rows =
    (await api(
      `/v1/conversations/${view.chat.id}/search?limit=${pageSize}&query=${encodeURIComponent(term)}`,
    )) || [];
  if (state.view !== view || view.query !== term || view.searchVersion !== version) return;
  view.searchRows = rows.slice().reverse();
  renderMessages(view);
}

function clearSearch() {
  const view = state.view;
  if (!view) return;
  view.query = '';
  view.searchVersion++;
  view.searchRows = [];
  $('thread-search').hidden = true;
  $('open-search').setAttribute('aria-expanded', 'false');
  $('thread-query').value = '';
  renderMessages(view);
  scrollToBottom();
  maybeMarkRead(view);
}

function maybeMarkRead(view) {
  if (state.view !== view || view.query || document.visibilityState !== 'visible' || !nearEnd())
    return;
  if (getComputedStyle($('chat-pane')).display === 'none') return;
  const session = state.session;
  const target = view.rows.at(-1);
  if (!target || target.recalled || target.seq <= view.receipt || view.marking) return;
  view.marking = true;
  api(
    `/v1/conversations/${view.chat.id}/read`,
    { method: 'POST', body: { seq: target.seq } },
    session,
  )
    .then(() => {
      view.receipt = target.seq;
      const current = state.conversations.find((chat) => chat.id === view.chat.id);
      if (state.session === session && current && current.seq <= target.seq) {
        current.unread = 0;
        renderConversationList();
      }
    })
    .catch(() => {})
    .finally(() => {
      view.marking = false;
      if (view.receipt === target.seq) maybeMarkRead(view);
    });
}

function draftFor(view) {
  const id = view.chat.id;
  if (!state.drafts.has(id))
    state.drafts.set(id, { text: '', file: null, reply: null, outgoing: [] });
  return state.drafts.get(id);
}

function renderDraft(view) {
  const draft = draftFor(view);
  $('draft').value = draft.text;
  $('reply-preview').hidden = !draft.reply;
  $('reply-text').textContent = draft.reply ? `引用 · ${messageText(draft.reply)}` : '';
  $('file-preview').hidden = !draft.file;
  $('file-name').textContent = draft.file?.name || '';
  $('send').disabled = !(draft.text.trim() || draft.file);
  $('assist').disabled = Boolean(view.assistant);
  $('assist-label').textContent = view.assistant
    ? '生成中…'
    : draft.text.trim()
      ? '帮我润色'
      : '帮我回复';
}

async function upload(file, session) {
  const mime = fileMIME(file);
  const upload = await api(
    '/v1/files',
    {
      method: 'POST',
      body: { name: file.name, mime, size: file.size },
    },
    session,
  );
  await api(
    `/v1/files/${encodeURIComponent(upload.file_id)}/content`,
    { method: 'PUT', bytes: file },
    session,
  );
  return upload.file_id;
}

function fileMIME(file) {
  const mime = file.type === 'audio/wav' || file.type === 'audio/x-wav' ? 'audio/wave' : file.type;
  return /^(?:image\/(?:png|jpeg|gif|webp)|audio\/(?:mpeg|wave|ogg)|application\/pdf|text\/plain)$/.test(
    mime,
  )
    ? mime
    : 'application/octet-stream';
}

async function download(id) {
  const session = state.session;
  const path = `/v1/files/${encodeURIComponent(id)}`;
  const metadata = await api(path, {}, session);
  const blob = await api(`${path}/content`, { responseType: 'blob' }, session);
  if (state.session !== session) return;
  const link = element('a');
  link.href = URL.createObjectURL(blob);
  link.download = metadata.name || '附件';
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

async function send() {
  const view = state.view;
  if (!view) return;
  const draft = draftFor(view);
  if (!(draft.text.trim() || draft.file)) return;
  if (Array.from(draft.text).length > 4000) throw new Error('消息最多 4000 字符。');
  cancelAssistant();
  showStatus();
  const pending = {
    id: randomID(),
    text: draft.text,
    file: draft.file,
    replySeq: draft.reply?.seq || 0,
    fileId: '',
  };
  draft.outgoing.push(pending);
  draft.text = '';
  draft.file = null;
  draft.reply = null;
  if (view.query) clearSearch();
  renderDraft(view);
  renderMessages(view);
  scrollToBottom();
  renderConversationList();
  await sendPending(view, pending);
}

async function sendPending(view, pending) {
  const session = state.session;
  if (!session || pending.sending || pending.acknowledged) return;
  const draft = draftFor(view);
  if (!draft.outgoing.includes(pending)) return;
  pending.sending = true;
  pending.error = '';
  pending.retry = 0;
  if (state.view?.chat.id === view.chat.id) renderMessages(state.view);
  try {
    const mime = pending.file ? fileMIME(pending.file) : '';
    const kind = !pending.file
      ? 'text'
      : mime.startsWith('image/')
        ? 'image'
        : mime.startsWith('audio/')
          ? 'voice'
          : 'file';
    for (let attempt = 0; ; attempt++) {
      try {
        if (pending.file && !pending.fileId) pending.fileId = await upload(pending.file, session);
        await api(
          messagePath(view),
          {
            method: 'POST',
            signal: AbortSignal.timeout(15000),
            body: {
              client_msg_id: pending.id,
              kind,
              text: pending.text,
              file_id: pending.fileId,
              reply_seq: pending.replySeq,
            },
          },
          session,
        );
        break;
      } catch (error) {
        if (state.session !== session || !draft.outgoing.includes(pending)) return;
        const retryable =
          !error.status ||
          error.status < 300 ||
          error.status === 408 ||
          error.status === 429 ||
          error.status >= 500;
        if (!retryable || attempt === maxSendRetries) {
          pending.error = error.message;
          return;
        }
        pending.retry = attempt + 1;
        if (state.view?.chat.id === view.chat.id) renderMessages(state.view);
        await new Promise((resolve) => setTimeout(resolve, sendRetryBaseDelay * 2 ** attempt));
        if (state.session !== session || !draft.outgoing.includes(pending)) return;
      }
    }
    pending.acknowledged = true;
    if (state.session === session) {
      const current = state.view;
      queueUpdate(session);
      if (current?.chat.id === view.chat.id) {
        await loadMessages(current);
      }
    }
  } finally {
    pending.sending = false;
    if (state.session === session && state.view?.chat.id === view.chat.id)
      renderMessages(state.view);
    if (state.session === session) renderConversationList();
  }
}

function cancelAssistant(view = state.view) {
  view?.assistant?.abort();
  if (view) view.assistant = null;
  $('suggestions').replaceChildren();
  $('suggestions').hidden = true;
}

async function suggest() {
  const view = state.view;
  if (!view || view.assistant) return;
  const draft = draftFor(view);
  if (Array.from(draft.text).length > 4000) throw new Error('草稿最多 4000 字符。');
  const controller = new AbortController();
  view.assistant = controller;
  renderDraft(view);
  showStatus(draft.text.trim() ? '正在润色草稿…' : '正在生成回复…');
  try {
    const result = await api(`/v1/conversations/${view.chat.id}/suggestions`, {
      method: 'POST',
      body: { draft: draft.text },
      signal: controller.signal,
    });
    if (state.view !== view || view.assistant !== controller) return;
    $('suggestions').replaceChildren(
      ...result.candidates.map((candidate) => {
        const option = button('', 'suggestion', () => {
          if (state.view !== view) return;
          draft.text = candidate.text;
          cancelAssistant(view);
          renderDraft(view);
          renderConversationList();
          showStatus('候选已填入输入框。');
          $('draft').focus();
        });
        option.append(element('strong', '', candidate.label), element('span', '', candidate.text));
        return option;
      }),
    );
    $('suggestions').hidden = false;
    showStatus();
  } finally {
    if (state.view === view && view.assistant === controller) {
      view.assistant = null;
      renderDraft(view);
    }
  }
}

function personName(person) {
  return person.remark || person.display_name || person.username || `用户 #${person.id}`;
}

function personRow(person, actions) {
  const name = personName(person);
  const row = element('div', 'person-row');
  const details = element('span', 'row-body');
  details.append(element('strong', '', name));
  if (person.username && name !== person.username)
    details.append(element('small', '', `@${person.username}`));
  row.append(avatar(element('span'), name, person.id), details, ...actions);
  return row;
}

async function loadPeople() {
  const session = state.session;
  if (!session) return;
  const [friends, requests] = await Promise.all([
    api('/v1/friends?limit=200', {}, session),
    api('/v1/friend-requests?limit=100', {}, session),
  ]);
  if (state.session !== session) return;
  state.people.friends = (friends || []).map((person) => ({ ...person, id: person.peer_id }));
  state.people.requests = (requests || []).filter((request) => request.status === 'pending');
  for (const person of state.people.friends) state.names.set(person.id, personName(person));
  renderPeople();
  renderConversationList();
}

async function startDirect(person) {
  const session = state.session;
  const result = await api(
    '/v1/conversations/direct',
    { method: 'POST', body: { user_id: person.id } },
    session,
  );
  state.names.set(person.id, personName(person));
  await openCreatedChat(result.id, session);
}

async function openCreatedChat(id, session) {
  const chat = await api(`/v1/conversations/${id}`, {}, session);
  if (state.session !== session) return;
  if (!state.conversations.some((item) => item.id === id)) state.conversations.unshift(chat);
  if ($('dialog').open) $('dialog').close();
  showPanel('chats');
  openThread(chat);
  queueUpdate(session);
}

function renderPeople() {
  const list = $('people-list');
  const { friends, requests, matches } = state.people;
  const fragment = document.createDocumentFragment();
  if (matches !== null) {
    fragment.append(element('h2', 'section-label', '搜索结果'));
    if (!matches.length) fragment.append(element('p', 'list-empty', '没有找到匹配的用户。'));
    for (const person of matches) {
      const isFriend = friends.some((friend) => friend.id === person.id);
      if (!isFriend && state.sentRequests.has(person.id)) {
        fragment.append(personRow(person, [element('span', 'section-label', '已申请')]));
        continue;
      }
      const action = button(isFriend ? '聊天' : '添加', 'button subtle', () => {
        runAction(
          action,
          async () => {
            if (isFriend) await startDirect(person);
            else {
              await api('/v1/friend-requests', { method: 'POST', body: { user_id: person.id } });
              state.sentRequests.add(person.id);
              renderPeople();
            }
          },
          $('sidebar-status'),
        );
      });
      fragment.append(personRow(person, [action]));
    }
  }
  if (requests.length) {
    fragment.append(element('h2', 'section-label', '好友申请'));
    for (const request of requests) {
      const id = request.sender_id;
      const actions = ['同意', '拒绝'].map((label, index) => {
        const action = button(label, 'button subtle', () =>
          runAction(
            action,
            async () => {
              await api(`/v1/friend-requests/${id}/response`, {
                method: 'POST',
                body: { decision: index ? 'reject' : 'accept' },
              });
              await loadPeople();
            },
            $('sidebar-status'),
          ),
        );
        return action;
      });
      fragment.append(personRow({ id, display_name: state.names.get(id) }, actions));
    }
  }
  fragment.append(element('h2', 'section-label', '我的好友'));
  if (!friends.length)
    fragment.append(element('p', 'list-empty', '查找用户并添加好友后，就可以发起私聊。'));
  for (const person of friends) {
    const action = button('聊天', 'button subtle', () =>
      runAction(action, () => startDirect(person), $('sidebar-status')),
    );
    fragment.append(personRow(person, [action]));
  }
  list.replaceChildren(fragment);
}

function openDialog(title) {
  $('dialog-title').textContent = title;
  $('dialog').setAttribute('aria-labelledby', 'dialog-title');
  showStatus('', false, $('dialog-status'));
  const body = $('dialog-body');
  body.replaceChildren();
  if (!$('dialog').open) $('dialog').showModal();
  return body;
}

async function showNewChat() {
  const session = state.session;
  const body = openDialog('发起会话');
  const form = element('form');
  const label = element('label', '', '新群聊');
  const name = element('input');
  name.placeholder = '输入群名';
  name.required = true;
  name.maxLength = 100;
  label.append(name);
  const submit = element('button', 'button primary', '创建群聊');
  form.append(label, submit);
  form.addEventListener('submit', (event) => {
    event.preventDefault();
    runAction(
      submit,
      async () => {
        const result = await api(
          '/v1/groups',
          { method: 'POST', body: { name: name.value.trim() } },
          session,
        );
        await openCreatedChat(result.id, session);
      },
      $('dialog-status'),
    );
  });
  const directHeader = element('h3', '', '好友私聊');
  const people = element('div');
  body.append(form, directHeader, people);
  await loadPeople();
  if (!$('dialog').open || !people.isConnected) return;
  for (const person of state.people.friends) {
    const action = button('聊天', 'button subtle', () =>
      runAction(action, () => startDirect(person), $('dialog-status')),
    );
    people.append(personRow(person, [action]));
  }
  if (!state.people.friends.length) {
    const add = button('去添加好友', 'text-button', () => {
      $('dialog').close();
      showPanel('people');
      $('people-query').focus();
    });
    people.append(add);
  }
}

async function showMembers(view) {
  openDialog('群聊成员');
  const body = $('dialog-body');
  const canInvite = ['owner', 'admin'].includes(view.chat.role);
  const session = state.session;
  const [members] = await Promise.all([
    api(`/v1/groups/${view.chat.id}/members?limit=200`, {}, session),
    canInvite ? loadPeople() : Promise.resolve(),
  ]);
  if (state.view !== view || !$('dialog').open || $('dialog-title').textContent !== '群聊成员')
    return;
  body.replaceChildren();
  const memberIDs = new Set();
  for (const profile of members || []) {
    const member = { ...profile, id: profile.user_id };
    memberIDs.add(member.id);
    state.names.set(member.id, personName(member));
    const role = { owner: '群主', admin: '管理员', member: '成员' }[member.role];
    body.append(personRow(member, [element('small', '', role)]));
  }
  renderMessages(view);
  const available = state.people.friends.filter((friend) => !memberIDs.has(friend.id));
  if (canInvite && available.length) {
    const form = element('form');
    const label = element('label', '', '邀请好友');
    const select = element('select');
    select.setAttribute('aria-label', '选择要邀请的好友');
    for (const person of available) {
      const option = element('option', '', personName(person));
      option.value = String(person.id);
      select.append(option);
    }
    label.append(select);
    const invite = element('button', 'button primary', '邀请加入群聊');
    form.append(label, invite);
    form.addEventListener('submit', (event) => {
      event.preventDefault();
      runAction(
        invite,
        async () => {
          await api(
            `/v1/groups/${view.chat.id}/invitations`,
            {
              method: 'POST',
              body: { user_id: Number(select.value) },
            },
            session,
          );
          if ($('dialog').open) await showMembers(view);
        },
        $('dialog-status'),
      );
    });
    body.append(form);
  }
}

$('auth-form').addEventListener('submit', (event) => {
  event.preventDefault();
  runAction($('auth-submit'), signIn, $('auth-error'));
});
$('auth-toggle').addEventListener('click', () => authMode(!state.register));
$('sign-out').addEventListener('click', () =>
  runAction(
    $('sign-out'),
    async () => {
      try {
        await api('/v1/auth/logout', { method: 'POST', body: {} });
      } finally {
        endSession();
      }
    },
    $('auth-error'),
  ),
);
$('chats-tab').addEventListener('click', () => showPanel('chats'));
$('people-tab').addEventListener('click', () => showPanel('people'));
$('chat-filter').addEventListener('input', renderConversationList);
$('more-chats').addEventListener('click', () =>
  runAction($('more-chats'), () => loadConversations(state.chatPages + 1), $('sidebar-status')),
);
$('new-chat').addEventListener('click', () =>
  showNewChat().catch((error) => report(error, $('dialog-status'))),
);
$('empty-new').addEventListener('click', () => $('new-chat').click());
$('dialog-close').addEventListener('click', () => $('dialog').close());
$('mobile-back').addEventListener('click', () => $('workspace').classList.remove('show-thread'));
$('open-members').addEventListener('click', () =>
  showMembers(state.view).catch((error) => report(error, $('dialog-status'))),
);
$('people-search').addEventListener('submit', (event) => {
  event.preventDefault();
  const session = state.session;
  const query = $('people-query').value.trim();
  const submit = event.currentTarget.querySelector('button');
  runAction(
    submit,
    async () => {
      const rows =
        (await api(`/v1/users?limit=30&query=${encodeURIComponent(query)}`, {}, session)) || [];
      if (state.session !== session || query !== $('people-query').value.trim()) return;
      state.people.matches = rows.filter((row) => row.id !== session.profile.id);
      for (const person of rows) state.names.set(person.id, personName(person));
      renderPeople();
    },
    $('sidebar-status'),
  );
});
$('people-query').addEventListener('input', () => {
  if (!$('people-query').value) {
    state.people.matches = null;
    renderPeople();
  }
});
$('open-search').addEventListener('click', () => {
  if (!$('thread-search').hidden) {
    clearSearch();
    return;
  }
  $('thread-search').hidden = false;
  $('open-search').setAttribute('aria-expanded', 'true');
  $('thread-query').focus();
});
$('clear-search').addEventListener('click', clearSearch);
$('thread-search').addEventListener('submit', (event) => {
  event.preventDefault();
  const view = state.view;
  if (!view) return;
  const query = $('thread-query').value.trim();
  if (!query) return;
  view.query = query;
  showStatus();
  loadSearch(view, query).catch((error) => {
    if (state.view === view) report(error);
  });
});
$('older-messages').addEventListener('click', () => runAction($('older-messages'), loadOlder));
$('message-scroll').addEventListener(
  'scroll',
  () => {
    if (state.view) maybeMarkRead(state.view);
  },
  { passive: true },
);
$('attach-file').addEventListener('click', () => $('file-input').click());
$('file-input').addEventListener('change', () => {
  const view = state.view;
  const file = $('file-input').files[0];
  $('file-input').value = '';
  if (!view || !file) return;
  if (file.size === 0 || file.size > 20 * 1024 * 1024) {
    showStatus('请选择大小为 1 字节到 20 MiB 的附件。', true);
    return;
  }
  draftFor(view).file = file;
  showStatus();
  renderDraft(view);
});
$('remove-file').addEventListener('click', () => {
  draftFor(state.view).file = null;
  renderDraft(state.view);
});
$('remove-reply').addEventListener('click', () => {
  draftFor(state.view).reply = null;
  renderDraft(state.view);
});
$('draft').addEventListener('input', () => {
  const view = state.view;
  if (!view) return;
  draftFor(view).text = $('draft').value;
  cancelAssistant(view);
  renderDraft(view);
  renderConversationList();
  showStatus();
});
$('draft').addEventListener('keydown', (event) => {
  if (event.key === 'Enter' && !event.shiftKey && !event.isComposing && event.keyCode !== 229) {
    event.preventDefault();
    $('composer').requestSubmit();
  }
});
$('composer').addEventListener('submit', (event) => {
  event.preventDefault();
  const view = state.view;
  send().catch((error) => {
    if (state.view === view) report(error);
  });
});
$('assist').addEventListener('click', () => {
  const view = state.view;
  suggest().catch((error) => {
    if (state.view === view) report(error);
  });
});
document.addEventListener('visibilitychange', () => {
  const session = state.session;
  if (document.hidden || !session) return;
  if (accessExpired(session)) {
    closeSocket(session);
    connectionLabel(false);
  }
  connect(session);
  queueUpdate(session, { view: state.view });
});
setInterval(() => {
  const session = state.session;
  if (session && !document.hidden && $('connection').dataset.online !== 'true') {
    queueUpdate(session, { view: state.view, reset: true });
  }
}, 12000);
