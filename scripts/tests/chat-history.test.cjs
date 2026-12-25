const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { test } = require('node:test');
const vm = require('node:vm');

const source = readFileSync(require.resolve('../../api/chat/chat.js'), 'utf8');
const rows = (n) => Array.from({ length: n }, (_, i) => ({ seq: i + 1 }));

function setup() {
  const noop = () => {};
  const context = vm.createContext({
    document: { getElementById: () => ({ addEventListener: noop }), addEventListener: noop },
    setInterval: noop,
  });
  const view = { chat: { id: 1 }, rows: rows(40), version: 0, hasOlder: false };
  const reads = [];
  vm.runInContext(
    source + '\nstate.view = initialView;',
    Object.assign(context, { initialView: view }),
  );
  Object.assign(context, {
    nearEnd: () => true,
    scrollToBottom: noop,
    renderMessages: noop,
    maybeMarkRead: (current) => reads.push(current.rows.at(-1)?.seq),
  });
  return { context, view, reads };
}

for (const count of [39, 40, 41, 50, 125]) {
  test(`refresh after ${count} new messages preserves all rows exactly once`, async () => {
    const { context, view, reads } = setup();
    const history = rows(40 + count);
    context.api = async (path) => {
      const before = new URL(path, 'https://example.org').searchParams.get('before');
      return history
        .filter((row) => !before || row.seq < Number(before))
        .slice(-40)
        .reverse();
    };
    await context.loadMessages(view);
    assert.deepEqual(Array.from(view.rows), history);
    assert.equal(view.hasOlder, false);
    assert.deepEqual(reads, [40 + count]);
  });
}

test('a deleted sequence does not stop catch-up or revive a deleted row', async () => {
  const { context, view } = setup();
  const history = rows(90).filter((row) => ![34, 49].includes(row.seq));
  context.api = async (path) =>
    path.endsWith('&before=51')
      ? history.slice(0, -40).slice(-40).reverse()
      : history.slice(-40).reverse();
  await context.loadMessages(view);
  assert.deepEqual(Array.from(view.rows), history);
});

for (const stale of [true, false]) {
  test(stale ? 'ignore superseded pages' : 'failed catch-up leaves the cache intact', async () => {
    const { context, view, reads } = setup();
    context.api = async (path) => {
      if (!path.includes('before=')) return rows(90).slice(-40).reverse();
      if (!stale) throw new Error('offline');
      view.version++;
      return [];
    };
    if (stale) await context.loadMessages(view);
    else await assert.rejects(context.loadMessages(view), /offline/);
    assert.deepEqual(view.rows, rows(40));
    assert.deepEqual(reads, []);
  });
}

test('reset replaces the old cache with only the latest page', async () => {
  const { context, view } = setup();
  const page = rows(90).slice(-40);
  context.api = async (path) => {
    assert.ok(!path.includes('before='));
    return page.slice().reverse();
  };
  await context.loadMessages(view, { reset: true });
  assert.deepEqual(Array.from(view.rows), page);
  assert.equal(view.hasOlder, true);
});

test('a repeated page stops catch-up without advancing receipts', async () => {
  const { context, view, reads } = setup();
  let requests = 0;
  context.api = async () => {
    assert.ok(++requests <= 2);
    return rows(90).slice(-40).reverse();
  };
  await assert.rejects(context.loadMessages(view), /消息分页异常/);
  assert.equal(requests, 2);
  assert.deepEqual(view.rows, rows(40));
  assert.deepEqual(reads, []);
});
