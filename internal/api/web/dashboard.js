'use strict';

// Everything the server sends about jobs was written by whoever enqueued them.
// It reaches the page as textContent and nothing else.

const POLL = 2000;
const STALE = 10000; // from when old numbers are marked as such
const TIMEOUT = 15000;
const RETRY_BATCH = 10000; // the most the server accepts
const TOKEN = 'job-queue-token';

const $ = (id) => document.getElementById(id);
const show = (id, on) => { $(id).hidden = !on; };
const setText = (node, text) => { if (node.textContent !== String(text)) node.textContent = text; };

let last = null;       // the latest answer
let lastAt = 0;        // when it came, by performance.now()
let clockOffset = 0;   // server clock minus ours
let problem = '';      // why the last poll failed
let timer, polling;    // polling is the AbortController of a poll in progress

// Requests

class APIError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

async function call(method, path, body, signal) {
  const headers = {};
  const token = sessionStorage.getItem(TOKEN);
  if (token) headers.Authorization = 'Bearer ' + token;
  if (body) headers['Content-Type'] = 'application/json';
  const limit = AbortSignal.timeout(TIMEOUT);
  const res = await fetch(path, {
    method, headers, cache: 'no-store', body: body && JSON.stringify(body),
    signal: signal ? AbortSignal.any([signal, limit]) : limit,
  });
  const answer = await res.json().catch(() => null);
  if (!res.ok || !answer) throw new APIError(res.status, answer?.error?.message ?? 'HTTP status ' + res.status);
  return answer;
}

function explain(err) {
  if (err instanceof APIError) return err.message;
  return err.name === 'TimeoutError' ? 'The server does not answer' : 'Cannot reach the server';
}

async function poll() {
  clearTimeout(timer);
  polling?.abort();
  const mine = polling = new AbortController();
  const started = performance.now();
  const query = new URLSearchParams({ queue: $('f-queue').value, state: $('f-state').value });
  try {
    const data = await call('GET', 'v1/overview?' + query, null, mine.signal);
    if (mine !== polling) return;
    last = data;
    lastAt = performance.now();
    clockOffset = Date.parse(data.now) - Date.now();
    problem = '';
    show('login', false);
    show('main', true);
    show('forget', sessionStorage.getItem(TOKEN) !== null);
    render(data);
  } catch (err) {
    if (mine !== polling) return; // a newer poll replaced this one, or the tab was hidden
    if (err.status === 401) return askForToken();
    problem = explain(err);
    if (!$('login').hidden) setText($('login-error'), problem);
  }
  polling = null;
  renderStatus();
  // Slow answers mean a busy or large database: give it more rest, but less
  // than STALE, or one slow answer would make the page look broken.
  const rest = 10 * (performance.now() - started);
  if (!document.hidden) timer = setTimeout(poll, Math.min(Math.max(POLL, rest), STALE - 4000));
}

function pause() {
  clearTimeout(timer);
  polling?.abort();
  polling = null;
}

document.addEventListener('visibilitychange', () => {
  if (document.hidden) pause();
  else if ($('login').hidden) poll();
});

// Token

function askForToken() {
  const wrong = sessionStorage.getItem(TOKEN) !== null;
  pause();
  sessionStorage.removeItem(TOKEN);
  if ($('confirm').open) $('confirm').close();
  last = null;
  problem = '';
  show('main', false);
  show('forget', false);
  show('login', true);
  setText($('login-error'), wrong ? 'The server refused this token.' : '');
  renderStatus();
  $('token').focus();
}

$('login').addEventListener('submit', (event) => {
  event.preventDefault();
  const token = $('token').value.trim();
  $('token').value = '';
  if (!/^[\x21-\x7e]+$/.test(token)) { // anything else cannot be sent in a header
    setText($('login-error'), 'A token has only ASCII letters, digits and symbols.');
    return;
  }
  sessionStorage.setItem(TOKEN, token);
  poll();
});

$('forget').addEventListener('click', () => {
  sessionStorage.removeItem(TOKEN);
  askForToken();
});

// Text

const count = (n) => n === undefined ? '-' : n.toLocaleString('en');
const compact = (n) => n < 10000 ? count(n) : n.toLocaleString('en', { notation: 'compact', maximumFractionDigits: 1 });
const now = () => Date.now() + clockOffset;
const clock = (t) => new Date(t).toLocaleTimeString('en-GB');

function span(seconds) {
  if (seconds < 1) return Math.max(0, Math.round(seconds * 1000)) + ' ms';
  if (seconds < 60) return Math.floor(seconds) + ' s';
  if (seconds < 3600) return Math.floor(seconds / 60) + ' min';
  if (seconds < 86400) return Math.floor(seconds / 3600) + ' h';
  return Math.floor(seconds / 86400) + ' d';
}

// Most queues are here most of the time; exact milliseconds would only flicker.
const waited = (seconds) => seconds < 1 ? 'under 1 s' : span(seconds);

function ago(t) {
  const s = (now() - Date.parse(t)) / 1000;
  return s < 1 ? 'now' : span(s) + ' ago';
}

function until(t) {
  const s = (Date.parse(t) - now()) / 1000;
  return s < 1 ? 'now' : 'in ' + span(s);
}

function stateOf(job) {
  if (job.state === 'available' && Date.parse(job.run_at) > now()) return job.attempt > 0 ? 'Retrying' : 'Scheduled';
  return { available: 'Waiting', running: 'Running', completed: 'Completed', dead: 'Dead', cancelled: 'Cancelled' }[job.state];
}

function ranFor(job) {
  if (!job.started_at || job.state === 'available') return '';
  const end = job.state === 'running' ? now() : Date.parse(job.finished_at);
  return span((end - Date.parse(job.started_at)) / 1000);
}

// Rendering

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

// sync makes the rows of tbody match items. Rows that stay are updated in place
// and never moved, so focus, text selection and opened errors survive a poll.
function sync(tbody, items, key, create, update) {
  const wanted = new Map(items.map((item) => [String(key(item)), item]));
  const existing = new Map();
  for (const row of [...tbody.rows]) {
    if (wanted.has(row.dataset.key)) existing.set(row.dataset.key, row);
    else removeRow(tbody, row);
  }
  let next = tbody.firstElementChild;
  for (const [k, item] of wanted) {
    let row = existing.get(k);
    if (!row) {
      row = create(item);
      row.dataset.key = k;
    }
    if (row === next) next = next.nextElementSibling;
    else tbody.insertBefore(row, next);
    update(row, item);
  }
  const empty = $(tbody.id + '-empty');
  if (empty) empty.hidden = items.length > 0;
}

// removeRow keeps keyboard users in place when the row they are on goes away.
function removeRow(tbody, row) {
  const focused = row.contains(document.activeElement);
  const near = row.nextElementSibling ?? row.previousElementSibling;
  row.remove();
  if (focused) (near?.querySelector('button:not([hidden])') ?? tbody.closest('section').querySelector('h2')).focus();
}

function rowOf(...classes) {
  const row = el('tr');
  for (const c of classes) row.append(el('td', c));
  return row;
}

// fill sets the text of a row's first cells. A cut off value is in the title.
function fill(row, ...values) {
  values.forEach((v, i) => {
    const cell = row.cells[i];
    setText(cell, v);
    if (cell.title !== String(v)) cell.title = v;
  });
}

function button(label, onClick) {
  const b = el('button', '', label);
  b.type = 'button';
  b.addEventListener('click', () => onClick(b));
  return b;
}

const waiting = (q) => q.counts.available - q.scheduled;
const sum = (items, f) => items.reduce((total, item) => total + f(item), 0);

function render(data) {
  const { queues, dead, jobs, schedules, throughput } = data;
  const deadTotal = sum(queues, (q) => q.counts.dead);
  setText($('t-waiting'), compact(sum(queues, waiting)));
  setText($('t-running'), compact(sum(queues, (q) => q.counts.running)));
  setText($('t-scheduled'), compact(sum(queues, (q) => q.scheduled)));
  setText($('t-dead'), compact(deadTotal));
  $('t-dead').classList.toggle('alert', deadTotal > 0);
  setText($('t-oldest'), sum(queues, waiting) ? waited(Math.max(...queues.map((q) => q.oldest_due_seconds))) : 'none');
  setText($('t-rate'), throughput ? compact(sum(throughput.completed.slice(-60 / throughput.bucket_seconds), (n) => n)) : '-');

  sync($('queues'), queues, (q) => q.queue, (q) => {
    const row = rowOf('', 'num', 'num opt', 'num', 'num opt', 'num opt', 'num', 'num opt', 'act');
    const b = button('Retry dead', () => retryAll(row.queueName, row.dead));
    b.setAttribute('aria-label', 'Retry all dead jobs in ' + q.queue);
    row.lastElementChild.append(b);
    return row;
  }, (row, q) => {
    const c = q.counts;
    row.queueName = q.queue;
    row.dead = c.dead;
    fill(row, q.queue, count(waiting(q)), count(q.scheduled), count(c.running), count(c.completed), count(c.cancelled),
      count(c.dead), waiting(q) ? waited(q.oldest_due_seconds) : '');
    for (const cell of row.cells) cell.classList.toggle('zero', cell.textContent === '0');
    row.querySelector('button').hidden = c.dead === 0;
  });

  setText($('dead-note'), deadTotal > dead.length ? 'Newest ' + dead.length + ' of ' + count(deadTotal) : '');
  sync($('dead'), dead, (j) => j.id, (j) => {
    const row = rowOf('', 'opt', '', '', 'num opt', 'num opt', 'act');
    const full = el('details', 'full');
    full.append(el('summary'));
    row.cells[3].append(full);
    const b = button('Retry', () => retryOne(j.id, b));
    b.setAttribute('aria-label', 'Retry job ' + j.id);
    row.lastElementChild.append(b);
    return row;
  }, (row, j) => {
    fill(row, j.id, j.queue, j.kind);
    setText(row.querySelector('summary'), j.last_error ?? '');
    setText(row.cells[4], j.attempt);
    setText(row.cells[5], j.finished_at ? ago(j.finished_at) : '');
  });

  sync($('jobs'), jobs, (j) => j.id, () => {
    const row = rowOf('', '', '', '', 'num opt', 'num opt', 'num opt');
    row.cells[3].append(el('span', 'state'));
    return row;
  }, (row, j) => {
    fill(row, j.id, j.queue, j.kind);
    const state = row.querySelector('.state');
    setText(state, stateOf(j));
    state.dataset.is = stateOf(j);
    setText(row.cells[4], j.attempt + ' of ' + j.max_attempts);
    setText(row.cells[5], ranFor(j));
    setText(row.cells[6], ago(j.created_at));
  });

  sync($('schedules'), schedules, (s) => s.name, () => rowOf('', '', 'opt', 'opt', 'num'),
    (row, s) => fill(row, s.name, s.cron, s.queue, s.kind, until(s.next_run_at)));

  syncQueueFilter(queues);
  renderChart(throughput);
}

function syncQueueFilter(queues) {
  const select = $('f-queue');
  const names = queues.map((q) => q.queue);
  // Pruning may remove the queue being looked at; the filter must not jump.
  if (select.value && !names.includes(select.value)) names.push(select.value);
  const have = [...select.options].slice(1).map((o) => o.value);
  if (JSON.stringify(have) === JSON.stringify(names)) return;
  const chosen = select.value;
  while (select.options.length > 1) select.remove(1);
  for (const name of names) select.add(new Option(name, name));
  select.value = chosen;
}

function renderStatus() {
  const age = last ? (performance.now() - lastAt) / 1000 : 0;
  // Also catches a poll that hangs, before its timeout.
  const stale = last !== null && (problem !== '' || age * 1000 > STALE);
  $('main').classList.toggle('stale', stale);
  $('status').dataset.is = problem || stale ? 'bad' : last ? 'ok' : 'wait';
  setText($('status-text'), !$('login').hidden ? 'Token needed' : problem || (stale ? 'Waiting for the server' : last ? 'Live' : 'Connecting'));
  setText($('status-age'), !last ? '' : stale ? '· data from ' + span(Math.max(1, age)) + ' ago' : '');
}
setInterval(renderStatus, 1000);

$('f-queue').addEventListener('change', poll);
$('f-state').addEventListener('change', poll);

// Chart

const HEIGHT = 190, TOP = 10, BOTTOM = 24, LEFT = 44, RIGHT = 12;
let points = [], xOf = null, yOf = null, cursor = -1;

function svg(tag, attrs, text) {
  const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (text !== undefined) node.textContent = text;
  return node;
}

// niceStep is the smallest of 1, 2 and 5 times a power of ten that covers max in 4 steps.
function niceStep(max) {
  const raw = Math.max(max, 0.4) / 4;
  const power = 10 ** Math.floor(Math.log10(raw));
  return [1, 2, 5, 10].map((m) => m * power).find((step) => step >= raw * 0.9999);
}

const rate = (n) => n.toLocaleString('en', { maximumFractionDigits: n < 10 ? 1 : 0 });

function renderChart(t) {
  setText($('chart-note'), t ? 'Last 5 minutes, all queues. Counted ' + ago(t.counted_at)
    : 'Not available: counting the finished jobs failed or took too long');
  const start = t ? Date.parse(t.start) : 0;
  points = t ? t.completed.map((n, i) => ({ at: start + i * t.bucket_seconds * 1000, n, rate: n / t.bucket_seconds })) : [];
  drawChart();
  sync($('chart-rows'), points, (p) => p.at, () => rowOf('', 'num', 'num'),
    (row, p) => fill(row, clock(p.at), count(p.n), rate(p.rate)));
}

function drawChart() {
  const plot = $('plot');
  const width = $('chart').clientWidth;
  if (!width || !points.length) {
    plot.replaceChildren();
    return moveCursor(-1);
  }
  const step = niceStep(Math.max(...points.map((p) => p.rate)));
  const floor = HEIGHT - BOTTOM;
  xOf = (i) => LEFT + (width - LEFT - RIGHT) * i / (points.length - 1);
  yOf = (v) => floor - (floor - TOP) * v / (4 * step);
  const parts = [];
  for (let i = 0; i <= 4; i++) {
    const y = Math.round(yOf(i * step)) + 0.5;
    parts.push(svg('line', { class: i ? 'grid' : 'base', x1: LEFT, x2: width - RIGHT, y1: y, y2: y }));
    parts.push(svg('text', { x: LEFT - 8, y: y + 4, 'text-anchor': 'end' }, 4 * step < 10000 ? rate(i * step) : compact(i * step)));
  }
  points.forEach((p, i) => {
    if (p.at % 60000 === 0) {
      const x = xOf(i);
      // Near the left edge the label would run into the axis.
      parts.push(svg('text', { x: Math.min(x, width - 18), y: HEIGHT - 6, 'text-anchor': 'middle' }, clock(p.at).slice(0, 5)));
    }
  });
  const path = points.map((p, i) => (i ? 'L' : 'M') + xOf(i).toFixed(1) + ' ' + yOf(p.rate).toFixed(1)).join('');
  parts.push(svg('path', { class: 'area', d: path + `L${xOf(points.length - 1)} ${floor}L${LEFT} ${floor}Z` }));
  parts.push(svg('path', { class: 'curve', d: path }));
  parts.push(svg('line', { class: 'hair', id: 'hair', y1: TOP, y2: floor }), svg('circle', { class: 'dot', id: 'dot', r: 5 }));
  plot.replaceChildren(...parts);
  moveCursor(cursor);
}

function moveCursor(i) {
  cursor = i < 0 || !points.length ? -1 : Math.min(i, points.length - 1);
  show('tip', cursor >= 0);
  for (const id of ['hair', 'dot']) $(id)?.setAttribute('visibility', cursor >= 0 ? 'visible' : 'hidden');
  if (cursor < 0) return;
  const p = points[cursor], x = xOf(cursor);
  $('hair').setAttribute('x1', x);
  $('hair').setAttribute('x2', x);
  $('dot').setAttribute('cx', x);
  $('dot').setAttribute('cy', yOf(p.rate));
  setText($('tip-value'), rate(p.rate) + ' per second');
  setText($('tip-time'), clock(p.at));
  const tip = $('tip'), w = tip.offsetWidth;
  tip.style.left = (x + 12 + w > $('chart').clientWidth ? x - 12 - w : x + 12) + 'px';
}

$('chart').addEventListener('pointermove', (event) => {
  if (!points.length) return;
  const box = $('chart').getBoundingClientRect();
  const share = (event.clientX - box.left - LEFT) / (box.width - LEFT - RIGHT);
  moveCursor(Math.max(0, Math.round(share * (points.length - 1))));
});
$('chart').addEventListener('pointerleave', () => moveCursor(-1));
$('chart').addEventListener('blur', () => moveCursor(-1));
$('chart').addEventListener('keydown', (event) => {
  const from = cursor < 0 ? points.length : cursor;
  const to = { ArrowLeft: Math.max(0, from - 1), ArrowRight: from + 1, Home: 0, End: points.length - 1, Escape: -1 }[event.key];
  if (to === undefined) return;
  event.preventDefault();
  moveCursor(to);
});
new ResizeObserver(drawChart).observe($('chart'));

// Actions

let toastTimer;
function toast(text, sticky) {
  setText($('toast'), text);
  clearTimeout(toastTimer);
  if (!sticky) toastTimer = setTimeout(() => setText($('toast'), ''), 5000);
}

function failed(err) {
  if (err.status === 401) askForToken();
  else toast('Not retried: ' + explain(err));
}

async function retryOne(id, b) {
  b.disabled = true;
  try {
    await call('POST', `v1/jobs/${id}/retry`);
    toast(`Job ${id} will run again.`);
  } catch (err) {
    failed(err);
  }
  b.disabled = false;
  if ($('login').hidden) poll();
}

function retryAll(queue, dead) {
  setText($('confirm-title'), `Retry ${count(dead)} dead ${dead === 1 ? 'job' : 'jobs'}?`);
  setText($('confirm-text'), `All dead jobs in the queue "${queue}" become due now, each with its full number of attempts again.`);
  $('confirm-yes').onclick = () => {
    $('confirm').close();
    retryQueue(queue, dead);
  };
  $('confirm').showModal();
}
$('confirm-no').addEventListener('click', () => $('confirm').close());

async function retryQueue(queue, dead) {
  let done = 0;
  try {
    // No more than were confirmed: jobs that die again at once would keep this going forever.
    while (done < dead) {
      const { retried } = await call('POST', 'v1/jobs/retry-dead', { queue, limit: Math.min(RETRY_BATCH, dead - done) });
      if (retried === 0) break;
      done += retried;
      toast(`Retried ${count(done)} of ${count(dead)} in "${queue}".`, true);
    }
    toast(`Retried ${count(done)} dead ${done === 1 ? 'job' : 'jobs'} in "${queue}".`);
  } catch (err) {
    failed(err);
    if (done && err.status !== 401) toast(`Stopped after ${count(done)} of ${count(dead)}: ${explain(err)}`);
  }
  if ($('login').hidden) poll();
}

poll();
