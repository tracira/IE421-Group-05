import {downloadRecording, maxRecordingBytes, readRecording} from './recording.js';

const el = id => document.getElementById(id);
const api = '/api/incidents';
const names = ['alpha', 'bravo', 'charlie'];
const actionNames = {
  submit_with_lost_ack: 'Place order and drop acknowledgment',
  stop_original_leader: 'Stop the leader',
  fill_four: 'Fill 4 at the exchange',
  recover: 'Recover without retry',
  retry_original_submission: 'Retry original order',
};
const phaseText = {
  starting: 'Starting the exchange and three Raft nodes…',
  ready: 'Place a 10-unit order and drop the exchange acknowledgment.',
  ack_lost: 'The trader has no acknowledgment. Stop the original leader.',
  leader_stopped: 'Fill four units at the exchange while the trader is disconnected.',
  filled_at_venue: 'Reconnect to recover the original order. You can also retry it with the same request ID.',
  recovered: 'The replacement has verified the order and reserved exposure.',
  failed: 'The incident failed. Close the lab to start again.',
  closing: 'Finishing outstanding work and stopping the lab…',
  closed: 'The lab is closed. You can still inspect its timeline.',
};

let incidentId = new URLSearchParams(location.search).get('incident');
let journal = [];
let snapshot = null;
let recording = null;
let beforeRecordingId = null;
let selected = null;
let renderedControls = '';
let mutationPending = false;
let readVersion = 0;
const timelineButtons = new Map();

class HttpError extends Error {
  constructor(status, data) {
    super(data.error || 'Request failed (' + status + ').');
    this.status = status;
    this.data = data;
  }
}

async function request(path, body) {
  const options = {cache: 'no-store'};
  if (body !== undefined) {
    options.method = 'POST';
    options.headers = {'Content-Type': 'application/json'};
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new HttpError(response.status, data);
  return data;
}

function setIncident(id) {
  if (id === incidentId) return;
  incidentId = id;
  resetTimeline();
  const url = new URL(location.href);
  if (id) url.searchParams.set('incident', id);
  else url.searchParams.delete('incident');
  history.replaceState(null, '', url);
}

function resetTimeline() {
  journal = [];
  snapshot = null;
  selected = null;
  timelineButtons.clear();
  el('events').replaceChildren();
  el('proof').open = false;
}

function receive(data) {
  setIncident(data.id);
  const changed = snapshot?.phase !== data.phase ||
    JSON.stringify(snapshot?.allowed_actions) !== JSON.stringify(data.allowed_actions);
  snapshot = data;
  const cursor = journal.at(-1)?.sequence ?? 0;
  const additions = data.events.filter(event => event.sequence > cursor);
  journal.push(...additions);
  if (changed || additions.length) render();
}

async function refresh() {
  const version = ++readVersion;
  if (!incidentId) {
    const {active_id} = await request(api);
    if (version !== readVersion) return;
    setIncident(active_id);
  }
  if (!incidentId) {
    render();
    return;
  }
  const id = incidentId;
  const cursor = journal.at(-1)?.sequence ?? 0;
  try {
    const data = await request(api + '/' + id + '?after=' + cursor);
    if (version === readVersion && id === incidentId) receive(data);
  } catch (error) {
    if (version !== readVersion) return;
    if (error.status !== 404) throw error;
    setIncident(null);
    render();
  }
}

function showError(message) {
  el('error').hidden = !message;
  el('error').textContent = message;
}

async function poll() {
  try {
    if (!mutationPending && !recording) {
      await refresh();
      if (!recording && el('connection').textContent !== 'Local simulator') {
        el('connection').textContent = 'Local simulator';
      }
    }
  } catch {
    if (!recording) el('connection').textContent = 'Reconnecting…';
  } finally {
    setTimeout(poll, 400);
  }
}

async function mutate(suffix, body) {
  if (mutationPending) return;
  mutationPending = true;
  ++readVersion;
  showError('');
  render();
  try {
    const path = suffix === '/rerun' ? api + suffix :
      api + (incidentId && suffix ? '/' + incidentId + suffix : '');
    let result;
    try {
      result = await request(path, body);
    } catch (error) {
      if (suffix === '/actions' && !(error instanceof HttpError)) {
        // A lost HTTP response is ambiguous. Repeat the same action ID.
        result = await request(path, body);
      } else {
        throw error;
      }
    }
    if (suffix === '/rerun') {
      recording = null;
      el('connection').textContent = 'Local simulator';
    }
    if (result.events) receive(result);
    await refresh();
  } catch (error) {
    if (!recording && error.data?.active_id) {
      setIncident(error.data.active_id);
      try { await refresh(); } catch { /* Polling will reconnect. */ }
    } else {
      showError(error.message);
    }
  } finally {
    mutationPending = false;
    render();
  }
}

function button(text, click, className = '') {
  const node = document.createElement('button');
  node.type = 'button';
  node.className = className;
  node.textContent = text;
  node.addEventListener('click', click);
  return node;
}

function sendAction(action, args) {
  return mutate('/actions', {id: crypto.randomUUID(), action, args});
}

function renderControls() {
  const phase = snapshot?.phase;
  const allowed = snapshot?.allowed_actions ?? {};
  const last = journal.findLast(event => event.type === 'action_finished')?.evidence;
  const startupError = journal.findLast(event => event.type === 'startup_failed')?.evidence.error;
  const active = journal.findLast(event => ['action_started', 'action_finished'].includes(event.type));
  const replay = snapshot?.replay;
  const pending = mutationPending || active?.type === 'action_started' || replay?.status === 'running';
  const instruction = recording ? 'Recorded events are read-only.' :
    replay?.status === 'running' ? 'Rerunning the recorded actions on a fresh cluster…' :
    pending ? 'Waiting for the live action to finish…' :
    phaseText[phase] ?? 'Start a fresh exchange and Raft cluster.';
  el('control-heading').textContent = recording ? 'Recorded incident' : 'Live controls';
  el('instruction').textContent = instruction;
  el('outcome').textContent = last ?
    (actionNames[last.action] + ' · ' + (last.error ?? last.status)) : startupError ?? '';

  const key = JSON.stringify([phase, allowed, mutationPending, pending, !!recording, replay?.status]);
  if (key === renderedControls) return;
  renderedControls = key;
  const hasFocus = el('actions').contains(document.activeElement);
  const controls = [];
  if (!recording && (!phase || phase === 'closed')) {
    controls.push(button('Start incident', () => mutate('', {}), 'primary'));
  }
  for (const [action, argsSpec] of Object.entries(allowed)) {
    if (action === 'retry_original_submission') {
      for (const reconnect of argsSpec.reconnect) {
        const label = reconnect ? 'Retry original order' : 'Retry against stopped leader';
        controls.push(button(label, () => sendAction(action, {reconnect})));
      }
    } else {
      controls.push(button(actionNames[action], () => sendAction(action, {}), 'primary'));
    }
  }
  if (!recording && !replay && phase && !['closing', 'closed'].includes(phase)) {
    controls.push(button('Close incident', () => mutate('/close', {})));
  }
  for (const control of controls) control.disabled = mutationPending;
  el('actions').replaceChildren(...controls);
  const next = pending ? null : controls.find(control => control.classList.contains('primary'));
  if (hasFocus) {
    if (next) next.focus();
    else {
      el('control-heading').tabIndex = -1;
      el('control-heading').focus();
    }
  } else if (document.activeElement === el('control-heading') && next) {
    next.focus();
  }
}

function orderFromReply(reply) {
  const [ok, , state, filled, total] = reply.split(' ');
  if (ok !== 'OK') return null;
  const status = {OPEN: 'Open', PARTIAL: 'Partially filled', FILLED: 'Filled'}[state] ?? state;
  return {status, filled: Number(filled), working: Number(total) - Number(filled)};
}

function incidentState(events) {
  const state = {attempts: [], proof: [], wire: []};
  for (const event of events) {
    const data = event.evidence;
    switch (event.type) {
      case 'leader_observed':
        state.leader = data.member;
        state.term = data.term;
        break;
      case 'leader_stopped':
        state.stopped = data.member;
        state.leader = null;
        state.crash = event.elapsed_ns;
        break;
      case 'replacement_observed':
        state.leader = data.member;
        state.term = data.term;
        state.elected = event.elapsed_ns;
        state.proof.push(event);
        break;
      case 'gateway_claimed':
        if (state.elected !== undefined) state.proof.push(event);
        break;
      case 'ready':
        if (state.elected !== undefined) {
          state.ready = event.elapsed_ns;
          state.proof.push(event);
        }
        break;
      case 'recovery_rpc':
        if (state.elected !== undefined && state.ready === undefined) state.wire.push(event);
        break;
      case 'submission_attempt':
        state.attempts.push(event);
        if (data.reply?.startsWith('OK ')) state.trader = orderFromReply(data.reply);
        else if (!state.trader) state.trader = {status: 'Status unknown'};
        break;
      case 'order_verified':
        state.trader = orderFromReply(data.reply);
        state.proof.push(event);
        break;
      case 'risk_verified':
        state.risk = data.reply;
        state.proof.push(event);
        break;
      case 'order_observed':
      case 'order_filled':
        state.venue = orderFromReply(data.reply);
        break;
      case 'incident_closed':
        state.closed = true;
        break;
    }
  }
  return state;
}

function formatTime(ns) {
  return ns >= 1e9 ? (ns / 1e9).toFixed(2) + ' s' : (ns / 1e6).toFixed(1) + ' ms';
}

function renderState(state) {
  el('term').textContent = state.term ? 'Term ' + state.term : 'Awaiting incident';
  el('nodes').replaceChildren(...names.map(name => {
    const li = document.createElement('li');
    const member = document.createElement('strong');
    const role = document.createElement('span');
    member.textContent = name;
    role.textContent = state.closed || state.stopped === name ? 'Stopped' :
      state.leader === name ? 'Leader' : state.leader ? 'Follower' :
        state.crash === undefined ? '—' : 'Election pending';
    li.className = role.textContent.toLowerCase();
    li.append(member, role);
    return li;
  }));
  for (const [id, value] of [['election', state.elected], ['ready', state.ready]]) {
    el(id).textContent = value === undefined ? '—' : formatTime(value - state.crash);
  }
  for (const source of ['trader', 'venue']) {
    const view = state[source];
    el(source + '-state').textContent = view?.status ?? '—';
    el(source + '-state').classList.toggle('unknown', view?.status === 'Status unknown');
    el(source + '-filled').textContent = view?.filled ?? '—';
    el(source + '-working').textContent = view?.working ?? '—';
  }
  let comparison = '';
  if (state.risk && state.trader && state.venue) {
    const matches = state.trader.filled === state.venue.filled && state.trader.working === state.venue.working;
    const reserved = state.risk.split(' ').at(-1);
    comparison = matches
      ? 'Trader and exchange agree. Reserved exposure is ' + reserved + ' units.'
      : 'Trader and exchange quantities differ.';
  } else if (state.trader?.status === 'Status unknown') {
    comparison = 'The trader is waiting for confirmation of the original order.';
  }
  el('comparison').textContent = comparison;
  el('attempts').replaceChildren(...state.attempts.map((event, i) => {
    const row = document.createElement('tr');
    const {member, reply, outcome} = event.evidence;
    for (const value of [i + 1, member, reply ?? (outcome === 'ConnectionRefusedError' ? 'Connection refused' : outcome)]) {
      row.insertCell().textContent = value;
    }
    return row;
  }));
  el('no-attempts').hidden = state.attempts.length > 0;
  el('proof').hidden = state.ready === undefined;
  el('proof-steps').replaceChildren(...state.proof.map(event => evidenceItem(event, eventLabel(event))));
  el('wire').replaceChildren(...state.wire.map(event => evidenceItem(event, null)));
}

function eventLabel({type, evidence: data}) {
  switch (type) {
    case 'leader_observed': return data.member + ' observed as leader';
    case 'leader_stopped': return data.member + ' stopped';
    case 'replacement_observed': return data.member + ' observed as leader in term ' + data.term;
    case 'gateway_claimed': return 'Venue granted the trading session to ' + data.member;
    case 'ready': return 'READY returned by ' + data.member;
    case 'submission_attempt':
      if (data.reply === 'ERR UNAVAILABLE') return 'Trader received no acknowledgment';
      if (!data.reply) return 'Trader could not reach ' + data.member;
      return 'Trader received a reply to the original request';
    case 'order_observed': return 'Exchange confirmed the order was open';
    case 'order_filled': return 'Exchange filled 4 units';
    case 'order_verified': return 'Trader confirmed 4 filled and 6 working';
    case 'risk_verified': return 'OMS verified reserved exposure';
    case 'startup_failed': return 'Cluster startup failed';
    case 'incident_closed': return data.error ? 'Lab closed with an error' : 'Lab closed';
    case 'replay_finished': return data.status === 'passed' ? 'Rerun assertions passed' : 'Rerun diverged';
    case 'action_finished': return actionNames[data.action] + ' failed';
    default: return type;
  }
}

function evidenceItem(event, label) {
  const {command, reply} = event.evidence;
  const item = document.createElement('li');
  if (label) item.textContent = label + ' · ' + formatTime(event.elapsed_ns);
  if (command || reply) {
    const detail = document.createElement('code');
    detail.textContent = [command, reply].filter(Boolean).join(' → ');
    item.append(detail);
  }
  return item;
}

function renderTimeline() {
  const shown = journal.filter(event => !['action_started', 'recovery_rpc'].includes(event.type) &&
    (event.type !== 'action_finished' || event.evidence.status === 'failed'));
  for (const event of shown) {
    if (timelineButtons.has(event.sequence)) continue;
    const item = document.createElement('li');
    const control = button('', () => {
      selected = event.sequence;
      render();
    });
    const time = document.createElement('span');
    time.className = 'event-time';
    time.textContent = formatTime(event.elapsed_ns);
    const label = document.createElement('span');
    label.textContent = eventLabel(event);
    control.append(time, label);
    item.append(control);
    el('events').append(item);
    timelineButtons.set(event.sequence, control);
  }
  for (const [sequence, control] of timelineButtons) {
    control.setAttribute('aria-current', String(sequence === (selected ?? shown.at(-1)?.sequence)));
  }
  el('empty-timeline').hidden = shown.length > 0;
  el('live').hidden = selected === null;
  el('live').textContent = recording ? 'Back to end' : 'Back to live';
  const view = recording ? (selected === null ? 'End of recording' : 'Historical view · recording') :
    (selected === null ? 'Live view' : 'Historical view · live controls remain active');
  if (el('view').textContent !== view) el('view').textContent = view;
}

function render() {
  renderControls();
  renderRecordingControls();
  renderTimeline();
  const events = selected === null ? journal : journal.slice(0, selected);
  renderState(incidentState(events));
}

function renderRecordingControls() {
  const replay = recording?.replay ?? snapshot?.replay;
  let status = recording ? 'Viewing a ' + recording.status + ' recording.' :
    'Save a run or open a JSON recording.';
  if (replay?.status === 'passed') status = 'Rerun matched all recorded assertions.';
  if (replay?.status === 'failed') {
    status = replay.assertion ?
      'First mismatch in ' + replay.assertion.replaceAll('_', ' ') + '. Expected ' +
      JSON.stringify(replay.expected) + ', observed ' + JSON.stringify(replay.observed) + '.' :
      'Rerun stopped. ' + replay.error;
  }
  if (replay?.status === 'running') status = 'Rerun in progress.';
  if (el('recording-status').textContent !== status) el('recording-status').textContent = status;
  el('timing-note').textContent = replay ? 'Rerun timings are observed on the fresh cluster.' :
    'Guided timings include presenter pauses.';
  el('export-recording').hidden = !recording && !snapshot;
  el('original-recording').hidden = !!recording || !snapshot?.replay || replay?.status === 'running';
  el('exit-recording').hidden = !recording;
  el('rerun-recording').hidden = recording?.status !== 'complete';
  for (const control of el('recording-actions').querySelectorAll('button')) {
    control.disabled = mutationPending;
  }
}

function viewRecording(data) {
  const checked = readRecording(data);
  if (!recording) beforeRecordingId = incidentId;
  ++readVersion;
  resetTimeline();
  recording = checked;
  journal = checked.events;
  el('connection').textContent = 'Offline recording';
  showError('');
  render();
}

el('open-recording').addEventListener('click', () => el('recording-file').click());
el('recording-file').addEventListener('change', async event => {
  const file = event.target.files[0];
  event.target.value = '';
  if (!file || mutationPending) return;
  try {
    if (file.size > maxRecordingBytes) throw Error('Recording exceeds the 2 MiB limit.');
    viewRecording(JSON.parse(await file.text()));
  } catch (error) {
    showError(error.message);
  }
});
el('export-recording').addEventListener('click', async () => {
  try {
    downloadRecording(recording ?? await request(api + '/' + incidentId + '/recording'));
  } catch (error) {
    showError(error.message);
  }
});
el('original-recording').addEventListener('click', async () => {
  try {
    viewRecording(await request(api + '/' + incidentId + '/source'));
  } catch (error) {
    showError(error.message);
  }
});
el('rerun-recording').addEventListener('click', () => {
  if (recording?.status === 'complete') mutate('/rerun', recording);
});
el('exit-recording').addEventListener('click', () => {
  recording = null;
  resetTimeline();
  setIncident(beforeRecordingId);
  showError('');
  render();
  refresh().catch(error => showError(error.message));
});

el('live').addEventListener('click', () => {
  selected = null;
  render();
  const current = el('events').querySelector('[aria-current="true"]');
  current?.focus();
});

poll();
