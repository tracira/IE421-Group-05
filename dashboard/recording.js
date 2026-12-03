export const maxRecordingBytes = 2 * 1024 * 1024;

const commands = new Set([
  'submit_with_lost_ack', 'stop_original_leader', 'fill_four', 'recover', 'retry_original_submission',
]);
const sources = new Set(['trader', 'cluster', 'controller', 'venue']);
const eventFields = {
  leader_observed: ['member', 'term'],
  leader_stopped: ['member', 'term'],
  replacement_observed: ['member', 'term'],
  gateway_claimed: ['member', 'term', 'command', 'reply'],
  ready: ['member', 'term', 'reply'],
  recovery_rpc: ['command', 'reply'],
  submission_attempt: ['member', 'term', 'outcome'],
  order_observed: ['reply'],
  order_filled: ['reply'],
  order_verified: ['reply'],
  risk_verified: ['reply'],
  action_started: ['action', 'status'],
  action_finished: ['action', 'status'],
  startup_failed: ['error'],
  incident_closed: [],
  replay_finished: ['status'],
};
const parameters = {
  order_id: 'trade', request_id: 's1', fill_id: 'f1', instrument: 'ES',
  side: 'BUY', quantity: 10, price: 100, fill_quantity: 4,
};
const isObject = data => data !== null && typeof data === 'object' && !Array.isArray(data);

export function readRecording(data) {
  if (!isObject(data) || data.version !== 1 || data.scenario !== 'lost-acknowledgment') {
    throw Error('Unsupported incident recording or version.');
  }
  if (!isObject(data.parameters) ||
      Object.entries(parameters).some(([key, value]) => data.parameters[key] !== value) ||
      !['complete', 'partial', 'failed'].includes(data.status) ||
      !Array.isArray(data.events) || !Array.isArray(data.actions) ||
      (data.status === 'complete' && !isObject(data.assertions))) {
    throw Error('The recording is missing required scenario data.');
  }
  for (const [index, step] of data.actions.entries()) {
    if (!isObject(step) || !commands.has(step.action) || !isObject(step.args) ||
        typeof step.id !== 'string' || !step.id || typeof step.trigger !== 'string') {
      throw Error('Invalid or unsupported action at step ' + (index + 1) + '.');
    }
    const keys = Object.keys(step.args);
    if (step.action === 'retry_original_submission' ?
        (keys.length !== 1 || typeof step.args.reconnect !== 'boolean') : keys.length !== 0) {
      throw Error('Invalid arguments at step ' + (index + 1) + '.');
    }
  }
  let previous = 0;
  let stopped = false;
  for (const [index, event] of data.events.entries()) {
    if (!isObject(event) || event.sequence !== index + 1 || !Number.isSafeInteger(event.elapsed_ns) ||
        event.elapsed_ns < previous || !sources.has(event.source) ||
        !Object.hasOwn(eventFields, event.type) || !isObject(event.evidence)) {
      throw Error('Invalid event at sequence ' + (index + 1) + '.');
    }
    const evidence = event.evidence;
    if (eventFields[event.type].some(key => key === 'term' ?
        !Number.isSafeInteger(evidence[key]) : typeof evidence[key] !== 'string') ||
        (event.type === 'submission_attempt' && evidence.reply != null && typeof evidence.reply !== 'string') ||
        (event.type === 'replacement_observed' && !stopped)) {
      throw Error('Invalid evidence at sequence ' + (index + 1) + '.');
    }
    if (event.type === 'leader_stopped') stopped = true;
    previous = event.elapsed_ns;
  }
  return data;
}

export function downloadRecording(data) {
  const file = new Blob([JSON.stringify(data, null, 2) + '\n'], {type: 'application/json'});
  const url = URL.createObjectURL(file);
  const link = document.createElement('a');
  link.href = url;
  link.download = 'oms-incident-' + (data.incident_id ?? 'recording') + '.json';
  document.body.append(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
