import { mountSourceStatus } from '/toolkit/js/source-status.js';
import { node, groupName } from './experiment-view.js';
export function mountGroups(root) {
  const view = root.querySelector('[data-role="experiment-view"]');
  const host = node('div', '', 'group-source');
  const status = mountSourceStatus(host);
  let transportText = 'Waiting for stream';
  let source;
  function renderStatus() { status.update({ ...source, transportText }); }
  function reset() {
    source = { state: 'unknown', text: 'Waiting for experiment offsets' };
    renderStatus();
    view.replaceChildren(host, node('p', 'Start a demo member. Browser viewers are not group members.'));
  }
  reset();
  return { reset, onRecord() {}, onTransport(detail) {
    transportText = detail.text;
    renderStatus();
  }, onExperiment(s) {
    const stale = s.error?.startsWith('STALE') || s.at - s.sampledAt > 5000;
    const state = s.error ? (s.error.startsWith('STALE') ? 'stale' : 'error')
      : !s.sampledAt ? 'unknown' : stale ? 'stale' : 'fresh';
    source = {
      state, sampledAt: s.sampledAt ? new Date(s.sampledAt).toLocaleTimeString() : null,
      text: s.error || (state === 'unknown' ? 'Waiting for broker offsets'
        : `${stale ? 'STALE · ' : ''}Broker sample · non-atomic`),
    };
    renderStatus();
    view.replaceChildren(host);
    s.groups.forEach(group => {
      const panel = node('article', '', 'group-panel'); panel.append(node('h3', `Group ${groupName(group)}`));
      const members = s.members.filter(m => m.group === group && m.state !== 'stopped');
      panel.append(node('p', `Topic partitions: ${s.partitions.map(p => `P${p}`).join(' · ')}`, 'legend'));
      if (!members.length) panel.append(node('p', 'No active members'));
      members.forEach(member => {
        const row = node('div', '', 'member');
        const delivery = [...s.events].reverse().find(e => e.member === member.id && e.kind === 'delivered');
        row.append(node('strong', `${member.id} · ${member.state}`));
        const links = node('div', '', 'assignment-links');
        if (!member.assignment.length) links.append(node('span', 'No assigned partitions'));
        member.assignment.forEach(p => links.append(node('span', `P${p} →`, 'assignment-chip')));
        row.append(links);
        if (delivery) row.append(node('small', `Last observed: P${delivery.partition} / offset ${delivery.offset} · ${delivery.detail ?? ''}`));
        panel.append(row);
      });
      const error = [...s.events].reverse().find(e => e.group === group && e.kind === 'worker-error');
      if (error) panel.append(node('p', `Worker error: ${error.detail}`, 'command-status'));
      view.append(panel);
    });
  } };
}
