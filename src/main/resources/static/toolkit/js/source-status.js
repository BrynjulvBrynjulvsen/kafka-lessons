/** Present application-assessed source freshness independently of transport state.
 * No clocks, polling, network requests or domain inference are owned here.
 */
export function mountSourceStatus(root) {
  const document = root.ownerDocument;
  const source = document.createElement('span');
  const transport = document.createElement('span');
  const timestamp = document.createElement('span');
  const element = document.createElement('div');
  element.className = 'demo-source-status';
  element.setAttribute('role', 'status');
  element.setAttribute('aria-live', 'polite');
  element.append(source, transport, timestamp);
  root.append(element);
  let disposed = false;
  function update({ state = 'unknown', text = 'Source freshness unknown', sampledAt = null,
    transportText = 'Transport not reported' } = {}) {
    if (disposed) return;
    if (!['unknown', 'fresh', 'stale', 'error'].includes(state)) throw new TypeError('Invalid source state');
    if (typeof text !== 'string' || typeof transportText !== 'string'
      || (sampledAt !== null && typeof sampledAt !== 'string')) throw new TypeError('Status fields must be text');
    element.dataset.state = state;
    source.textContent = text;
    transport.textContent = transportText;
    timestamp.textContent = sampledAt === null ? 'Source timestamp unavailable' : `Source timestamp: ${sampledAt}`;
  }
  update();
  return { update, dispose() { disposed = true; element.remove(); } };
}
