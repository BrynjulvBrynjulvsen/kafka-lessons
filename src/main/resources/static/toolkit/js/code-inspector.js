/** An inline inspector. Callers supply actual source; this never fetches or executes it. */
export function mountCodeInspector(root, initial = {}) {
  const document = root.ownerDocument;
  const element = document.createElement('details');
  element.className = 'demo-code-inspector';
  const summary = document.createElement('summary');
  const origin = document.createElement('p');
  const pre = document.createElement('pre');
  const code = document.createElement('code');
  pre.append(code);
  pre.tabIndex = 0;
  element.append(summary, origin, pre);
  let disposed = false;
  function update({ title = 'Inspect code', source = '', sourceLabel = 'Source not specified', language = '' } = {}) {
    if (disposed) return;
    if (![title, source, sourceLabel, language].every(value => typeof value === 'string')) {
      throw new TypeError('Inspector fields must be text');
    }
    summary.textContent = title;
    origin.textContent = sourceLabel;
    code.textContent = source;
    code.dataset.language = language;
    pre.setAttribute('aria-label', title);
  }
  update(initial);
  root.append(element);
  return { update, dispose() { disposed = true; element.remove(); } };
}
