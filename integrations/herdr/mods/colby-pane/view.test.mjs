import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

const source = await readFile(new URL('./main.js', import.meta.url), 'utf8');
function header(pane, terminals) {
  const node = () => {
    const value = { children: [] };
    const proxy = new Proxy(value, { get(target, key) {
      if (key in target) return target[key];
      return (...args) => {
        if (key === 'child') target.children.push(args[0]);
        if (key === 'when' && args[0]) args[1](proxy);
        return proxy;
      };
    } });
    return proxy;
  };
  const globals = { View: class {}, div: node, svg: node, image: node, h_flex: node,
    panes: () => [pane], terminals: () => terminals, props: () => ({ pane: pane.pane }),
    theme: () => ({}), home: () => 'C:/Users/Colby', run() {}, openOverlay() {}, focused: () => ({ pane: pane.pane }), layout: () => ({}) };
  const Pane = new Function(...Object.keys(globals), source.replace(/^import .*;\r?\n/gm, '').replace('export default class Pane', 'return class Pane'))(...Object.values(globals));
  const view = new Pane();
  view.init();
  const text = n => typeof n === 'string' ? n : (n?.children ?? []).map(text).join(' ');
  return text(view.render());
}
const pane = { pane: 'p1', terminal: 't1', tab: 'a', title: 'terminal title', program: { agent: true, name: 'omp' } };
test('custom name stays with its terminal across pane and tab changes', () => {
  const records = [{ address: 't1', labels: { 'colby.pane-name': '边界检查' } }, { address: 't2', labels: { 'colby.pane-name': '业务实现' } }];
  assert.match(header(pane, records), /边界检查/);
  assert.match(header({ ...pane, pane: 'p3', tab: 'b' }, records), /边界检查/);
  assert.match(header({ ...pane, terminal: 't2' }, records), /业务实现/);
});
test('cleared or absent custom name uses the program title', () => {
  assert.match(header(pane, [{ address: 't1', labels: {} }]), /omp/);
  assert.match(header(pane, [{ address: 't1', labels: { 'colby.pane-name': '' } }]), /omp/);
});
test('official pane names take precedence over legacy terminal labels', () => {
  const records = [{ address: 't1', labels: { 'colby.pane-name': 'Legacy terminal name' } }];
  assert.match(header({ ...pane, name: 'Official pane name' }, records), /Official pane name/);
  assert.doesNotMatch(header({ ...pane, name: 'Official pane name' }, records), /Legacy terminal name/);
});
