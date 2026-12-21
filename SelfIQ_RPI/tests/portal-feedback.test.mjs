import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

const html = readFileSync(new URL('../selfiq/index.html', import.meta.url), 'utf8');
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];

async function portal({ saved = false } = {}) {
  const elements = Object.fromEntries(
    [...html.matchAll(/\bid="([^"]+)"/g)].map(([, id]) =>
      [id, { textContent: '', value: '', disabled: false }]));
  let state = {
    estado: 'esperando_configuracion', segundos_para_cierre: null,
    registration_status: 'not_configured', registration_token_saved: saved,
  };
  let result = { ok: true, body: { message: 'Token guardado' } };
  let failStatus = false;
  const context = vm.createContext({
    document: { getElementById: id => elements[id] },
    setInterval() {},
    async fetch(path) {
      if (path === '/status') {
        if (failStatus) throw new Error('AP disconnected');
        return { ok: true, json: async () => ({ ...state }) };
      }
      if (result.error) throw new Error('Request failed');
      return { ok: result.ok, json: async () => result.body };
    },
  });
  vm.runInContext(script, context);
  await context.status();
  return {
    elements,
    poll: () => context.status(),
    setState: patch => { state = { ...state, ...patch }; },
    setResult: value => { result = value; },
    disconnect: () => { failStatus = true; },
    submit: () => {
      elements.branchtoken.value = 'test-token-'.repeat(4);
      return elements.backendform.onsubmit({ preventDefault() {} });
    },
  };
}

test('offline save stays confirmed across polling and AP loss', async () => {
  const p = await portal();
  await p.submit();
  const confirmation = p.elements.tokenstatus.textContent;
  assert.match(confirmation, /Token recibido y guardado/);
  assert.match(confirmation, /aún no confirma/);
  assert.equal(p.elements.branchtoken.value, '');
  assert.equal(p.elements.register.disabled, false);
  p.setState({ registration_status: 'backend_unavailable', registration_token_saved: true });
  await p.poll();
  assert.equal(p.elements.tokenstatus.textContent, confirmation);
  assert.match(p.elements.registration.textContent, /pendiente.*Wi-Fi/);
  p.disconnect();
  await p.poll();
  assert.equal(p.elements.tokenstatus.textContent, confirmation);
});

test('reload restores saved-token confirmation without claiming registration', async () => {
  const p = await portal({ saved: true });
  assert.match(p.elements.tokenstatus.textContent, /Token recibido y guardado/);
  assert.match(p.elements.registration.textContent, /pendiente/);
  p.setState({ estado: 'conectado', registration_status: 'registered' });
  await p.poll();
  assert.equal(p.elements.registration.textContent, 'Equipo registrado.');
});

test('rejected submissions remain visible after polling', async () => {
  const p = await portal({ saved: true });
  p.setResult({ ok: false, body: { detail: 'Revise el token de sucursal' } });
  await p.submit();
  await p.poll();
  assert.equal(p.elements.tokenstatus.textContent, 'Revise el token de sucursal');
  assert.notEqual(p.elements.branchtoken.value, '');
  assert.equal(p.elements.register.disabled, false);
});

test('network failure does not claim token was saved', async () => {
  const p = await portal();
  p.setResult({ error: true });
  await p.submit();
  await p.poll();
  assert.match(p.elements.tokenstatus.textContent, /No se pudo confirmar/);
  assert.equal(p.elements.register.disabled, false);
  assert.notEqual(p.elements.branchtoken.value, '');
});
