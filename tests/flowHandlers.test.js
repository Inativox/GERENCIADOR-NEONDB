const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const vm = require('node:vm');
const { createRequire } = require('node:module');
const ExcelJS = require('exceljs');
function fixture(t, environment = {}) {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'flow-handler-'));
    t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
    const handlers = new Map(), events = new Map(), settings = new Map(), pools = [], dialogPaths = [];
    const sender = { send() {} }, state = { currentUser: { username: 'Davi', role: 'admin' }, mainWindow: { webContents: sender } };
    let options, cleaning = false, bqError = null, token = null; const clients = [];
    let loadOptions = async () => ({ options: [{ value: 'SP', label: 'SP' }], hasMore: false });
    const manager = { bootstrap: () => ({ user: state.currentUser, flows: [], jobs: [] }), isBusy: () => false,
        save: input => input, delete() {}, start: input => ({ id: 'synthetic', input }), resume: id => ({ id }), cancel() {}, cancelActive() {}, output: () => { throw new Error('Arquivo não pertence'); } };
    class Store { get(key) { return settings.get(key); } set(key, value) { settings.set(key, value); } }
    class Pool { constructor(config) { this.config = config; pools.push(this); } async end() { this.ended = true; } }
    const filename = path.resolve('src/main/handlers/fluxos.js'), actual = createRequire(filename), module = { exports: {} };
    const mocks = { electron: { ipcMain: { handle: (name, fn) => handlers.set(name, fn), on: (name, fn) => events.set(name, fn) }, app: { getPath: () => directory, on() {} }, shell: { openPath: async () => '' }, dialog: { showOpenDialog: async () => ({ canceled: !dialogPaths.length, filePaths: dialogPaths.splice(0) }) } },
        'electron-store': Store, pg: { Pool }, '../state': state, '../runtimeConfig': { getFastwayCredentials: () => null, fastwayStatus: () => false, saveFastway() {} }, './limpeza': { isCleaning: () => cleaning },
        '../flows/manager': { createFlowManager: value => { options = value; return manager; } },
        '../flows/receita': { getReceitaMetadata: async pool => { assert.ok(pool.config.connectionString); return {}; } },
        '../flows/receitaOptions': { createReceitaOptions: () => ({ load: input => loadOptions(input), close: async () => {} }) },
        // Chave da Ponte guardada em memória; o cliente falso responde ao teste e à raiz.
        '../ponteAcesso': { createPonteAcesso: () => ({ token: () => token, configured: () => Boolean(token), validate: value => { if (!/^mbf_\w{20,}$/.test(String(value || '').trim())) throw Object.assign(new Error('Cole a chave da Ponte de Dados inteira. Ela começa com mbf_.'), { code: 'FLOW_VALIDATION' }); return value.trim(); }, save: value => { token = value.trim(); } }) },
        '../flows/ponte': { createPonteClient: options => { clients.push(options); return { test: async () => { if (bqError) throw bqError; return { success: true, message: 'Acesso à Ponte de Dados verificado.' }; }, loadRoot: async () => { if (bqError) throw bqError; return { documents: [], info: { source: 'bq' } }; } }; } } };
    vm.runInNewContext(fs.readFileSync(filename, 'utf8'), { require: name => Object.hasOwn(mocks, name) ? mocks[name] : actual(name), module, exports: module.exports, process: { platform: process.platform, env: { RECEITA_DATABASE_URL: 'postgresql://synthetic/environment', ...environment } }, Buffer }, { filename });
    module.exports.register();
    return { directory, handlers, settings, pools, sender, state, dialogPaths, exported: module.exports, options: () => options,
        invoke: (name, value, from = sender) => handlers.get(name)({ sender: from }, value), setCleaning: value => { cleaning = value; },
        failBq: code => { bqError = code ? Object.assign(new Error('Acesso BQ precisa ser verificado.'), { code }) : null; }, clients, token: () => token, setToken: value => { token = value; },
        setOptionsLoader: loader => { loadOptions = loader; } };
}
test('every flow IPC rejects unauthorized role and foreign renderer before action', async t => {
    const f = fixture(t);
    for (const [name] of f.handlers) { const response = await f.invoke(name, {}, {}); assert.equal(response.success, false, name); assert.match(response.message, /Acesso negado/); }
    for (const role of ['limited', 'master']) { f.state.currentUser.role = role; for (const [name] of f.handlers) assert.equal((await f.invoke(name, {})).success, false, name); }
});
test('native folder selection gates start and manual cleaning excludes flow start/resume', async t => {
    const f = fixture(t);
    assert.equal((await f.invoke('flows-start', { flowId: 'x', outputDirectory: f.directory })).success, false);
    f.dialogPaths.push(f.directory); assert.equal((await f.invoke('flows-select-folder')).path, f.directory);
    assert.equal((await f.invoke('flows-start', { flowId: 'x', outputDirectory: f.directory })).success, true);
    f.setCleaning(true); assert.equal((await f.invoke('flows-start', { flowId: 'x', outputDirectory: f.directory })).success, false);
    assert.equal((await f.invoke('flows-resume', 'job')).success, false);
    assert.equal((await f.invoke('flows-configure-bq', { token: 'mbf_' + 'a'.repeat(48) })).success, false);
    assert.equal((await f.invoke('flows-open-output', { jobId: 'x', path: 'else' })).success, false);
});

test('cache folder selection is native, remembered and separate from historical records', async t => {
    const f = fixture(t);
    assert.equal(f.options().getCacheDirectory(), path.join(f.directory, 'flows'));
    assert.equal((await f.invoke('flows-select-cache-folder')).cancelled, true);
    f.dialogPaths.push(f.directory);
    const selected = await f.invoke('flows-select-cache-folder');
    assert.equal(selected.success, true);
    assert.equal(selected.path, path.join(f.directory, 'Gerenciador-cache'));
    assert.equal(f.options().getCacheDirectory(), selected.path);
    assert.ok(f.options().getCacheDirectories().includes(path.join(f.directory, 'flows')));
    assert.equal(f.options().baseDirectory, path.join(f.directory, 'flows'));
});
test('Receita access validates before saving, replaces environment fallback and never returns secret', async t => {
    const f = fixture(t), uri = 'postgresql://synthetic/selected';
    assert.equal((await f.invoke('flows-configure-receita', { connectionString: 'invalid' })).success, false); assert.equal(f.pools.length, 0);
    const result = await f.invoke('flows-configure-receita', { connectionString: uri });
    assert.equal(result.success, true); assert.equal(f.settings.get('receita_connection_string'), uri); assert.equal(f.pools[0].ended, true);
    assert.equal(f.options().resolveConnections({ enrichment: { enabled: false }, cleaning: { blocklist: false, enabled: false } }).receita, uri);
    const boot = await f.invoke('flows-bootstrap'); assert.equal(boot.access.receitaConfigured, true); assert.ok(!JSON.stringify(boot).includes(uri));
});

test('flows use the Neon login connection before environment defaults while Receita stays separate', async t => {
    const f = fixture(t, { DATABASE_URL: 'postgresql://synthetic/environment-neon' });
    f.settings.set('db_connection_string', 'postgresql://synthetic/login-neon'); f.setToken('mbf_' + 'e'.repeat(48));
    const flow = { enrichment: { enabled: true }, cleaning: { blocklist: true, enabled: true, invalidPhones: true } };
    assert.equal(f.options().resolveConnections(flow).enrichment, 'postgresql://synthetic/login-neon');
    assert.equal(f.options().resolveConnections(flow).receita, 'postgresql://synthetic/environment');
    f.state.pool = { options: { connectionString: 'postgresql://synthetic/active-login' } };
    assert.equal(f.options().resolveConnections(flow).enrichment, 'postgresql://synthetic/active-login');
    const bootstrap = await f.invoke('flows-bootstrap');
    assert.equal(bootstrap.access.neonConfigured, true);
    assert.ok(!JSON.stringify(bootstrap).includes('postgresql://'));
});

test('Receita options IPC returns bounded selections and discards results after the session changes', async t => {
    const f = fixture(t);
    const result = await f.invoke('flows-receita-options', { field: 'uf' });
    assert.equal(result.success, true); assert.equal(result.options[0].value, 'SP');
    let finish;
    f.setOptionsLoader(() => new Promise(resolve => { finish = resolve; }));
    const pending = f.invoke('flows-receita-options', { field: 'uf' });
    f.state.currentUser = { username: 'Outro', role: 'admin' };
    finish({ options: [{ value: 'SP', label: 'SP' }] });
    const stale = await pending;
    assert.equal(stale.success, false); assert.equal(stale.options, undefined); assert.match(stale.message, /sessão mudou/);
});
test('CSV root reader preserves leading zeros and validates headers/empty/cancel', async t => {
    const f = fixture(t), file = path.join(f.directory, 'root.csv');
    fs.writeFileSync(file, '\uFEFF CNPJ ;Nome\n04.252.011/0001-10;Sintética\n4252011000110;Repetida\n0000000000000;Inválida');
    assert.deepEqual(Array.from((await f.exported.readRootFile(file)).documents), ['04252011000110']);
    fs.writeFileSync(file, 'Nome;Fone\nSintética;11912345678'); await assert.rejects(f.exported.readRootFile(file), /coluna/);
    fs.writeFileSync(file, 'CNPJ\n00000000000000'); await assert.rejects(f.exported.readRootFile(file), /sem documentos/);
    const controller = new AbortController(); controller.abort(); fs.writeFileSync(file, 'CNPJ\n04252011000110'); await assert.rejects(f.exported.readRootFile(file, controller.signal), /cancelada/);
});
test('XLSX root streams first sheet only and keeps CNPJ text intact', async t => {
    const f = fixture(t), file = path.join(f.directory, 'root.xlsx');
    const workbook = new ExcelJS.Workbook(), sheet = workbook.addWorksheet('Raiz'); sheet.addRow(['CNPJ']); sheet.addRow(['04252011000110']);
    const second = workbook.addWorksheet('Other'); second.addRow(['Name']); await workbook.xlsx.writeFile(file);
    assert.deepEqual(Array.from((await f.exported.readRootFile(file)).documents), ['04252011000110']);
});
test('the Ponte key is checked on the hub before it is saved and never comes back to the screen', async t => {
    const f = fixture(t);
    const TOKEN = 'mbf_' + 'b'.repeat(48);
    assert.match((await f.invoke('flows-configure-bq', { token: 'abc' })).message, /começa com mbf_/);
    f.failBq('BQ_CREDENTIAL_INVALID');
    const refused = await f.invoke('flows-configure-bq', { token: TOKEN });
    assert.equal(refused.success, false); assert.equal(refused.code, 'BQ_CREDENTIAL_INVALID'); assert.equal(f.token(), null);
    f.failBq(null);
    const saved = await f.invoke('flows-configure-bq', { token: TOKEN });
    assert.equal(saved.success, true); assert.equal(f.token(), TOKEN); assert.equal(f.clients.at(-1).token, TOKEN);
    const bootstrap = await f.invoke('flows-bootstrap');
    assert.equal(bootstrap.access.bqConfigured, true); assert.ok(!JSON.stringify(bootstrap).includes(TOKEN));
    assert.equal((await f.invoke('flows-test-bq')).success, true);
    assert.equal(f.handlers.has('flows-renew-bq'), false); assert.equal(f.handlers.has('flows-bq-auto-login'), false);
});
test('the root from BigQuery goes through the Ponte client with the saved key', async t => {
    const f = fixture(t); f.setToken('mbf_' + 'c'.repeat(48));
    assert.equal((await f.options().resolveRoot({ pipelines: [90], cleaning: { enabled: true, rootSource: 'bq' } }, {})).info.source, 'bq');
    assert.equal(f.clients.at(-1).token, 'mbf_' + 'c'.repeat(48));
});

test('BigQuery Receita source needs no Receita database and hands the worker only the Ponte key', async t => {
    const f = fixture(t, { RECEITA_DATABASE_URL: '', BQ_PROJECT: 'synthetic-project' });
    f.settings.set('db_connection_string', 'postgresql://synthetic/login-neon');
    const flow = { generation: { source: 'bq' }, enrichment: { enabled: true }, cleaning: { blocklist: true, enabled: true } };
    assert.throws(() => f.options().resolveConnections(flow), /chave da Ponte de Dados/);
    f.setToken('mbf_' + 'd'.repeat(48));
    const connections = f.options().resolveConnections(flow);
    assert.deepEqual(JSON.parse(JSON.stringify(connections)), { enrichment: 'postgresql://synthetic/login-neon', bq: { token: 'mbf_' + 'd'.repeat(48) } });
    assert.throws(() => f.options().resolveConnections({ ...flow, generation: { source: 'neon' } }), /base da Receita/);
    f.settings.delete('db_connection_string');
    assert.throws(() => f.options().resolveConnections(flow), /enriquecimento/);
});
