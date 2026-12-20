const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createPonteClient, telefoneDaPonte, LOTE_TELEFONES } = require('../src/main/flows/ponte');
const { createPonteAcesso } = require('../src/main/ponteAcesso');

const TOKEN = 'mbf_' + 'a'.repeat(48);
const fail = (status, motivo) => Object.assign(new Error('http'), { response: { status, data: motivo ? { motivo } : {} } });

// Hub falso: guarda cada pedido e responde pela função dada.
function fixture(answer) {
    const requests = [], sleeps = [];
    const http = { async request(options) { requests.push(options); return { data: await answer(options, requests.length) }; } };
    const client = createPonteClient({ token: TOKEN, baseUrl: 'https://hub.teste/api/v1/dados', http, sleep: async ms => { sleeps.push(ms); } });
    return { client, requests, sleeps };
}
const page = (linhas, extra = {}) => ({ id: 'r1', pronto: true, total: linhas.length, inicio: 0, colunas: ['cnpj', 'nome'], linhas, ...extra });
const rows = (start, count) => Array.from({ length: count }, (_, index) => [String(start + index), 'N']);

test('queryPages pede a consulta pelo nome com a chave no cabeçalho e entrega objetos', async () => {
    const f = fixture(() => page([['1', 'A'], ['2', null]]));
    const seen = [];
    const result = await f.client.queryPages({ consulta: 'receita_situacao', parametros: { cnpjs: ['1'] }, onPage: async items => { seen.push(...items); } });
    assert.deepEqual(seen, [{ cnpj: '1', nome: 'A' }, { cnpj: '2', nome: null }]);
    assert.equal(result.rows, 2);
    const [first] = f.requests;
    assert.equal(first.method, 'POST'); assert.equal(first.url, 'https://hub.teste/api/v1/dados/consultas/receita_situacao');
    assert.deepEqual(first.data, { parametros: { cnpjs: ['1'] }, tamanho: 20000 });
    assert.equal(first.headers['X-API-Key'], TOKEN);
    assert.ok(!JSON.stringify([first.url, first.params, first.data]).includes(TOKEN), 'a chave não vai na URL nem no corpo');
});

test('queryPages espera o resultado ficar pronto e lê as páginas seguintes por posição', async () => {
    const f = fixture(options => {
        if (options.method === 'POST') return { id: 'r1', pronto: false };
        if (options.params.inicio === 0 && f.requests.length === 2) return { id: 'r1', pronto: false };
        return page(rows(options.params.inicio, Math.min(options.params.tamanho, 5 - options.params.inicio)), { total: 5, inicio: options.params.inicio });
    });
    const seen = [];
    await f.client.queryPages({ consulta: 'bitrix_raiz', pageSize: 2, onPage: async items => { seen.push(...items.map(item => item.cnpj)); } });
    assert.deepEqual(seen, ['0', '1', '2', '3', '4']);
    assert.deepEqual(f.requests.slice(1).map(r => [r.method, r.url.endsWith('/consultas/resultado/r1'), r.params.inicio]), [['GET', true, 0], ['GET', true, 0], ['GET', true, 2], ['GET', true, 4]]);
});

test('queryPages em paralelo entrega uma página por vez, refaz página curta e não repete linhas', async () => {
    const total = 1003;
    const f = fixture(options => {
        if (options.method === 'POST') return page(rows(0, 100), { total });
        const start = options.params.inicio, size = options.params.tamanho;
        return page(rows(start, start === 100 ? 7 : Math.min(size, total - start)), { total, inicio: start });
    });
    const seen = []; let active = 0, overlap = false;
    const result = await f.client.queryPages({ consulta: 'bitrix_raiz', pageSize: 100, parallel: 3, onPage: async items => { active++; if (active > 1) overlap = true; await new Promise(r => setTimeout(r, 1)); seen.push(...items.map(item => item.cnpj)); active--; } });
    assert.equal(overlap, false);
    assert.equal(seen.length, total); assert.equal(new Set(seen).size, total); assert.equal(result.rows, total);
    assert.ok(f.requests.some(r => r.params?.inicio === 107));
});

test('queryPages tenta de novo quando o hub falha ou não responde, e para depois de três tentativas', async () => {
    let calls = 0;
    const f = fixture(() => { calls++; if (calls === 1) throw fail(502, 'erro_bigquery'); if (calls === 2) throw Object.assign(new Error('ECONNRESET'), { code: 'ECONNRESET' }); return page([['1', 'A']]); });
    assert.equal((await f.client.queryPages({ consulta: 'blocklist_resumo' })).rows, 1);
    assert.deepEqual(f.sleeps, [1000, 4000]);
    const g = fixture(() => { throw fail(503); });
    await assert.rejects(g.client.queryPages({ consulta: 'blocklist_resumo' }), error => error.code === 'FLOW_VALIDATION' && /segunda a sexta, das 05h30 às 20h/.test(error.message));
    assert.equal(g.requests.length, 3);
});

test('queryPages espera o limite por minuto passar e segue', async () => {
    let calls = 0;
    const f = fixture(() => { if (++calls < 3) throw fail(429, 'limite_minuto'); return page([]); });
    await f.client.queryPages({ consulta: 'blocklist_resumo' });
    assert.deepEqual(f.sleeps, [15000, 25000]);
});

test('erros da Ponte viram mensagens do app, sem repetir a chave e sem tentar de novo', async () => {
    const cases = [[fail(401), 'BQ_CREDENTIAL_INVALID', /não vale mais/], [fail(403, 'sem_escopo'), 'FLOW_VALIDATION', /não tem acesso a estes dados/], [fail(403, 'suspenso'), 'FLOW_VALIDATION', /suspenso/],
        [fail(403, 'fora_horario'), 'FLOW_VALIDATION', /fora do horário/], [fail(422, 'limite_custo'), 'BQ_BYTES_LIMIT', /limite de custo/], [fail(400, 'parametro_invalido'), 'FLOW_VALIDATION', /Atualize o aplicativo/]];
    for (const [error, code, message] of cases) {
        const f = fixture(() => { throw error; });
        await assert.rejects(f.client.queryPages({ consulta: 'receita_opcoes' }), raised => raised.code === code && message.test(raised.message) && !raised.message.includes(TOKEN));
        assert.equal(f.requests.length, 1); assert.deepEqual(f.sleeps, []);
    }
});

test('sem chave cadastrada não chama o hub', async () => {
    let called = false;
    const client = createPonteClient({ token: null, http: { request: async () => { called = true; } } });
    await assert.rejects(client.queryPages({ consulta: 'blocklist_resumo' }), { code: 'BQ_CREDENTIAL_INVALID' });
    assert.equal(called, false);
});

test('cancelar no meio para a leitura e cancela o resultado no hub', async () => {
    const controller = new AbortController();
    const f = fixture(options => {
        if (options.url.endsWith('/cancelar')) return {};
        if (options.method === 'POST') return page(rows(0, 2), { total: 10 });
        controller.abort(); throw Object.assign(new Error('canceled'), { code: 'ERR_CANCELED' });
    });
    await assert.rejects(f.client.queryPages({ consulta: 'bitrix_raiz', pageSize: 2, signal: controller.signal }), /cancelada/);
    assert.ok(f.requests.some(r => r.method === 'POST' && r.url.endsWith('/consultas/resultado/r1/cancelar')));
});

test('erro de quem grava a página também cancela o resultado no hub', async () => {
    const f = fixture(options => options.url.endsWith('/cancelar') ? {} : page([['1', 'A']]));
    await assert.rejects(f.client.queryPages({ consulta: 'blocklist_resumo', onPage: async () => { throw new Error('disco cheio'); } }), /disco cheio/);
    assert.ok(f.requests.at(-1).url.endsWith('/cancelar'));
});

test('consulta da blocklist vai em lotes de 5.000 com os temporários e junta os bloqueados', async () => {
    const telefones = Array.from({ length: LOTE_TELEFONES + 2 }, (_, index) => String(11900000000 + index));
    const f = fixture(options => ({ bloqueados: [{ telefone: options.data.telefones[0], desde: '2026-12-01T10:00:00Z' }] }));
    const found = await f.client.consultarBlocklist(telefones, 'c6');
    assert.deepEqual(f.requests.map(r => [r.url.endsWith('/blocklist/consulta'), r.data.telefones.length, r.data.operacoes, r.data.incluir_temporarios]), [[true, 5000, ['c6'], true], [true, 2, ['c6'], true]]);
    assert.deepEqual(found.map(item => item.telefone), [telefones[0], telefones[5000]]);
});

test('incluir na blocklist soma os novos de cada lote e manda a origem como motivo', async () => {
    const telefones = Array.from({ length: LOTE_TELEFONES + 1 }, (_, index) => String(11900000000 + index));
    const f = fixture(() => ({ novos: 3 }));
    assert.equal(await f.client.incluirBlocklist(telefones, 'pagbank', { motivo: 'gerenciador-feed' }), 6);
    assert.deepEqual(f.requests.map(r => [r.url.endsWith('/blocklist/incluir'), r.data.operacao, r.data.motivo, r.data.telefones.length]), [[true, 'pagbank', 'gerenciador-feed', 5000], [true, 'pagbank', 'gerenciador-feed', 1]]);
});

test('raiz do Bitrix pela consulta bitrix_raiz normaliza e devolve os documentos', async () => {
    const f = fixture(() => ({ id: 'r1', pronto: true, total: 4, colunas: ['document'], linhas: [['04252011000110'], ['4252011000110'], ['abc'], ['11222333000181']] }));
    const root = await f.client.loadRoot([90, 91]);
    assert.deepEqual(f.requests[0].data.parametros, { pipelines: [90, 91] });
    assert.deepEqual(root.documents.sort(), ['04252011000110', '11222333000181']);
    assert.equal(root.info.source, 'bq'); assert.equal(root.info.skipped, 1); assert.equal(root.info.restored, 1);
    await assert.rejects(f.client.loadRoot([0]), /Pipelines inválidos/);
    const empty = fixture(() => ({ id: 'r2', pronto: true, total: 0, colunas: ['document'], linhas: [] }));
    await assert.rejects(empty.client.loadRoot([90]), /não retornou documentos/);
});

test('o teste de acesso confere os dados liberados para a chave', async () => {
    assert.equal((await fixture(() => ({ recursos: ['blocklist', 'receita', 'bitrix'] })).client.test()).success, true);
    assert.equal((await fixture(() => ({ recursos: ['all'] })).client.test()).success, true);
    await assert.rejects(fixture(() => ({ recursos: ['blocklist'] })).client.test(), /não libera: receita, bitrix/);
});

test('telefone no formato da blocklist: DDD + número, sem 55 e sem zero', () => {
    assert.equal(telefoneDaPonte('+55 (11) 98765-4321'), '11987654321');
    assert.equal(telefoneDaPonte('011987654321'), '11987654321');
    assert.equal(telefoneDaPonte('1133334444'), '1133334444');
    assert.equal(telefoneDaPonte('987654321'), '');
});

function accessFixture(t, { available = true } = {}) {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'ponte-acesso-'));
    t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
    const settings = new Map([['flow_bq_key_file', 'x'], ['flow_bq_auto_login', true]]);
    const store = { get: key => settings.get(key), set: (key, value) => settings.set(key, value), delete: key => settings.delete(key) };
    const safeStorage = { isEncryptionAvailable: () => available, encryptString: text => Buffer.from('cifrado:' + text), decryptString: buffer => { const text = buffer.toString(); if (!text.startsWith('cifrado:')) throw new Error('outra conta'); return text.slice(8); } };
    return { directory, settings, acesso: createPonteAcesso({ store, safeStorage, privateDirectory: directory }) };
}

test('a chave fica cifrada, volta igual e apaga a credencial Google antiga', t => {
    const f = accessFixture(t);
    fs.writeFileSync(path.join(f.directory, 'flow-bq-access.json'), '{}');
    assert.equal(f.acesso.configured(), false);
    f.acesso.save('  ' + TOKEN + '\n');
    assert.ok(!f.settings.get('ponte_dados_chave').includes(TOKEN), 'não fica em texto puro');
    assert.equal(f.acesso.token(), TOKEN); assert.equal(f.acesso.configured(), true);
    assert.equal(fs.existsSync(path.join(f.directory, 'flow-bq-access.json')), false);
    assert.equal(f.settings.has('flow_bq_key_file'), false); assert.equal(f.settings.has('flow_bq_auto_login'), false);
});

test('chave em formato errado ou sem proteção do Windows não é salva', t => {
    const f = accessFixture(t);
    for (const value of ['', 'abc', 'mbf_curta', null, 'mbf_' + 'a'.repeat(30) + ' x']) assert.throws(() => f.acesso.save(value), /começa com mbf_/);
    const g = accessFixture(t, { available: false });
    assert.throws(() => g.acesso.save(TOKEN), /proteção do Windows/);
    assert.equal(g.acesso.token(), null);
});

test('chave cifrada por outra conta do Windows conta como não cadastrada', t => {
    const f = accessFixture(t);
    f.settings.set('ponte_dados_chave', Buffer.from('lixo').toString('base64'));
    assert.equal(f.acesso.token(), null); assert.equal(f.acesso.configured(), false);
});
