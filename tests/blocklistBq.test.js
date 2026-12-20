const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const blocklistBq = require('../src/main/blocklistBq');

// Cliente da Ponte falso: responde a consulta e a inclusão da blocklist e as consultas prontas.
function fakePonte({ bloqueados = [], novos = 0, rows = {} } = {}) {
    const calls = [];
    return {
        calls,
        async consultarBlocklist(telefones, operacao, options) { calls.push({ tipo: 'consulta', telefones, operacao, options }); return bloqueados.filter(item => telefones.includes(item.telefone)); },
        async incluirBlocklist(telefones, operacao, options) { calls.push({ tipo: 'incluir', telefones, operacao, options }); return novos; },
        async queryPages(options) { calls.push({ tipo: 'consulta_pronta', ...options }); const page = rows[options.consulta] || []; await options.onPage(page); return { rows: page.length }; },
    };
}

test('consulta pela Ponte manda só DDD + número, uma vez cada, e devolve a data pelos números como chegaram', async () => {
    const ponte = fakePonte({ bloqueados: [{ telefone: '11987654321', desde: '2026-10-27T13:00:00Z' }] });
    const found = await blocklistBq.findBlocked(ponte, ['5511987654321', '011987654321', '11987654321', '1199', 'abc', '21999990000'], { operacao: 'c6' });
    assert.deepEqual(ponte.calls[0].telefones, ['11987654321', '21999990000']);
    assert.equal(ponte.calls[0].operacao, 'c6');
    assert.deepEqual([...found.keys()].sort(), ['011987654321', '11987654321', '5511987654321']);
    assert.equal(found.get('11987654321'), '27/10/2026 10:00:00');
});

test('lista sem telefone válido não chama a Ponte', async () => {
    const ponte = fakePonte();
    assert.equal((await blocklistBq.findBlocked(ponte, ['123', ''], { operacao: 'c6' })).size, 0);
    assert.equal(ponte.calls.length, 0);
});

test('nenhum código do app consulta ou grava a blocklist no Neon nem no BigQuery direto', () => {
    const base = path.join(__dirname, '..', 'src', 'main');
    const files = [];
    const walk = directory => { for (const entry of fs.readdirSync(directory, { withFileTypes: true })) { const full = path.join(directory, entry.name); if (entry.isDirectory()) walk(full); else if (entry.name.endsWith('.js')) files.push(full); } };
    walk(base);
    for (const file of files) {
        const source = fs.readFileSync(file, 'utf8');
        assert.doesNotMatch(source, /(FROM|INTO)\s+blocklist\b/i, path.relative(base, file));
        assert.doesNotMatch(source, /bigquery\.googleapis\.com|mbtech-bronze\.blocklist/, path.relative(base, file));
    }
});

test('incluir manda os telefones no formato da blocklist, a operação e de onde veio, e devolve os novos', async () => {
    const ponte = fakePonte({ novos: 2 });
    assert.equal(await blocklistBq.addPhones(ponte, ['5511987654321', '11987654321', '21999990000', 'x'], { origem: 'gerenciador-manual', operacao: 'santander' }), 2);
    assert.deepEqual(ponte.calls[0].telefones, ['11987654321', '21999990000']);
    assert.equal(ponte.calls[0].operacao, 'santander');
    assert.equal(ponte.calls[0].options.motivo, 'gerenciador-manual');
    assert.equal(await blocklistBq.addPhones(fakePonte(), ['12']), 0);
});

test('estatísticas vêm da consulta blocklist_resumo', async () => {
    const ponte = fakePonte({ rows: { blocklist_resumo: [{ total: '1500', hoje: '7' }] } });
    assert.deepEqual(await blocklistBq.stats(ponte), { total: 1500, addedToday: 7 });
    assert.equal(ponte.calls[0].consulta, 'blocklist_resumo');
});

test('block por operação carrega a lista escolhida da Fastway', async () => {
    const ponte = fakePonte({ rows: { blocklist_fastway: [{ fone: '11987654321' }, { fone: '21 99999-0000' }, { fone: null }] } });
    const phones = await blocklistBq.loadOperationBlock(ponte, 4);
    assert.deepEqual([...phones], ['11987654321', '21999990000']);
    assert.deepEqual(ponte.calls[0].parametros, { operacao_id: 4 });
});

test('block por operação recusa lista fora de C6, Mercado Pago/PagBank e Santander', async () => {
    await assert.rejects(blocklistBq.loadOperationBlock(fakePonte(), 9), /Escolha a operação/);
    assert.equal(blocklistBq.operationBlock('3').name, 'Mercado Pago e PagBank');
});

test('blocklist por operação: a consulta exige a operação e só aceita uma operação real', async () => {
    await assert.rejects(blocklistBq.findBlocked(fakePonte(), ['11987654321'], {}), /Escolha a operação/);
    await assert.rejects(blocklistBq.findBlocked(fakePonte(), ['11987654321'], { operacao: 'todas' }), /Escolha a operação/);
    await assert.rejects(blocklistBq.findBlocked(fakePonte(), ['11987654321'], { operacao: 'outra' }), /Escolha a operação/);
});

test('blocklist por operação: gravar usa C6 por padrão e aceita todas', async () => {
    const ponte = fakePonte();
    await blocklistBq.addPhones(ponte, ['11987654321']);
    await blocklistBq.addPhones(ponte, ['11987654321'], { operacao: 'todas' });
    assert.deepEqual(ponte.calls.map(call => call.operacao), ['c6', 'todas']);
});

test('consulta da aba Blocklist lista todos os bloqueios vigentes com a operação, pelos números como chegaram', async () => {
    const ponte = fakePonte({ rows: { blocklist_detalhe: [
        { telefone: '11987654321', operacao: 'c6', origem: 'api-gerenciador', organizacao_id: '3', data_adicao: '2026-10-01', validade: null },
        { telefone: '11987654321', operacao: 'todas', origem: null, organizacao_id: null, data_adicao: '2026-09-01', validade: '2027-01-01' },
    ] } });
    const found = await blocklistBq.findBlockedDetail(ponte, ['5511987654321', '21999990000']);
    assert.deepEqual(ponte.calls[0].parametros, { telefones: ['11987654321', '21999990000'] });
    assert.deepEqual(found.get('5511987654321').map(item => [item.operacao, item.organizacaoId, item.validade]), [['c6', 3, null], ['todas', null, '2027-01-01']]);
    assert.equal(found.has('21999990000'), false);
});

test('fluxos consultam a blocklist pela operação do fluxo', () => {
    const fonte = fs.readFileSync(path.join(__dirname, '..', 'src', 'main', 'flows', 'pipeline.js'), 'utf8');
    assert.match(fonte, /findBlocked\(blocklistClient\(\), variants, \{ signal, operacao: flow\.operation \}\)/);
});
