'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { iterateReceitaBq } = require('../src/main/flows/receitaBq');
const { iterateReceitaFast, FIELD_ALIASES } = require('../src/main/flows/receita');

function fakeBq(pages, { fail } = {}) {
    const calls = [];
    return { calls, async queryPages(options) {
        calls.push(options);
        if (fail) throw fail;
        let rows = 0;
        for (const page of pages) {
            if (options.signal?.aborted) throw new Error('Consulta BQ cancelada.');
            await options.onPage(page);
            rows += page.length;
        }
        return { rows, jobId: 'job', bytes: 1 };
    } };
}
const drain = async iterator => { const batches = []; for await (const batch of iterator) batches.push(batch); return batches; };
const row = n => ({ cnpj: String(n).padStart(14, '0'), razao_social: 'Sintética', situacao_cadastral_cod: '02' });

function neonPool(source) {
    const client = { connection: { stream: { pause() {}, resume() {}, destroy() {} } }, release() {}, query(query) {
        setImmediate(() => { for (const item of source) query.emit('row', item); query.emit('end', {}); });
    } };
    return { async connect() { return client; }, async query() {
        return { rows: Object.keys(FIELD_ALIASES).map(column_name => ({ column_name, data_type: 'text' })) };
    } };
}
test('a geração pede a consulta receita_empresas com os filtros conferidos, os campos e o total', async () => {
    const bq = fakeBq([[]]);
    await drain(iterateReceitaBq({ bq, filters: { uf: ['sp'], limit: 10 }, savedCount: 5, fields: ['telefone_principal'] }));
    const [call] = bq.calls;
    assert.equal(call.consulta, 'receita_empresas');
    assert.deepEqual(call.parametros.filtros.uf, ['SP']);
    assert.deepEqual(call.parametros.campos, ['telefone_principal']);
    assert.equal(call.parametros.total, 15);
    assert.equal(call.query, undefined);
    await assert.rejects(drain(iterateReceitaBq({ bq: fakeBq([[]]), filters: {}, fields: ['payload'] })), /Campos Receita inválidos/);
    await assert.rejects(drain(iterateReceitaBq({ bq: fakeBq([[]]), filters: { naturezas: ['1015'] } })), { code: 'FLOW_VALIDATION' });
});
test('CNPJ com zero à esquerda sai com 14 dígitos e mesma forma do gerador Neon', async () => {
    const full = Object.fromEntries(Object.keys(FIELD_ALIASES).map(name => [name, null]));
    const source = [
        { ...full, cnpj: '00012345000199', razao_social: 'Zero à Esquerda', situacao_cadastral_cod: '2', telefone_principal: '(11) 3333-4444', telefone_secundario: '11987654321', capital_social: '1000.00', natureza_juridica_cod: '2062', data_abertura: '2020-01-02', opcao_mei: 'S', ultima_atualizacao: '2026-10-14 07:52:17.877701' },
        { ...full, cnpj: '12345678000195', razao_social: 'Outra', situacao_cadastral_cod: '08', situacao_cadastral: 'Baixada por omissão' }
    ];
    const bq = fakeBq([source]);
    const fromBq = await drain(iterateReceitaBq({ bq, filters: {} }));
    const fromNeon = await drain(iterateReceitaFast({ pool: neonPool(source), filters: {} }));
    assert.deepEqual(fromBq, fromNeon);
    const [first, second] = fromBq[0].rows;
    assert.equal(first.cnpj, '00012345000199');
    assert.equal(first.situacao_cadastral_cod, '02');
    assert.equal(first.situacao_cadastral, 'Ativa');
    assert.equal(first.email, '');
    assert.equal(first.capital_social, '1000.00');
    assert.equal(first.ultima_atualizacao, '2026-10-14 07:52:17.877701');
    assert.equal(second.situacao_cadastral, 'Baixada por omissão');
    assert.deepEqual(Object.keys(first), Object.keys(FIELD_ALIASES));
    assert.equal(bq.calls[0].consulta, 'receita_empresas');
    assert.equal(bq.calls[0].waitMs, 900000);
    assert.equal(bq.calls[0].pageSize, 50000);
});
test('retomada pula CNPJs já salvos e respeita o limite restante', async () => {
    const bq = fakeBq([[row(9), row(1)], [row(7), row(3), row(2)]]);
    const batches = await drain(iterateReceitaBq({ bq, filters: { limit: 2 }, savedCount: 2, isSaved: cnpj => [row(9).cnpj, row(3).cnpj].includes(cnpj), batchSize: 1 }));
    assert.deepEqual(batches.map(b => b.rows.map(r => r.cnpj)), [[row(1).cnpj], [row(7).cnpj]]);
    assert.equal(bq.calls[0].parametros.total, 4);
    assert.equal(bq.calls[0].signal.aborted, true, 'interrompe a leitura ao atingir o limite');
});
test('páginas viram lotes de batchSize sem esperar o resultado inteiro', async () => {
    let delivered = 0;
    const pages = [[row(1), row(2), row(3)], [row(4), row(5)], [row(6)]];
    const bq = { async queryPages(options) { for (const page of pages) { await options.onPage(page); delivered++; } return {}; } };
    const iterator = iterateReceitaBq({ bq, filters: {}, batchSize: 2 });
    const first = await iterator.next();
    assert.deepEqual(first.value.rows.map(r => r.cnpj), [row(1).cnpj, row(2).cnpj]);
    assert.ok(delivered <= 1, 'não lê páginas além da próxima');
    const rest = [];
    for (let next = await iterator.next(); !next.done; next = await iterator.next()) rest.push(next.value.rows.map(r => r.cnpj));
    assert.deepEqual(rest, [[row(3).cnpj, row(4).cnpj], [row(5).cnpj, row(6).cnpj]]);
});
test('CNPJ inválido no BigQuery é recusado', async () => {
    await assert.rejects(drain(iterateReceitaBq({ bq: fakeBq([[{ cnpj: '123', razao_social: 'x', situacao_cadastral_cod: '02' }]]), filters: {} })), { code: 'FLOW_VALIDATION', message: /CNPJ inválido/ });
});
test('erro de acesso mantém a mensagem; outros erros viram mensagem amigável', async () => {
    const forbidden = Object.assign(new Error('Sem acesso à Receita no BigQuery.'), { code: 'FLOW_VALIDATION' });
    await assert.rejects(drain(iterateReceitaBq({ bq: fakeBq([], { fail: forbidden }), filters: {} })), forbidden);
    await assert.rejects(drain(iterateReceitaBq({ bq: fakeBq([], { fail: new Error('private detail') }), filters: {} })), { code: 'FLOW_VALIDATION', message: 'Não foi possível ler a base Receita no BigQuery. Retome do último lote salvo.' });
    await assert.rejects(drain(iterateReceitaBq({ bq: null, filters: {} })), { code: 'FLOW_VALIDATION' });
});
test('cancelamento interrompe a leitura', async () => {
    const controller = new AbortController();
    const bq = fakeBq([[row(1), row(2)], [row(3), row(4)]]);
    const iterator = iterateReceitaBq({ bq, filters: {}, batchSize: 2, signal: controller.signal });
    assert.equal((await iterator.next()).value.rows.length, 2);
    controller.abort();
    await assert.rejects(iterator.next(), { name: 'AbortError' });
    assert.equal(bq.calls[0].signal.aborted, true);
});
test('limite de bytes do BigQuery vira mensagem própria (FLOW_VALIDATION)', async () => {
    const limit = Object.assign(new Error('limite'), { code: 'BQ_BYTES_LIMIT' });
    await assert.rejects(drain(iterateReceitaBq({ bq: fakeBq([], { fail: limit }), filters: {} })), { code: 'FLOW_VALIDATION', message: 'A consulta da Receita no BigQuery passou do limite de custo configurado (80 GB). Restrinja os filtros ou use a fonte Neon.' });
});