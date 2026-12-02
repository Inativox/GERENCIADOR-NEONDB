const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const blocklistBq = require('../src/main/blocklistBq');

function fakeBq(answer = () => ({ rows: [] })) {
    const calls = [];
    return {
        calls,
        async queryPages(options) {
            calls.push(options);
            const result = await answer(options, calls.length);
            await options.onPage?.(result.rows || []);
            return { rows: (result.rows || []).length, jobId: 'j' + calls.length, bytes: 1, ...(result.dml != null ? { dml: result.dml } : {}) };
        },
    };
}
const values = param => param.parameterValue.arrayValues.map(item => item.value);

test('consulta a blocklist do BigQuery em lotes, por parâmetro, e devolve a data de entrada', async () => {
    const bq = fakeBq(options => ({ rows: values(options.params[0]).filter(phone => phone === '21998364849').map(telefone => ({ telefone, data_adicao: '27/10/2026 10:00:00' })) }));
    const phones = Array.from({ length: blocklistBq.LOOKUP_CHUNK + 1 }, (_, index) => String(11900000000 + index));
    phones.push('(21) 99836-4849', '21998364849');
    const found = await blocklistBq.findBlocked(bq, phones, { operacao: 'santander' });
    assert.deepEqual([...found], [['21998364849', '27/10/2026 10:00:00']]);
    assert.equal(bq.calls.length, 2);
    assert.match(bq.calls[0].query, /FROM `mbtech-bronze\.blocklist\.telefones`\s+WHERE telefone IN UNNEST\(@phones\)/);
    assert.ok(bq.calls[0].query.includes(blocklistBq.FILTRO_OPERACAO));
    assert.equal(bq.calls[0].params[1].parameterValue.value, 'santander');
    assert.ok(!bq.calls[0].query.includes('21998364849'));
    assert.ok(bq.calls.every(call => call.maxBytesBilled));
});

test('alimentar é MERGE que só insere o que falta e soma os novos de cada lote', async () => {
    const bq = fakeBq((_options, call) => ({ dml: call === 1 ? 3 : 1 }));
    const phones = Array.from({ length: blocklistBq.INSERT_CHUNK + 1 }, (_, index) => String(21900000000 + index));
    const added = await blocklistBq.addPhones(bq, [...phones, phones[0], ''], { origem: 'gerenciador-feed', operacao: 'pagbank' });
    assert.equal(added, 4);
    assert.equal(bq.calls.length, 2);
    const [first] = bq.calls;
    assert.match(first.query, /^MERGE `mbtech-bronze\.blocklist\.telefones`/);
    assert.match(first.query, /WHEN NOT MATCHED THEN INSERT/);
    assert.doesNotMatch(first.query, /WHEN MATCHED/);
    assert.equal(values(first.params[0]).length, blocklistBq.INSERT_CHUNK);
    assert.equal(first.params[1].parameterValue.value, 'gerenciador-feed');
    assert.equal(first.params[2].parameterValue.value, 'pagbank');
    assert.match(first.query, /ON t\.telefone = s\.telefone AND COALESCE\(t\.operacao, 'c6'\) = @operacao AND t\.organizacao_id IS NULL/);
    assert.match(first.query, /INSERT \(telefone, data_adicao, origem, operacao\)/);
});

test('estatísticas contam o total e o que entrou hoje no horário de Brasília', async () => {
    const bq = fakeBq(() => ({ rows: [{ total: '13832048', addedToday: '408' }] }));
    assert.deepEqual(await blocklistBq.stats(bq), { total: 13832048, addedToday: 408 });
    assert.match(bq.calls[0].query, /America\/Sao_Paulo/);
});

test('sem acesso ao dataset a mensagem fala da blocklist, não da Receita', async () => {
    const bq = { async queryPages() { throw Object.assign(new Error('Sem acesso à Receita no BigQuery.'), { code: 'FLOW_VALIDATION' }); } };
    await assert.rejects(blocklistBq.findBlocked(bq, ['21998364849'], { operacao: 'c6' }), error => error.code === 'BQ_FORBIDDEN' && /blocklist/.test(error.message));
    const expired = { async queryPages() { throw Object.assign(new Error('Renove o login.'), { code: 'BQ_AUTH_REQUIRED' }); } };
    await assert.rejects(blocklistBq.stats(expired), { code: 'BQ_AUTH_REQUIRED' });
});

test('nenhum código do app consulta ou grava a blocklist no Neon', () => {
    const base = path.join(__dirname, '..', 'src', 'main');
    const files = [];
    const walk = directory => { for (const entry of fs.readdirSync(directory, { withFileTypes: true })) { const full = path.join(directory, entry.name); if (entry.isDirectory()) walk(full); else if (entry.name.endsWith('.js')) files.push(full); } };
    walk(base);
    for (const file of files) {
        const source = fs.readFileSync(file, 'utf8');
        assert.doesNotMatch(source, /(FROM|INTO)\s+blocklist\b/i, path.relative(base, file));
    }
});

test('block por operação carrega só os vigentes da lista escolhida, sem o zero da frente', async () => {
    const bq = fakeBq(() => ({ rows: [{ fone: '51982267180' }, { fone: '' }, { fone: '1133334444' }] }));
    const phones = await blocklistBq.loadOperationBlock(bq, 3);
    assert.deepEqual([...phones], ['51982267180', '1133334444']);
    const [call] = bq.calls;
    assert.match(call.query, /FROM `mbtech-bronze\.blocklist\.fastway_espelho`/);
    assert.match(call.query, /LTRIM\(fone, '0'\)/);
    assert.match(call.query, /removido_em IS NULL/);
    assert.match(call.query, /validade >= CURRENT_DATE\('America\/Sao_Paulo'\)/);
    assert.equal(call.params[0].parameterValue.value, '3');
    assert.ok(call.maxBytesBilled);
});

test('block por operação recusa lista fora de C6, Mercado Pago/PagBank e Santander', async () => {
    assert.deepEqual(blocklistBq.OPERATION_BLOCKS.map(item => item.id), [2, 3, 4]);
    await assert.rejects(blocklistBq.loadOperationBlock(fakeBq(), 1), /operação/);
    assert.equal(blocklistBq.operationBlock('4').name, 'Santander');
});

test('blocklist por operação: a consulta exige a operação e só aceita uma operação real', async () => {
    const bq = fakeBq();
    await assert.rejects(blocklistBq.findBlocked(bq, ['21998364849']), /operação da blocklist/);
    await assert.rejects(blocklistBq.findBlocked(bq, ['21998364849'], { operacao: 'todas' }), /operação da blocklist/);
    await assert.rejects(blocklistBq.findBlocked(bq, ['21998364849'], { operacao: 'banco-x' }), /operação da blocklist/);
    assert.equal(bq.calls.length, 0);
    assert.match(blocklistBq.FILTRO_OPERACAO, /COALESCE\(operacao, 'c6'\) IN \(@operacao, 'todas'\)/);
    assert.match(blocklistBq.FILTRO_OPERACAO, /validade IS NULL OR validade >= CURRENT_DATE\('America\/Sao_Paulo'\)/);
});

test('blocklist por operação: gravar usa C6 por padrão e aceita todas', async () => {
    const bq = fakeBq(() => ({ dml: 1 }));
    await blocklistBq.addPhones(bq, ['21998364849'], { origem: 'gerenciador-manual' });
    await blocklistBq.addPhones(bq, ['21998364849'], { origem: 'gerenciador-manual', operacao: 'todas' });
    assert.deepEqual(bq.calls.map(call => call.params[2].parameterValue.value), ['c6', 'todas']);
    await assert.rejects(blocklistBq.addPhones(bq, ['1'], { operacao: 'banco-x' }), /operação da blocklist/);
});

test('consulta da aba Blocklist lista todos os bloqueios vigentes com a operação', async () => {
    const bq = fakeBq(() => ({ rows: [
        { telefone: '21998364849', operacao: 'c6', origem: 'hub-feed', organizacao_id: null, data_adicao: '01/10/2026 10:00:00', validade: null },
        { telefone: '21998364849', operacao: 'santander', origem: 'tabulacao_voicelab', organizacao_id: '2', data_adicao: '01/12/2026 10:00:00', validade: '2026-12-31' }] }));
    const found = await blocklistBq.findBlockedDetail(bq, ['21998364849']);
    assert.deepEqual(found.get('21998364849').map(b => [b.operacao, b.organizacaoId, b.validade]), [['c6', null, null], ['santander', 2, '2026-12-31']]);
    assert.match(bq.calls[0].query, /validade IS NULL OR validade >= CURRENT_DATE/);
});

test('fluxos consultam a blocklist pela operação do fluxo', () => {
    const fonte = fs.readFileSync(path.join(__dirname, '..', 'src', 'main', 'flows', 'pipeline.js'), 'utf8');
    assert.match(fonte, /findBlocked\(blocklistClient\(\), variants, \{ signal, operacao: flow\.operation \}\)/);
});
