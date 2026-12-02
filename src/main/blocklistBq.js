'use strict';
/**
 * Blocklist no BigQuery (mbtech-bronze.blocklist.telefones), desde a 1.8.26.
 * Até a 1.8.25 a lista vivia na tabela `blocklist` do Neon. O hub e este app gravam aqui;
 * o hub ainda copia para o Neon, e de 15 em 15 min traz para cá o que uma versão antiga
 * do app gravar lá.
 *
 * Blocklist POR OPERAÇÃO (02/12/2026): cada operação tem a sua. A tabela ganhou `operacao`
 * (c6, santander, pagbank, mercadopago ou todas; padrão c6), `organizacao_id` (bloqueio de uma
 * organização do VoiceLab), `motivo` e `validade` (vencida não bloqueia). A chave passa a ser
 * telefone + operacao + organizacao_id. O que o app grava vai na operação escolhida; a limpeza
 * e os fluxos só tiram o que bloqueia a operação da lista (dela ou de todas).
 */
const TABLE = '`mbtech-bronze.blocklist.telefones`';
const LOOKUP_CHUNK = 50000;
const INSERT_CHUNK = 50000;
const MAX_BYTES_BILLED = '5000000000';
const OPERACOES = Object.freeze([
    Object.freeze({ id: 'c6', name: 'C6' }),
    Object.freeze({ id: 'santander', name: 'Santander' }),
    Object.freeze({ id: 'pagbank', name: 'PagBank' }),
    Object.freeze({ id: 'mercadopago', name: 'Mercado Pago' }),
    Object.freeze({ id: 'todas', name: 'Todas as operações' }),
]);
// Linha que vale para a operação @operacao: dela (qualquer organização) ou de todas; sem vencer.
// Operação nula = linha antiga, que é da lista do C6.
const FILTRO_OPERACAO = "COALESCE(operacao, 'c6') IN (@operacao, 'todas') AND (validade IS NULL OR validade >= CURRENT_DATE('America/Sao_Paulo'))";

function operacaoValida(operacao, { permitirTodas = true } = {}) {
    const id = String(operacao ?? '').trim().toLowerCase();
    if (!OPERACOES.some(item => item.id === id) || (!permitirTodas && id === 'todas')) {
        throw new Error('Escolha a operação da blocklist (C6, Santander, PagBank ou Mercado Pago).');
    }
    return id;
}

const strings = (name, values) => ({ name, parameterType: { type: 'ARRAY', arrayType: { type: 'STRING' } }, parameterValue: { arrayValues: values.map(value => ({ value: String(value) })) } });
const scalar = (name, type, value) => ({ name, parameterType: { type }, parameterValue: { value: String(value) } });

function friendly(error) {
    if (error.code === 'BQ_AUTH_REQUIRED' || error.code === 'FLOW_CANCELLED') return error;
    // queryPages troca o 403 por um texto da Receita; aqui o acesso que falta é o da blocklist.
    if (error.code === 'FLOW_VALIDATION' || error.code === 'BQ_FORBIDDEN') {
        return Object.assign(new Error('Sem acesso à blocklist no BigQuery (mbtech-bronze.blocklist). Peça acesso ao dataset ou importe a credencial do Gerenciador em Fluxos.'), { code: 'BQ_FORBIDDEN' });
    }
    return error;
}

async function run(bq, query, params = [], { signal, onPage } = {}) {
    try {
        return await bq.queryPages({ query, params, signal, pageSize: 50000, onPage, maxBytesBilled: MAX_BYTES_BILLED, jobTimeoutMs: '600000', waitMs: 600000 });
    } catch (error) { throw friendly(error); }
}

function digits(values) {
    return [...new Set((values || []).map(value => String(value ?? '').replace(/\D/g, '')).filter(Boolean))];
}

/**
 * Map telefone -> data de entrada dos que estão bloqueados PARA A OPERAÇÃO (dela ou de todas,
 * sem vencer). A operação é obrigatória: limpeza e fluxos sempre sabem para quem é a lista.
 */
async function findBlocked(bq, phones, { signal, operacao } = {}) {
    const op = operacaoValida(operacao, { permitirTodas: false });
    const list = digits(phones), found = new Map();
    for (let start = 0; start < list.length; start += LOOKUP_CHUNK) {
        await run(bq, `SELECT telefone, FORMAT_TIMESTAMP('%d/%m/%Y %H:%M:%S', MIN(data_adicao), 'America/Sao_Paulo') AS data_adicao FROM ${TABLE}
            WHERE telefone IN UNNEST(@phones) AND ${FILTRO_OPERACAO} GROUP BY telefone`,
            [strings('phones', list.slice(start, start + LOOKUP_CHUNK)), scalar('operacao', 'STRING', op)],
            { signal, onPage: async rows => { for (const row of rows) found.set(row.telefone, row.data_adicao); } });
    }
    return found;
}

/** Consulta da aba Blocklist: Map telefone -> bloqueios vigentes [{operacao, origem, data_adicao, validade}]. */
async function findBlockedDetail(bq, phones, { signal } = {}) {
    const list = digits(phones), found = new Map();
    for (let start = 0; start < list.length; start += LOOKUP_CHUNK) {
        await run(bq, `SELECT telefone, COALESCE(operacao, 'c6') AS operacao, origem, organizacao_id,
                FORMAT_TIMESTAMP('%d/%m/%Y %H:%M:%S', data_adicao, 'America/Sao_Paulo') AS data_adicao,
                CAST(validade AS STRING) AS validade
            FROM ${TABLE}
            WHERE telefone IN UNNEST(@phones)
              AND (validade IS NULL OR validade >= CURRENT_DATE('America/Sao_Paulo'))`,
        [strings('phones', list.slice(start, start + LOOKUP_CHUNK))], { signal, onPage: async rows => {
            for (const row of rows) {
                if (!found.has(row.telefone)) found.set(row.telefone, []);
                found.get(row.telefone).push({ operacao: row.operacao, origem: row.origem || null,
                    organizacaoId: row.organizacao_id == null ? null : Number(row.organizacao_id),
                    data_adicao: row.data_adicao, validade: row.validade || null });
            }
        } });
    }
    return found;
}

/**
 * Quantos telefones eram novos NA OPERAÇÃO (padrão C6). Repetidos e já bloqueados nela não
 * contam; o mesmo número bloqueado em outra operação entra nesta também. Bloqueio permanente,
 * valendo para a operação inteira (sem organização).
 */
async function addPhones(bq, phones, { origem = 'gerenciador', operacao = 'c6', signal } = {}) {
    const op = operacaoValida(operacao);
    const list = digits(phones);
    let added = 0;
    for (let start = 0; start < list.length; start += INSERT_CHUNK) {
        const result = await run(bq, `MERGE ${TABLE} t
            USING (SELECT DISTINCT p AS telefone FROM UNNEST(@phones) p) s
               ON t.telefone = s.telefone AND COALESCE(t.operacao, 'c6') = @operacao AND t.organizacao_id IS NULL
            WHEN NOT MATCHED THEN INSERT (telefone, data_adicao, origem, operacao) VALUES (s.telefone, CURRENT_TIMESTAMP(), @origem, @operacao)`,
        [strings('phones', list.slice(start, start + INSERT_CHUNK)), scalar('origem', 'STRING', origem), scalar('operacao', 'STRING', op)], { signal });
        added += Number(result.dml || 0);
    }
    return added;
}

/** Total da lista e quantos entraram hoje (horário de Brasília). */
async function stats(bq, { signal } = {}) {
    let data = { total: 0, addedToday: 0 };
    await run(bq, `SELECT COUNT(*) AS total,
        COUNTIF(data_adicao >= TIMESTAMP(CURRENT_DATE('America/Sao_Paulo'), 'America/Sao_Paulo')) AS addedToday FROM ${TABLE}`, [],
    { signal, onPage: async rows => { if (rows[0]) data = { total: Number(rows[0].total) || 0, addedToday: Number(rows[0].addedToday) || 0 }; } });
    return data;
}

/**
 * Block por operação da Fastway (números que não atendem ou caem na caixa postal), espelhada
 * pelo hub em mbtech-bronze.blocklist.fastway_espelho. Listas: C6 = 2, Mercado Pago e PagBank = 3
 * (dividem), Santander = 4. "Vigente" segue a regra do hub: não removido e validade >= hoje.
 */
const OPERATION_TABLE = '`mbtech-bronze.blocklist.fastway_espelho`';
const OPERATION_BLOCKS = Object.freeze([
    Object.freeze({ id: 2, name: 'C6' }),
    Object.freeze({ id: 3, name: 'Mercado Pago e PagBank' }),
    Object.freeze({ id: 4, name: 'Santander' }),
]);

function operationBlock(id) {
    return OPERATION_BLOCKS.find(item => item.id === Number(id)) || null;
}

/** Set com os telefones vigentes da operação, só DDD + número (o espelho grava com zero na frente). */
async function loadOperationBlock(bq, operacaoId, { signal } = {}) {
    const operation = operationBlock(operacaoId);
    if (!operation) throw new Error('Escolha a operação da block de números ruins.');
    const phones = new Set();
    await run(bq, `SELECT DISTINCT LTRIM(fone, '0') AS fone FROM ${OPERATION_TABLE}
        WHERE operacao_id = @operacao AND removido_em IS NULL
          AND validade >= CURRENT_DATE('America/Sao_Paulo')`,
    [scalar('operacao', 'INT64', operation.id)], { signal, onPage: async rows => {
        for (const row of rows) { const fone = String(row.fone ?? '').replace(/\D/g, ''); if (fone) phones.add(fone); }
    } });
    return phones;
}

module.exports = { TABLE, LOOKUP_CHUNK, INSERT_CHUNK, OPERACOES, FILTRO_OPERACAO, operacaoValida, OPERATION_BLOCKS, operationBlock, loadOperationBlock, findBlocked, findBlockedDetail, addPhones, stats, digits };
