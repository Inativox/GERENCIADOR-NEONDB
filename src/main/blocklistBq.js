'use strict';
/**
 * Blocklist única (tabela telefones do dataset blocklist no BigQuery), pela Ponte de Dados do hub desde a 1.8.34.
 * A consulta lê a cópia local do hub, atualizada de hora em hora e na hora quando alguém bloqueia;
 * gravar vai direto ao BigQuery pelo hub. O app não guarda credencial do Google.
 *
 * Blocklist POR OPERAÇÃO (02/12/2026): cada operação tem a sua (c6, santander, pagbank, mercadopago
 * ou todas). A limpeza e os fluxos só tiram o que bloqueia a operação da lista (dela ou de todas),
 * inclusive bloqueio temporário ainda válido. Telefone no formato da blocklist: DDD + número.
 */
const { telefoneDaPonte } = require('./flows/ponte');

const OPERACOES = Object.freeze([
    Object.freeze({ id: 'c6', name: 'C6' }),
    Object.freeze({ id: 'santander', name: 'Santander' }),
    Object.freeze({ id: 'pagbank', name: 'PagBank' }),
    Object.freeze({ id: 'mercadopago', name: 'Mercado Pago' }),
    Object.freeze({ id: 'todas', name: 'Todas as operações' }),
]);

function operacaoValida(operacao, { permitirTodas = true } = {}) {
    const id = String(operacao ?? '').trim().toLowerCase();
    if (!OPERACOES.some(item => item.id === id) || (!permitirTodas && id === 'todas')) {
        throw new Error('Escolha a operação da blocklist (C6, Santander, PagBank ou Mercado Pago).');
    }
    return id;
}

function digits(values) {
    return [...new Set((values || []).map(value => String(value ?? '').replace(/\D/g, '')).filter(Boolean))];
}

// Cada número como chegou (só dígitos), agrupado pelo formato da blocklist.
function porTelefone(values) {
    const groups = new Map();
    for (const original of digits(values)) {
        const phone = telefoneDaPonte(original);
        if (!phone) continue;
        if (!groups.has(phone)) groups.set(phone, []);
        groups.get(phone).push(original);
    }
    return groups;
}

const dataBrasil = iso => {
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return String(iso ?? '');
    return date.toLocaleString('pt-BR', { timeZone: 'America/Sao_Paulo', day: '2-digit', month: '2-digit', year: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' }).replace(', ', ' ');
};

/**
 * Map número (como chegou, só dígitos) -> data do bloqueio, dos bloqueados PARA A OPERAÇÃO (dela ou de
 * todas, sem vencer). A operação é obrigatória: limpeza e fluxos sempre sabem para quem é a lista.
 */
async function findBlocked(client, phones, { signal, operacao } = {}) {
    const op = operacaoValida(operacao, { permitirTodas: false });
    const groups = porTelefone(phones), found = new Map();
    if (!groups.size) return found;
    for (const item of await client.consultarBlocklist([...groups.keys()], op, { signal })) {
        for (const original of groups.get(item.telefone) || []) found.set(original, dataBrasil(item.desde));
    }
    return found;
}

/** Consulta da aba Blocklist: Map número -> bloqueios vigentes [{operacao, origem, data_adicao, validade}]. */
async function findBlockedDetail(client, phones, { signal } = {}) {
    const groups = porTelefone(phones), found = new Map();
    if (!groups.size) return found;
    await client.queryPages({ consulta: 'blocklist_detalhe', parametros: { telefones: [...groups.keys()] }, signal, onPage: async rows => {
        for (const row of rows) {
            const item = { operacao: row.operacao, origem: row.origem || null,
                organizacaoId: row.organizacao_id == null ? null : Number(row.organizacao_id),
                data_adicao: row.data_adicao, validade: row.validade || null };
            for (const original of groups.get(row.telefone) || []) {
                if (!found.has(original)) found.set(original, []);
                found.get(original).push(item);
            }
        }
    } });
    return found;
}

/**
 * Quantos telefones eram novos NA OPERAÇÃO (padrão C6). Repetidos e já bloqueados nela não contam.
 * Bloqueio permanente, valendo para a operação inteira; a origem fica `api-gerenciador` e o
 * motivo diz de onde veio (alimentação ou inclusão manual).
 */
async function addPhones(client, phones, { origem = 'gerenciador', operacao = 'c6', signal } = {}) {
    const op = operacaoValida(operacao);
    const list = [...porTelefone(phones).keys()];
    if (!list.length) return 0;
    return client.incluirBlocklist(list, op, { motivo: origem, signal });
}

/** Total da lista e quantos entraram hoje (horário de Brasília). */
async function stats(client, { signal } = {}) {
    let data = { total: 0, addedToday: 0 };
    await client.queryPages({ consulta: 'blocklist_resumo', signal, onPage: async rows => {
        if (rows[0]) data = { total: Number(rows[0].total) || 0, addedToday: Number(rows[0].hoje) || 0 };
    } });
    return data;
}

/**
 * Block por operação da Fastway (números que não atendem ou caem na caixa postal), espelhada pelo hub.
 * Listas: C6 = 2, Mercado Pago e PagBank = 3 (dividem), Santander = 4.
 */
const OPERATION_BLOCKS = Object.freeze([
    Object.freeze({ id: 2, name: 'C6' }),
    Object.freeze({ id: 3, name: 'Mercado Pago e PagBank' }),
    Object.freeze({ id: 4, name: 'Santander' }),
]);

function operationBlock(id) {
    return OPERATION_BLOCKS.find(item => item.id === Number(id)) || null;
}

/** Set com os telefones vigentes da operação, só DDD + número. */
async function loadOperationBlock(client, operacaoId, { signal } = {}) {
    const operation = operationBlock(operacaoId);
    if (!operation) throw new Error('Escolha a operação da block de números ruins.');
    const phones = new Set();
    await client.queryPages({ consulta: 'blocklist_fastway', parametros: { operacao_id: operation.id }, signal, pageSize: 50000, onPage: async rows => {
        for (const row of rows) { const fone = String(row.fone ?? '').replace(/\D/g, ''); if (fone) phones.add(fone); }
    } });
    return phones;
}

module.exports = { OPERACOES, operacaoValida, OPERATION_BLOCKS, operationBlock, loadOperationBlock, findBlocked, findBlockedDetail, addPhones, stats, digits };
