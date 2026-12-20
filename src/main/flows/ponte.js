'use strict';
/**
 * Cliente da Ponte de Dados do hub (desde a 1.8.34). O app não fala mais com o BigQuery nem guarda
 * credencial do Google: pede a consulta pelo nome, manda só os parâmetros, e o SQL fica no hub.
 * A chave vai no cabeçalho, nunca na URL, e nenhuma mensagem de erro a repete.
 */
const axios = require('axios');
const { restoreCnpj } = require('./bq');

const PONTE_URL = 'https://hub.mbfinance.com.br/api/v1/dados';
const LOTE_TELEFONES = 5000;
const PAGE_ROWS = 20000;
const RETRY_DELAYS_MS = [1000, 4000];
// O limite é por minuto: três esperas cobrem a janela inteira.
const RATE_DELAYS_MS = [15000, 25000, 30000];
const FORA_DO_AR = 'O hub não respondeu. A Ponte de Dados funciona de segunda a sexta, das 05h30 às 20h. Confira a conexão e tente de novo.';
const ACESSO_NEGADO = {
    suspenso: 'O acesso deste aplicativo à Ponte de Dados está suspenso. Fale com o TI.',
    fora_horario: 'A Ponte de Dados está fora do horário liberado para este aplicativo.',
    sem_escopo: 'A chave da Ponte de Dados não tem acesso a estes dados. Fale com o TI.',
};

const erro = (message, code, extra = {}) => Object.assign(new Error(message), { code, ...extra });
const cancelada = () => new Error('Consulta cancelada.');

function pause(ms, signal) {
    return new Promise(resolve => {
        const timer = setTimeout(resolve, ms);
        signal?.addEventListener?.('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
    });
}

/** O formato da blocklist: DDD + número, sem 55 nem 0 na frente. Vazio = não é telefone com DDD. */
function telefoneDaPonte(value) {
    let digits = String(value ?? '').replace(/\D/g, '');
    if ((digits.length === 12 || digits.length === 13) && digits.startsWith('55')) digits = digits.slice(2);
    if ((digits.length === 11 || digits.length === 12) && digits.startsWith('0')) digits = digits.slice(1);
    return digits.length === 10 || digits.length === 11 ? digits : '';
}

function traduzir(error) {
    const status = error.response?.status, motivo = error.response?.data?.motivo;
    if (status === 401) return erro('A chave da Ponte de Dados não vale mais. Cadastre a chave nova em Fluxos, Acessos às fontes.', 'BQ_CREDENTIAL_INVALID');
    if (status === 403) return erro(ACESSO_NEGADO[motivo] || 'A Ponte de Dados recusou o acesso. Fale com o TI.', 'FLOW_VALIDATION');
    if (status === 422 && motivo === 'limite_custo') return erro('A consulta passou do limite de custo.', 'BQ_BYTES_LIMIT');
    if (status === 429) return erro('Muitos pedidos à Ponte de Dados no último minuto. Aguarde um pouco e tente de novo.', 'FLOW_VALIDATION', { rate: true });
    if (status === 400 || status === 404) return erro('A Ponte de Dados recusou a consulta. Atualize o aplicativo e tente de novo.', 'FLOW_VALIDATION');
    if (motivo === 'erro_bigquery') return erro('O hub não conseguiu consultar os dados agora. Tente de novo em alguns minutos.', 'FLOW_VALIDATION', { retryable: true });
    return erro(FORA_DO_AR, 'FLOW_VALIDATION', { retryable: true });
}

function createPonteClient({ token, baseUrl = process.env.PONTE_DADOS_URL || PONTE_URL, http = axios, sleep = pause } = {}) {
    const request = async (method, path, { data, params, signal } = {}) => {
        if (!token) throw erro('Cadastre a chave da Ponte de Dados em Fluxos, Acessos às fontes.', 'BQ_CREDENTIAL_INVALID');
        for (let retries = 0, rates = 0; ;) {
            if (signal?.aborted) throw cancelada();
            try {
                return (await http.request({ method, url: baseUrl + path, data, params, signal, timeout: 90000, headers: { 'X-API-Key': token } })).data;
            } catch (cause) {
                if (signal?.aborted) throw cancelada();
                const failure = traduzir(cause);
                if (failure.rate && rates < RATE_DELAYS_MS.length) await sleep(RATE_DELAYS_MS[rates++], signal);
                else if (failure.retryable && retries < RETRY_DELAYS_MS.length) await sleep(RETRY_DELAYS_MS[retries++], signal);
                else throw failure;
            }
        }
    };
    const toObjects = page => {
        if (!Array.isArray(page.linhas) || !Array.isArray(page.colunas)) throw erro('A Ponte de Dados devolveu uma resposta inesperada.', 'FLOW_VALIDATION');
        return page.linhas.map(line => Object.fromEntries(page.colunas.map((name, index) => [name, line[index] ?? null])));
    };
    const readPage = (id, start, size, signal) => request('GET', `/consultas/resultado/${id}`, { params: { inicio: start, tamanho: size }, signal });

    // Lê o resultado por posição, `parallel` páginas por vez, e entrega uma de cada vez. Página curta pede o resto.
    const readRest = async ({ id, total, parallel, pageSize, signal, onPage }, state) => {
        const pending = [];
        for (let start = state.rows; start < total; start += pageSize) pending.push([start, Math.min(pageSize, total - start)]);
        let chain = Promise.resolve(), failed = false;
        const deliver = async rows => {
            const previous = chain; let release;
            chain = new Promise(resolve => { release = resolve; });
            try { await previous; if (!failed) { await onPage(rows); state.rows += rows.length; } } finally { release(); }
        };
        const worker = async () => {
            try {
                while (pending.length && !failed) {
                    if (signal?.aborted) throw cancelada();
                    const [start, size] = pending.shift();
                    const rows = toObjects(await readPage(id, start, size, signal));
                    if (!rows.length) throw erro('A Ponte de Dados devolveu uma página vazia. Tente novamente.', 'FLOW_VALIDATION');
                    if (rows.length < size) pending.unshift([start + rows.length, size - rows.length]);
                    await deliver(rows);
                }
            } catch (cause) { failed = true; throw cause; }
        };
        await Promise.all(Array.from({ length: parallel }, worker));
    };

    /** Pede a consulta pelo nome e entrega as linhas em páginas, na ordem quando `parallel` é 1. */
    const queryPages = async ({ consulta, parametros = {}, signal, pageSize = PAGE_ROWS, onPage = async () => {}, waitMs = 180000, parallel = 1 } = {}) => {
        const state = { rows: 0 }, started = Date.now();
        let id, complete = false;
        try {
            let page = await request('POST', `/consultas/${consulta}`, { data: { parametros, tamanho: pageSize }, signal });
            id = page.id;
            while (!page.pronto) {
                if (!id || Date.now() - started > waitMs) throw erro('A consulta demorou demais. Tente novamente.', 'FLOW_VALIDATION');
                page = await readPage(id, 0, pageSize, signal);
            }
            const total = Number(page.total) || 0, rows = toObjects(page);
            if (signal?.aborted) throw cancelada();
            await onPage(rows);
            state.rows = rows.length;
            if (state.rows < total) await readRest({ id, total, parallel, pageSize, signal, onPage }, state);
            if (state.rows !== total) throw erro('A Ponte de Dados devolveu menos linhas que o esperado. Tente novamente.', 'FLOW_VALIDATION');
            complete = true;
            return { rows: state.rows, jobId: id };
        } finally {
            if (!complete && id) await request('POST', `/consultas/resultado/${id}/cancelar`).catch(() => {});
        }
    };

    /** Lista de {telefone, desde} bloqueados para a operação (dela ou de todas, inclusive temporários). */
    const consultarBlocklist = async (telefones, operacao, { signal } = {}) => {
        const found = [];
        for (let start = 0; start < telefones.length; start += LOTE_TELEFONES) {
            const answer = await request('POST', '/blocklist/consulta', { signal, data: { telefones: telefones.slice(start, start + LOTE_TELEFONES), operacoes: [operacao], incluir_temporarios: true } });
            if (!Array.isArray(answer?.bloqueados)) throw erro('A Ponte de Dados devolveu uma resposta inesperada.', 'FLOW_VALIDATION');
            for (const item of answer.bloqueados) found.push(item);
        }
        return found;
    };

    /** Bloqueia os telefones na operação. Devolve quantos eram novos. */
    const incluirBlocklist = async (telefones, operacao, { motivo, signal } = {}) => {
        let added = 0;
        for (let start = 0; start < telefones.length; start += LOTE_TELEFONES) {
            const answer = await request('POST', '/blocklist/incluir', { signal, data: { telefones: telefones.slice(start, start + LOTE_TELEFONES), operacao, motivo } });
            added += Number(answer?.novos) || 0;
        }
        return added;
    };

    const loadRoot = async (pipelines, { signal, onProgress = () => {} } = {}) => {
        if (!Array.isArray(pipelines) || !pipelines.length || pipelines.some(id => !Number.isSafeInteger(id) || id < 1)) throw new Error('Pipelines inválidos para raiz BQ.');
        const documents = new Set(); let skipped = 0, restored = 0;
        const { jobId } = await queryPages({ consulta: 'bitrix_raiz', parametros: { pipelines }, signal, onPage: async rows => {
            for (const row of rows) {
                const normalized = restoreCnpj(row.document);
                if (normalized) { documents.add(normalized); if (String(row.document).length < 14) restored++; } else skipped++;
                if (documents.size > 1000000) throw new Error('A raiz BQ excede 1 milhão de documentos. Revise a fonte antes de executar.');
            }
            onProgress({ documents: documents.size });
        } });
        if (!documents.size) throw new Error('A raiz BQ não retornou documentos utilizáveis. A limpeza foi interrompida.');
        return { documents: [...documents], info: { source: 'bq', pipelines, queriedAt: new Date().toISOString(), count: documents.size, skipped, restored, jobId, coverage: 'histórico disponível de negócios e fases; documentos ausentes não podem ser recuperados' } };
    };

    /** Confere a chave e os dados liberados, sem rodar consulta. */
    const test = async () => {
        const { recursos = [] } = await request('GET', '/uso');
        const missing = ['blocklist', 'receita', 'bitrix'].filter(name => !recursos.includes(name) && !recursos.includes('all'));
        if (missing.length) throw erro(`A chave da Ponte de Dados não libera: ${missing.join(', ')}. Fale com o TI.`, 'FLOW_VALIDATION');
        return { success: true, message: 'Acesso à Ponte de Dados verificado.' };
    };

    return { queryPages, consultarBlocklist, incluirBlocklist, loadRoot, test };
}

module.exports = { PONTE_URL, LOTE_TELEFONES, FORA_DO_AR, telefoneDaPonte, createPonteClient };
