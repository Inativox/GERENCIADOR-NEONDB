'use strict';
const { normalizeFilters, generationRow, fail, checkCancelled, MAX_BATCH_SIZE, FIELD_ALIASES } = require('./receita');

const WAIT_MS = 900000;
const PAGE_SIZE = 50000;
// Result pages read at the same time; measured on a real flow before choosing.
const PARALLEL_PAGES = 6;
const READ_ERROR = 'Não foi possível ler a base Receita no BigQuery. Retome do último lote salvo.';
const BYTES_LIMIT_ERROR = 'A consulta da Receita no BigQuery passou do limite de custo configurado (80 GB). Restrinja os filtros ou use a fonte Neon.';
// O SQL fica no hub (consulta receita_empresas da Ponte de Dados); aqui só se validam filtros e campos.
// The payload is billed per JSON field read: selecting only what the flow uses reads less and downloads less.
const REQUIRED = ['cnpj', 'razao_social', 'situacao_cadastral_cod', 'situacao_cadastral'];
function selectedFields(fields) {
    if (fields == null) return Object.keys(FIELD_ALIASES);
    if (!Array.isArray(fields) || fields.some(name => !Object.hasOwn(FIELD_ALIASES, name))) fail('Campos Receita inválidos.');
    return Object.keys(FIELD_ALIASES).filter(name => REQUIRED.includes(name) || fields.includes(name));
}

function totalFor(filters, savedCount) {
    if (!Number.isSafeInteger(savedCount) || savedCount < 0) fail('Cache Receita inválido.');
    const total = filters.limit == null ? null : filters.limit + savedCount;
    if (total !== null && !Number.isSafeInteger(total)) fail('Limite Receita inválido.');
    return total;
}

// queryPages awaits onPage, so holding the page until the generator takes it
// keeps at most one page waiting while the previous one is being saved.
function pageQueue() {
    const pages = []; let ended = false, error, wake, stopped = false;
    const releases = [];
    const notify = () => { const resolve = wake; wake = null; resolve?.(); };
    return {
        onPage: rows => new Promise((resolve, reject) => {
            if (stopped) { reject(new Error('Leitura encerrada.')); return; }
            pages.push(rows); releases.push({ resolve, reject }); notify();
        }),
        finish(value) { if (value) error = value; ended = true; notify(); },
        async next() {
            while (!pages.length && !ended) await new Promise(resolve => { wake = resolve; });
            if (pages.length) { releases.shift().resolve(); return pages.shift(); }
            if (error) throw error;
            return null;
        },
        stop() { stopped = true; for (const release of releases.splice(0)) release.reject(new Error('Leitura encerrada.')); pages.length = 0; notify(); }
    };
}

async function* iterateReceitaBq({ bq, filters = {}, batchSize = 50000, savedCount = 0, isSaved = () => false, signal, fields, parallel = PARALLEL_PAGES } = {}) {
    const selected = normalizeFilters(filters);
    if (!Number.isSafeInteger(batchSize) || batchSize < 1 || batchSize > MAX_BATCH_SIZE) fail('Lote Receita inválido.');
    if (!bq || typeof bq.queryPages !== 'function') fail('Cadastre a chave da Ponte de Dados antes de gerar a base Receita.');
    if (fields != null) selectedFields(fields);
    const total = totalFor(selected, savedCount);
    checkCancelled(signal);
    const controller = new AbortController();
    const onAbort = () => controller.abort();
    signal?.addEventListener('abort', onAbort, { once: true });
    const queue = pageQueue();
    const running = Promise.resolve()
        .then(() => bq.queryPages({ consulta: 'receita_empresas', parametros: { filtros: selected, campos: fields ?? null, total }, signal: controller.signal, pageSize: PAGE_SIZE, onPage: queue.onPage, waitMs: WAIT_MS, parallel }))
        .then(() => queue.finish(), error => queue.finish(error));
    const abortWake = () => queue.finish();
    signal?.addEventListener('abort', abortWake, { once: true });
    let remaining = selected.limit, output = [];
    try {
        while (true) {
            checkCancelled(signal);
            const page = await queue.next();
            checkCancelled(signal);
            if (!page) break;
            for (const record of page) {
                checkCancelled(signal);
                const row = generationRow(record, isSaved);
                if (!row) continue;
                output.push(row);
                if (remaining !== null) remaining--;
                if (output.length === batchSize || remaining === 0) { yield { rows: output }; output = []; }
                if (remaining === 0) return;
            }
        }
        if (output.length) yield { rows: output };
    } catch (value) {
        checkCancelled(signal);
        // Access errors keep their message; an expired login keeps its code so the app can renew it.
        if (['FLOW_VALIDATION', 'BQ_CREDENTIAL_INVALID'].includes(value.code)) throw value;
        if (value.code === 'BQ_BYTES_LIMIT') fail(BYTES_LIMIT_ERROR);
        fail(READ_ERROR);
    } finally {
        signal?.removeEventListener('abort', onAbort);
        signal?.removeEventListener('abort', abortWake);
        controller.abort();
        queue.stop();
        await running; // lets queryPages cancel the remote job before returning
    }
}

module.exports = { iterateReceitaBq };
