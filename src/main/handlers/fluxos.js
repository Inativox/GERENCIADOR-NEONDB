const { ipcMain, app, dialog, shell, safeStorage } = require('electron');
const fs = require('fs');
const path = require('path');
const ExcelJS = require('exceljs');
const { parse } = require('csv-parse');
const { Pool } = require('pg');
const Store = require('electron-store');
const state = require('../state');
const { createFlowManager } = require('../flows/manager');
const { restoreCnpj } = require('../flows/bq');
const { createPonteClient } = require('../flows/ponte');
const { createPonteAcesso } = require('../ponteAcesso');
const { defaults, OPERATIONS, MAX_ROWS } = require('../flows/config');
const { listFormats } = require('../flows/formats');
const { listLayoutFields } = require('../flows/layouts');
const { getReceitaMetadata } = require('../flows/receita');
const { readOnlyPoolOptions } = require('../flows/postgres');
const { createReceitaOptions } = require('../flows/receitaOptions');
const privateConfig = require('../runtimeConfig');

async function readRootFile(filename, signal) {
    const documents = new Set(); let skipped = 0;
    const add = value => { const result = restoreCnpj(value); if (result) documents.add(result); else if (value) skipped++; };
    const cancelled = () => { if (signal?.aborted) throw new Error('Leitura da raiz cancelada.'); };
    if (/\.csv$/i.test(filename)) {
        const handle = await fs.promises.open(filename, 'r'); const buffer = Buffer.alloc(4096); await handle.read(buffer, 0, buffer.length, 0); await handle.close();
        const firstLine = buffer.toString('utf8').split(/\r?\n/)[0];
        const source = fs.createReadStream(filename);
        const stream = parse({ bom: true, columns: true, delimiter: firstLine.includes(';') ? ';' : ',', skip_empty_lines: true });
        source.on('error', error => stream.destroy(error)); source.pipe(stream);
        let key;
        try { for await (const record of stream) { cancelled(); if (!key) { key = Object.keys(record).find(item => /^(cpf|cnpj)$/i.test(item.trim())); if (!key) throw new Error('A raiz precisa da coluna CNPJ ou CPF.'); } add(record[key]); } }
        finally { source.destroy(); stream.destroy(); }
    } else {
        const workbook = new ExcelJS.stream.xlsx.WorkbookReader(filename, { worksheets: 'emit', sharedStrings: 'cache', styles: 'ignore', hyperlinks: 'ignore' });
        for await (const worksheet of workbook) {
            let index;
            for await (const row of worksheet) {
                cancelled();
                if (!index) { row.eachCell((cell, position) => { if (/^(cnpj|cpf)$/i.test(String(cell.value).trim())) index = position; }); if (!index) throw new Error('A raiz precisa da coluna CNPJ ou CPF.'); }
                else add(row.getCell(index).text);
            }
            break;
        }
    }
    if (!documents.size) throw new Error('Arquivo raiz sem documentos utilizáveis.');
    return { documents: [...documents], info: { source: 'file', count: documents.size, skipped, queriedAt: new Date().toISOString() } };
}
function register() {
    const store = new (require('../settingsWriteRetry')(Store))();
    const selectedDirectories = new Map();
    const cacheDirectory = () => store.get('flow_cache_directory') || path.join(app.getPath('userData'), 'flows');
    const cacheDirectories = () => [...new Set([cacheDirectory(), ...(Array.isArray(store.get('flow_cache_directories')) ? store.get('flow_cache_directories') : [])])].filter(directory => typeof directory === 'string' && path.isAbsolute(directory));
    const config = () => ({ receita: store.get('receita_connection_string') || process.env.RECEITA_DATABASE_URL, enrichment: state.pool?.options?.connectionString || store.get('db_connection_string') || process.env.DATABASE_URL });
    const receitaOptions = createReceitaOptions({ getConnection: () => config().receita, cacheDirectory: path.join(app.getPath('userData'), 'receita-options'), poolFactory: connection => new Pool(readOnlyPoolOptions(connection, { max: 1, timeout: 180000, connectionTimeout: 10000 })),
        // As opções da Receita no BigQuery vêm pela Ponte de Dados, com a chave desta máquina.
        queryBq: action => queryBq(action) });
    // Desde a 1.8.34 o BigQuery é lido só pela Ponte de Dados do hub, com a chave cifrada desta máquina.
    const ponte = createPonteAcesso({ store, safeStorage, privateDirectory: path.join(app.getPath('userData'), 'private') });
    const bq = () => createPonteClient({ token: ponte.token() });
    const queryBq = action => action(bq());
    const bqAvailable = () => ponte.configured();
    // Situação Receita, blocklist e Limpeza Local usam o mesmo acesso; os workers recebem a chave do processo principal.
    state.bqReceitaService = { configured: bqAvailable, client: bq, access: () => ({ token: ponte.token() }) };
    state.bqRootService = { loadRoot: (pipelines, options = {}) => bq().loadRoot(pipelines, options) };
    const manager = createFlowManager({
        baseDirectory: path.join(app.getPath('userData'), 'flows'), getUser: () => state.currentUser,
        resolveFastwayCredentials: () => privateConfig.getFastwayCredentials(),
        getCacheDirectory: cacheDirectory,
        getCacheDirectories: cacheDirectories,
        resolveConnections(flow) {
            const connections = config();
            const fromBq = flow.generation?.source === 'bq';
            if (!fromBq && !connections.receita) throw new Error('Configure a base da Receita na tela de login.');
            if ((flow.enrichment.enabled || (flow.cleaning.enabled && flow.cleaning.invalidPhones)) && !connections.enrichment) throw new Error('Configure o banco do Gerenciador para enriquecimento e filtros de telefone.');
            // The blocklist lives in BigQuery (1.8.26+), even when the list is generated from Neon.
            if ((flow.cleaning.blocklist || fromBq) && !bqAvailable()) throw new Error('Cadastre a chave da Ponte de Dados em Fluxos, Acessos às fontes.');
            // O worker monta o próprio cliente da Ponte com esta chave.
            const access = { token: ponte.token() };
            if (!fromBq) return { ...connections, bq: access };
            return { enrichment: connections.enrichment, bq: access };
        },
        async resolveRoot(flow, options) {
            const source = flow.cleaning.enabled ? flow.cleaning.rootSource : 'none';
            if (source === 'bq') return state.bqRootService.loadRoot(flow.pipelines, options);
            if (source === 'file') return readRootFile(flow.cleaning.rootFile, options.signal);
            if (source === 'neon') {
                if (!config().enrichment) throw new Error('Configure o banco para consultar a raiz Neon.');
                const pool = new Pool(readOnlyPoolOptions(config().enrichment, { max: 1, timeout: 30000, connectionTimeout: 10000 }));
                try {
                    const unique = new Set(); let cursor = '', total = 0;
                    while (true) {
                        if (options.signal?.aborted) throw new Error('Leitura da raiz Neon cancelada.');
                        const rows = (await pool.query('SELECT cnpj FROM raiz_cnpjs WHERE cnpj > $1 ORDER BY cnpj LIMIT 5000', [cursor])).rows;
                        if (!rows.length) break;
                        total += rows.length;
                        if (total > 1000000) throw new Error('A raiz Neon excede 1 milhão de registros. Revise a fonte antes de executar.');
                        for (const row of rows) { const value = restoreCnpj(row.cnpj); if (value) unique.add(value); }
                        const next = String(rows[rows.length - 1].cnpj);
                        if (next <= cursor) throw new Error('A raiz Neon não permite paginação segura.');
                        cursor = next;
                        if (rows.length < 5000) break;
                    }
                    if (options.signal?.aborted) throw new Error('Leitura da raiz Neon cancelada.');
                    const documents = [...unique];
                    if (!documents.length) throw new Error('A raiz Neon está vazia ou sem documentos utilizáveis.');
                    return { documents, info: { source, count: documents.length, queriedAt: new Date().toISOString() } };
                } catch (error) { if (/^(A raiz|Leitura da raiz)/.test(error.message)) throw error; throw new Error('Não foi possível consultar a raiz Neon. Verifique o banco.'); }
                finally { await pool.end(); }
            }
            return { documents: [], info: { source: 'none', count: 0, queriedAt: new Date().toISOString() } };
        },
        resolveApiSession: username => require('../apiSessions').acquireFlowApiSession(username),
        onUpdate(job) { if (state.currentUser?.username === job.owner && state.mainWindow && !state.mainWindow.isDestroyed()) state.mainWindow.webContents.send('flow-update', job); },
    });
    state.flowManager = manager;
    const protect = action => async (event, argument) => {
        try {
            if (!state.currentUser || state.currentUser.role !== 'admin' || event.sender !== state.mainWindow?.webContents) throw new Error('Acesso negado. Entre com um perfil autorizado nesta janela.');
            return { success: true, ...await action(argument) };
        } catch (error) {
            const bqError = ['BQ_CREDENTIAL_INVALID', 'BQ_FORBIDDEN'].includes(error.code);
            const validationError = error.code === 'FLOW_VALIDATION';
            return { success: false, message: error.code && !bqError && !validationError ? 'Não foi possível concluir. Verifique os arquivos e a configuração de acesso.' : error.message, ...(bqError ? { code: error.code } : {}) };
        }
    };
    ipcMain.handle('flows-bootstrap', protect(() => {
        const bqConfigured = bqAvailable();
        const bootstrap = manager.bootstrap();
        return { ...bootstrap, defaults: defaults(), operations: OPERATIONS, formats: bootstrap.formats || listFormats(), layoutFields: listLayoutFields(), access: { neonConfigured: Boolean(config().enrichment), receitaConfigured: Boolean(config().receita), fastwayConfigured: privateConfig.fastwayStatus(), apiConfigured: Boolean(require('../keyfile').getApiCredentials()?.c6?.clientId && require('../keyfile').getApiCredentials()?.im?.clientId), bqConfigured }, limits: { maxRows: MAX_ROWS } };
    }));
    ipcMain.handle('flows-save-layout', protect(input => ({ layout: manager.saveLayout(input) })));
    ipcMain.handle('flows-configure-fastway', protect(input => { privateConfig.saveFastway(input); return { message: 'Credenciais Fastway salvas no armazenamento privado.' }; }));
    ipcMain.handle('flows-receita-options', protect(async input => {
        const owner = state.currentUser.username;
        const result = await receitaOptions.load(input);
        if (state.currentUser?.username !== owner || state.currentUser?.role !== 'admin') throw new Error('A sessão mudou. Reabra a geração de listas.');
        return result;
    }));
    ipcMain.handle('flows-delete-layout', protect(id => { manager.deleteLayout(id); return {}; }));
    ipcMain.handle('flows-preview-layout', protect(input => ({ preview: manager.previewLayout(input) })));
    ipcMain.handle('flows-save', protect(input => ({ flow: manager.save(input) })));
    ipcMain.handle('flows-delete', protect(id => { manager.delete(id); return {}; }));
    ipcMain.handle('flows-select-folder', protect(async () => {
        const result = await dialog.showOpenDialog(state.mainWindow, { title: 'Pasta para listas prontas', properties: ['openDirectory', 'createDirectory'] });
        if (result.canceled || !result.filePaths.length) return { cancelled: true };
        selectedDirectories.set(state.currentUser.username, result.filePaths[0]);
        return { path: result.filePaths[0] };
    }));
    ipcMain.handle('flows-start', protect(input => {
        if (require('./limpeza').isCleaning()) throw new Error('Aguarde a limpeza local terminar antes de iniciar um fluxo.');
        if (selectedDirectories.get(state.currentUser.username) !== input?.outputDirectory) throw new Error('Selecione a pasta de saída pelo aplicativo.');
        return { job: manager.start(input) };
    }));
    ipcMain.handle('flows-resume', protect(input => { if (require('./limpeza').isCleaning()) throw new Error('Aguarde a limpeza local terminar.'); const payload = typeof input === 'string' ? { jobId: input } : input; return { job: manager.resume(payload?.jobId, { retryUncertainUpload: payload?.retryUncertainUpload === true }) }; }));
    ipcMain.handle('flows-cancel', protect(id => { manager.cancel(id); return {}; }));
    ipcMain.handle('flows-discard-cache', protect(async id => ({ job: await manager.discardCache(id) })));
    ipcMain.handle('flows-select-cache-folder', protect(async () => {
        const owner = state.currentUser.username;
        const result = await dialog.showOpenDialog(state.mainWindow, { title: 'Pasta para o cache de novas execuções', properties: ['openDirectory', 'createDirectory'] });
        if (result.canceled || !result.filePaths.length) return { cancelled: true };
        if (state.currentUser?.username !== owner || state.currentUser?.role !== 'admin') throw new Error('A sessão mudou. Reabra a geração de listas.');
        const directory = path.join(result.filePaths[0], 'Gerenciador-cache');
        fs.mkdirSync(directory, { recursive: true });
        store.set('flow_cache_directories', [...new Set([...cacheDirectories(), directory])]);
        store.set('flow_cache_directory', directory);
        return { path: directory };
    }));
    ipcMain.handle('flows-open-output', protect(async input => { const error = await shell.openPath(manager.output(input.jobId, input.path)); if (error) throw new Error('Não foi possível abrir o arquivo.'); return {}; }));
    ipcMain.handle('flows-configure-receita', protect(async input => {
        if (manager.isBusy()) throw new Error('Aguarde ou cancele o fluxo antes de mudar o acesso.');
        const connectionString = input?.connectionString;
        if (typeof connectionString !== 'string' || connectionString.length > 4096 || !/^postgres(ql)?:\/\//i.test(connectionString)) throw new Error('Informe uma conexão PostgreSQL válida da base Receita.');
        const pool = new Pool(readOnlyPoolOptions(connectionString, { max: 1, timeout: 15000, connectionTimeout: 10000 }));
        try { await getReceitaMetadata(pool); store.set('receita_connection_string', connectionString); return { message: 'Fonte Receita verificada e salva nesta máquina.' }; }
        catch (error) {
            if (error.code === 'FLOW_VALIDATION') throw error;
            throw new Error('Não foi possível validar a fonte Receita. Confira acesso e schema de empresas.');
        }
        finally { await pool.end(); }
    }));
    // A chave é colada na tela, conferida no hub e guardada cifrada; a tela nunca a recebe de volta.
    ipcMain.handle('flows-configure-bq', protect(async input => {
        if (manager.isBusy() || require('./limpeza').isCleaning()) throw new Error('Aguarde a limpeza ou o fluxo antes de mudar o acesso.');
        const token = ponte.validate(input?.token);
        await createPonteClient({ token }).test();
        ponte.save(token);
        return { message: 'Chave da Ponte de Dados conferida e salva nesta máquina.' };
    }));
    ipcMain.handle('flows-test-bq', protect(() => queryBq(client => client.test())));
    ipcMain.on('logout', () => { manager.cancelActive(); });
    app.on('before-quit', () => { manager.cancelActive(); void receitaOptions.close().catch(() => {}); });
}
module.exports = { register, readRootFile };
