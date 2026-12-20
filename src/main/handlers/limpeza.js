/**
 * Handlers da aba Limpeza Local:
 * start-cleaning, feed-root-database
 */
const { ipcMain } = require('electron');
const path = require('path');
const fs = require('fs');
const XLSX = require('xlsx');
const ExcelJS = require('exceljs');


const state = require('../state');
const { PROHIBITED_CNAES, queryWithRetry, logSystemAction } = require('../database/connection');
const { readSpreadsheet, writeSpreadsheet } = require('./files');
const { normalizarTelefone, phoneIndices, createCrossListContext, cruzarECompactar, commitCrossList } = require('../limpezaTelefones');
const { OPERATIONS } = require('../flows/config');
const { csvRow } = require('../flows/pipeline');
const { document: receitaCnpj } = require('../receitaSituacao');
const blocklistBq = require('../blocklistBq');



const isAdmin = () => state.currentUser && state.currentUser.role === 'admin';
let cleaningSender = null;
let rootController = null;

// --- CSV ADICIONAL ---
// Recebe as linhas já limpas e gera o CSV no formato do Importar Mailing (BOM, ";", colunas fixas).
// Não usa XLSX.sheet_to_csv: ele grava CNPJ numérico como 1.23457E+13 e datas no formato americano.
async function saveCsvCopy(file, rows, log) {
    const { dir, name, ext } = path.parse(file);
    if (ext.toLowerCase() === '.csv') return log(`ℹ️ ${path.basename(file)} já é CSV: o CSV adicional não foi gerado.`);
    const csvPath = path.join(dir, `${name}.csv`);
    const width = rows[0].length;
    const csvValue = value => value instanceof Date ? value.toLocaleDateString('pt-BR') : value;
    // Array.from preenche células vazias no fim da linha, mantendo todas com a largura do cabeçalho.
    const lines = rows.map(row => csvRow(Array.from({ length: width }, (_, index) => csvValue(row[index]))));
    try {
        await fs.promises.writeFile(csvPath, '\uFEFF' + lines.join(''));
        log(`📄 CSV adicional salvo: ${csvPath}`);
    } catch (error) {
        log(`⚠️ Não foi possível gravar o CSV ${path.basename(csvPath)} (${error.code || error.message}). Feche o arquivo se estiver aberto. O xlsx limpo foi salvo normalmente.`);
    }
}

// --- MANTER SÓ ESTES CNAES ---
// Mesmo formato do "Colar lista de CNAEs" do Gerar Listas: 7 dígitos ou 4781-4/00.
const CNAE_PATTERN = /^(\d{7}|\d{4}-\d\/\d{2})$/;
// O Excel perde o zero inicial de CNAEs numéricos (0111301 vira 111301).
const cnaeKey = value => String(value).replace(/\D/g, '').padStart(7, '0');

function parseKeepCnaes(text) {
    const tokens = String(text ?? '').trim().split(/[\s,;]+/).filter(Boolean);
    if (!tokens.length) throw new Error('Cole ao menos um CNAE para usar "Manter só estes CNAEs".');
    const invalid = tokens.filter(token => !CNAE_PATTERN.test(token));
    if (invalid.length) throw new Error(`CNAEs inválidos: ${invalid.slice(0, 5).join(', ')}${invalid.length > 5 ? '…' : ''}. Use 7 dígitos ou o formato 4781-4/00.`);
    return new Set(tokens.map(cnaeKey));
}

// --- CNAES DE MÁQUINA ---
// Lista salva da chave "CNAEs de máquina". 4782202 fica de fora: é proibido e sairia da lista de qualquer jeito.
const MACHINE_CNAES = [
    '1091102', '4721102', '5611201', '5611203', '5612104', '5612105', '5620102', '5620104', '4723700', '4712100',
    '4722901', '4722902', '4711302', '4729699', '4781400', '4782201', '4713001', '4754701', '4761001', '4761003',
    '4763601', '4763602', '4753900', '4751201', '4752100', '4744100', '4744005', '4759801', '4744099', '8630503',
    '8630501', '8650003', '8650006', '8690901', '9602501', '9602502', '9609206', '4789004', '7500100', '4520001',
    '4530701', '9313100', '8592901', '8593700', '5510801', '5510803'
];

// As duas chaves somam: fica o CNPJ cujo CNAE está nos CNAEs de máquina ou na lista colada.
function resolveKeepCnaes({ keepCnaesText, machineCnaes }) {
    if (keepCnaesText == null && !machineCnaes) return null;
    const keepCnaes = keepCnaesText == null ? new Set() : parseKeepCnaes(keepCnaesText);
    if (machineCnaes) MACHINE_CNAES.forEach(code => keepCnaes.add(code));
    return keepCnaes;
}

const PROHIBITED_KEYS = new Set([...PROHIBITED_CNAES].map(cnaeKey));
// Proibidos colados saem da lista: essas empresas são removidas como qualquer CNAE fora dela.
function withoutProhibited(keepCnaes) {
    const ignored = [...keepCnaes].filter(code => PROHIBITED_KEYS.has(code));
    ignored.forEach(code => keepCnaes.delete(code));
    if (!keepCnaes.size) throw new Error('Todos os CNAEs colados são proibidos. Nenhuma linha ficaria na lista.');
    return ignored;
}

// Uma consulta por planilha: cada CNPJ válido vai uma vez à Receita, que devolve o CNAE principal.
async function loadReceitaCnaes(rows, column, findCnaes, log, progress) {
    const documents = [...new Set(rows.map(row => receitaCnpj(row[column])).filter(Boolean))];
    const cnaes = await findCnaes(documents, done => progress(Math.floor((done / documents.length) * 100)));
    log(`🔎 CNAE principal na Receita: ${cnaes.size.toLocaleString('pt-BR')} de ${documents.length.toLocaleString('pt-BR')} CNPJs encontrados.`);
    return cnaes;
}

// --- PROCESSAMENTO DE ARQUIVO DE LIMPEZA ---
async function processFile(fileObj, rootSet, options, event, crossList = createCrossListContext()) {
    const file = fileObj.path;
    const id = fileObj.id;
    const logBuffer = [];
    const log = (msg) => logBuffer.push(msg);
    const progress = (pct) => event.sender.send("progress", { id, progress: pct });
    const { backup, checkBlocklist, removeLandlines, checkNumerosInvalidos, fillLivre5, keepCnaes, findCnaes, cleaningDate, operationBlockPhones } = options;

    const cleanClientName = (name) => {
        if (!name || typeof name !== 'string') return name;
        return name.replace(/^[\d.\- ]+|[\d.\- ]+$/g, '').trim();
    };

    if (!fs.existsSync(file)) return { processed: false, logs: [`❌ Arquivo não encontrado: ${path.basename(file)}`] };

    if (backup) {
        const p = path.parse(file);
        const bkp = path.join(p.dir, `${p.name}.backup_${Date.now()}${p.ext}`);
        fs.copyFileSync(file, bkp);
        log(`Backup criado: ${bkp}`);
    }

    const wb = await readSpreadsheet(file);
    const sheet = wb.Sheets[wb.SheetNames[0]];
    const data = XLSX.utils.sheet_to_json(sheet, { header: 1 });

    if (data.length <= 1) {
        log(`⚠️ Arquivo vazio ou sem dados: ${path.basename(file)}`);
        return { processed: false, logs: logBuffer };
    }

    const header = data[0];
    const cpfColIdx = header.findIndex(h => ["cpf", "cnpj"].includes(String(h).trim().toLowerCase()));
    const nomeColIdx = header.findIndex(h => String(h).trim().toLowerCase() === "nome");
    const cnaeColIdx = header.findIndex(h => ["cnae", "livre3"].includes(String(h).trim().toLowerCase()));
    const livre5ColIdx = header.findIndex(h => String(h).trim().toLowerCase() === "livre5");
    const foneIdxs = phoneIndices(header);

    if (cpfColIdx === -1) {
        log(`❌ ERRO: A coluna "cpf" ou "cnpj" não foi encontrada em ${path.basename(file)}. Pulando este arquivo.`);
        return { processed: false, logs: logBuffer };
    }
    if (nomeColIdx === -1) {
        log(`⚠️ AVISO: Nenhuma coluna "nome" encontrada em ${path.basename(file)}. A limpeza de nomes será ignorada para este arquivo.`);
    }
    if (foneIdxs.length === 0 && checkBlocklist) {
        log(`⚠️ AVISO: A verificação de blocklist está ativa, mas nenhuma coluna 'fone' (fone1 a fone16) foi encontrada.`);
    }
    //verificacao se as colunas fone da planilha estao presentes. adicionado por enzo. 
    if(foneIdxs.length === 0 && checkNumerosInvalidos){
     log(`⚠️ AVISO: A verificação de números inválidos está ativa, mas nenhuma coluna 'fone' (fone1 a fone16) foi encontrada.`);
    }
    if (cnaeColIdx === -1) {
        log(`⚠️ AVISO: Nenhuma coluna "cnae" ou "livre3" encontrada em ${path.basename(file)}. A verificação de CNAE será ignorada para este arquivo.`);
    }
    const livre5Value = `${path.parse(file).name} | ${cleaningDate}`;
    if (fillLivre5 && livre5ColIdx === -1) {
        log(`⚠️ AVISO: ${path.basename(file)} não possui a coluna "livre5". O preenchimento com nome e data foi ignorado.`);
    } else if (fillLivre5) {
        log(`🏷️ A coluna "livre5" de ${path.basename(file)} será preenchida com "${livre5Value}".`);
    }

    const cnaeByCnpj = keepCnaes ? await loadReceitaCnaes(data.slice(1), cpfColIdx, findCnaes, log, progress) : null;
    const cleaned = [header];
    let removedByRoot = 0;
    let removedByCnae = 0;
    let removedOutsideCnaes = 0;
    let withoutReceitaCnae = 0;
    let removedByBlocklist = 0;
    let removedInvalidPhonesNumber = 0; // adicionado por enzo
    let removedDdiCount = 0;
    let removedByOperationBlock = 0;
    let cleanedPhones = 0;
    let dirtyPhones = 0;

    for (let i = 1; i < data.length; i++) {
        if (i % 5000 === 0) await new Promise(resolve => setImmediate(resolve));
        const row = data[i];
        let key = row[cpfColIdx] == null ? '' : String(row[cpfColIdx]).trim();
        if (options.isAutoRoot && options.autoRootSource === 'bq') {
            // BQ returns 14-position CNPJs, including leading zeros and letters.
            key = key.toUpperCase().replace(/[\s./-]/g, '');
            if (/^\d{1,14}$/.test(key) && (key.length > 11 || String(header[cpfColIdx]).trim().toLowerCase() === 'cnpj')) key = key.padStart(14, '0');
        } else key = key.replace(/\D/g, '');

        if (key && rootSet.has(key)) {
            removedByRoot++;
            continue;
        }

        if (cnaeColIdx !== -1) {
            const cnaeValue = row[cnaeColIdx] ? String(row[cnaeColIdx]).replace(/\D/g, "").trim() : "";
            if (cnaeValue && PROHIBITED_CNAES.has(cnaeValue)) {
                removedByCnae++;
                continue;
            }
        }

        if (cnaeByCnpj) {
            const cnae = cnaeByCnpj.get(receitaCnpj(row[cpfColIdx]));
            if (!cnae || !keepCnaes.has(cnaeKey(cnae))) {
                removedOutsideCnaes++;
                if (!cnae) withoutReceitaCnae++;
                continue;
            }
        }

        foneIdxs.forEach(idx => {
            const raw = row[idx];
            const { phone, ddiRemoved } = normalizarTelefone(raw);
            if (raw !== null && raw !== undefined && String(raw).trim() && !phone) dirtyPhones++;
            if (ddiRemoved) removedDdiCount++;
            row[idx] = phone ? Number(phone) : null;
        });
        // Número ruim da operação sai só da célula; a empresa fica se tiver outro telefone.
        if (operationBlockPhones) {
            foneIdxs.forEach(idx => {
                if (row[idx] != null && operationBlockPhones.has(String(row[idx]))) { row[idx] = null; removedByOperationBlock++; }
            });
        }
        if (removeLandlines) {
            foneIdxs.forEach(idx => {
                const v = row[idx] ? String(row[idx]).trim() : "";
                if (/^\d{10}$/.test(v)) { row[idx] = null; cleanedPhones++; }
            });
        }

        if (nomeColIdx !== -1 && row[nomeColIdx]) {
            row[nomeColIdx] = cleanClientName(row[nomeColIdx]);
        }

        if (fillLivre5 && livre5ColIdx !== -1) {
            row[livre5ColIdx] = livre5Value;
        }

        cleaned.push(row);
    }

    const saveAdjusted = async rows => {
        const result = cruzarECompactar(header, rows, foneIdxs, cpfColIdx, crossList);
        const output = XLSX.utils.book_new();
        XLSX.utils.book_append_sheet(output, XLSX.utils.aoa_to_sheet(result.rows), wb.SheetNames[0]);
        writeSpreadsheet(output, file);
        // Só reserva as chaves depois de a planilha ter sido gravada.
        commitCrossList(crossList, result);
        // O CSV sai sempre, das mesmas linhas gravadas no xlsx, depois de toda a limpeza.
        await saveCsvCopy(file, result.rows, log);
        progress(100);
        if (!foneIdxs.length) log('Sem colunas fone: ajuste e exclusão de linhas sem contato não foram aplicados.');
        log(`✅ ${path.basename(file)}\n   • Pela Raiz: ${removedByRoot} | CNAE: ${removedByCnae} | Blocklist: ${removedByBlocklist}${keepCnaes ? ` | Fora da lista de CNAEs: ${removedOutsideCnaes} (sem CNAE na Receita: ${withoutReceitaCnae})` : ''}\n   • CNPJs repetidos: ${result.stats.repeatedDocuments} | Telefones repetidos: ${result.stats.repeatedPhones}\n   • Telefones sujos: ${dirtyPhones} | Números inválidos (BD): ${removedInvalidPhonesNumber}${operationBlockPhones ? ` | Números ruins da operação: ${removedByOperationBlock}` : ''}\n   • Linhas sem telefone: ${result.stats.withoutPhones} | Fones fixos: ${cleanedPhones} | DDIs removidos: ${removedDdiCount}\n   • Total final: ${result.rows.length - 1}`);
        return { processed: true, logs: logBuffer, removedOutsideCnaes };
    };

    if ((!checkBlocklist && !checkNumerosInvalidos) || foneIdxs.length === 0) {
        return saveAdjusted(cleaned.slice(1));
    }

    log(`Verificando blocklist para ${cleaned.length - 1} linhas (lotes de 30k)...`);

    const finalCleaned = [header];
    const dataToVerify = cleaned.slice(1);
    const BATCH_SIZE = 30000;

    for (let i = 0; i < dataToVerify.length; i += BATCH_SIZE) {
        const batch = dataToVerify.slice(i, i + BATCH_SIZE);
        const phonesInBatch = new Set();
        batch.forEach(row => {
            foneIdxs.forEach(foneIdx => {
                const v = row[foneIdx] ? String(row[foneIdx]).replace(/\D/g, "").trim() : "";
                if (v) {
                    phonesInBatch.add(v);
                    phonesInBatch.add(`55${v}`);
                }
            });
        });
        const blocked = new Set();
        //condicao nao verifica o checkBlockList se o toogle estiver desativado vai remover os blocklist de qualquer jeito. para corrigir isso devemos colocar (if (checkBlocklist && phonesInBatch.size > 0)) tornado a utilizacao do toggle sendo feito de forma correta. essa correcao foi adicionada por enzo.
        // Blocklist no BigQuery desde a 1.8.26 (o Neon segue só para telefones_invalidos).
        if (checkBlocklist && phonesInBatch.size > 0) {
            const found = await blocklistBq.findBlocked(options.blocklistBq, Array.from(phonesInBatch), { operacao: options.blocklistOperacao });
            for (const telefone of found.keys()) blocked.add(normalizarTelefone(telefone).phone);
        }

        //esse bloco de codigo verifica se tem numeros invalidos e numeros no lote faz uma query de leitura da tabela telefones_invalidos
        // e adiciona no set. adicionado por enzo.
        const invalidPhones = new Set()
        if(checkNumerosInvalidos && phonesInBatch.size > 0){
        const {rows} = await queryWithRetry(
        'SELECT telefone from telefones_invalidos WHERE telefone = ANY($1::text[])',
        [Array.from(phonesInBatch)], 3, log
        );
        rows.forEach(r => invalidPhones.add(normalizarTelefone(r.telefone).phone))
        
        }

        //esse bloco de codigo verifica se o numero esta bloqueado entao remove a linha da planilha ja numero invalidos remove apenas a celula. parte de numeros invalidos adicionado por enzo.
        for (const row of batch) {
            const isBlocked = foneIdxs.some(foneIdx => {
                const v = row[foneIdx] ? String(row[foneIdx]).replace(/\D/g, "").trim() : "";
                return v && blocked.has(v);
            });
            
            if (isBlocked) { removedByBlocklist++; continue; }
            //codigo abaixo remove apenas a celula do numero de telefone invalido.
            let hadInvalidPhone =  false;
            foneIdxs.forEach(foneIdx =>{
            const v = row[foneIdx] ? String(row[foneIdx]).replace(/\D/g, "").trim() : "";
            if(v && invalidPhones.has(v)){
            row[foneIdx] = null;
            hadInvalidPhone = true
            }
            });
            if(hadInvalidPhone){
            removedInvalidPhonesNumber++
            }

            finalCleaned.push(row); 
        }
        progress(Math.floor(((i + batch.length) / dataToVerify.length) * 100));
        await new Promise(resolve => setImmediate(resolve));
    }

    return saveAdjusted(finalCleaned.slice(1));
}

function register() {
    ipcMain.handle('local-cleaning-root-options', event => {
        if (!isAdmin() || event.sender !== state.mainWindow?.webContents) return { success: false, message: 'Acesso negado.' };
        return { success: true, operations: OPERATIONS.map(({ id, name, pipelines }) => ({ id, name, pipelines: [...pipelines] })) };
    });
    ipcMain.on('logout', () => rootController?.abort());
    ipcMain.on("start-cleaning", async (event, args) => {
        const send = (channel, payload) => {
            if (!event.sender.isDestroyed?.()) event.sender.send(channel, payload);
        };
        const log = message => send('log', message);
        if (state.flowManager?.isBusy()) {
            send('cleaning-finished', { success: false, message: 'Aguarde o fluxo em execução terminar.' });
            log('Aguarde o fluxo em execução terminar antes da limpeza local.');
            return;
        }
        if (!isAdmin()) {
            log('Acesso negado. Permissão de administrador necessária.');
            send('cleaning-finished', { success: false });
            return;
        }
        if (cleaningSender) {
            log('Uma limpeza já está em andamento. Aguarde a conclusão do lote.');
            if (cleaningSender !== event.sender) send('cleaning-finished', { success: false });
            return;
        }
        cleaningSender = event.sender;
        let success = false;
        let processados = 0;
        let pulados = 0;
        const owner = state.currentUser.username;
        const cancelRoot = () => rootController?.abort();
        try {
            // A exceção depende da sessão autenticada, nunca de dados enviados pela tela.
            args = { ...args, checkBlocklist: state.currentUser.username !== 'Davi' || args?.checkBlocklist === true };
            if (!Array.isArray(args?.cleanFiles) || args.cleanFiles.length === 0 ||
                args.cleanFiles.some(file => typeof file?.path !== 'string' || !file.path)) {
                throw new Error('Selecione ao menos um arquivo válido para limpar.');
            }
            const selectedPaths = new Set();
            for (const file of args.cleanFiles) {
                const resolved = path.resolve(file.path);
                const key = process.platform === 'win32' ? resolved.toLowerCase() : resolved;
                if (selectedPaths.has(key)) throw new Error(`Arquivo repetido no lote: ${path.basename(file.path)}. Selecione cada lista apenas uma vez.`);
                selectedPaths.add(key);
            }
            // A tela só envia o texto com a chave ligada; a lista é validada aqui, antes de abrir qualquer planilha.
            const keepCnaes = resolveKeepCnaes(args);
            if (keepCnaes && !state.receitaCnaeService?.configured()) throw new Error('Configure o banco da Receita na tela de login para usar o filtro de CNAEs.');
            const ignoredCnaes = keepCnaes ? withoutProhibited(keepCnaes) : [];
            const rootSource = args.autoRootSource ?? 'neon';
            if (args.isAutoRoot && !['neon', 'bq'].includes(rootSource)) throw new Error('Escolha Banco de Dados ou BigQuery como fonte do Auto Raiz.');
            const operation = args.isAutoRoot && rootSource === 'bq' ? OPERATIONS.find(item => item.id === args.autoRootOperation) : null;
            if (args.isAutoRoot && rootSource === 'bq' && !operation) throw new Error('Escolha o pipeline do BigQuery para carregar a raiz.');
            args.autoRootSource = rootSource;
            if (args.isAutoRoot && rootSource === 'neon' && !state.pool) throw new Error('Conecte ao banco do Gerenciador para carregar a raiz do Banco de Dados.');
            if (args.checkNumerosInvalidos && !state.pool) throw new Error('Conecte ao banco do Gerenciador para usar o filtro de números inválidos.');
            if (args.checkBlocklist && !state.bqReceitaService?.configured?.()) throw new Error('Cadastre a chave da Ponte de Dados em Fluxos (Acessos às fontes) para usar a blocklist.');
            // Blocklist por operação (02/12/2026): só sai o que bloqueia a operação desta lista.
            if (args.checkBlocklist) {
                args.blocklistOperacao = blocklistBq.operacaoValida(args.blocklistOperacao || 'c6', { permitirTodas: false });
                log(`Blocklist da operação: ${blocklistBq.OPERACOES.find(item => item.id === args.blocklistOperacao).name} (mais os bloqueios de todas as operações).`);
            }
            const operationBlock = args.removeOperationBlock ? blocklistBq.operationBlock(args.operationBlockId) : null;
            if (args.removeOperationBlock && !operationBlock) throw new Error('Escolha a operação da block de números ruins.');
            if (operationBlock && !state.bqReceitaService?.configured?.()) throw new Error('Cadastre a chave da Ponte de Dados em Fluxos (Acessos às fontes) para usar a block de números ruins.');
            const cleaningDate = new Intl.DateTimeFormat('pt-BR', {
                timeZone: 'America/Sao_Paulo'
            }).format(new Date());
            const findCnaes = (documents, onProgress) => state.receitaCnaeService.lookupCnaes(documents, { onProgress });
            let operationBlockPhones = null;
            if (operationBlock) {
                log(`Block de números ruins: carregando ${operationBlock.name} (lista ${operationBlock.id} da Fastway) no BigQuery...`);
                operationBlockPhones = await blocklistBq.loadOperationBlock(state.bqReceitaService.client(), operationBlock.id);
                log(`✅ Block de números ruins carregada: ${operationBlock.name} · ${operationBlockPhones.size.toLocaleString('pt-BR')} telefones vigentes. Sai só o número; a linha fica se tiver outro telefone.`);
            }
            const cleaningOptions = { ...args, cleaningDate, keepCnaes, findCnaes, operationBlockPhones, blocklistBq: args.checkBlocklist ? state.bqReceitaService.client() : null };
            const crossList = createCrossListContext();
            log('Cruzamento do lote ativo: mantém a primeira ocorrência de CNPJ/telefone. Ajuste de fones obrigatório.');
            logSystemAction(state.currentUser.username, 'Limpeza Local', `Iniciou limpeza de ${args.cleanFiles.length} arquivos.`);
            const rootSet = new Set();
            if (args.isAutoRoot && rootSource === 'bq') {
                if (!state.bqRootService) throw new Error('O acesso ao BigQuery está indisponível. Reabra o aplicativo.');
                rootController = new AbortController();
                event.sender.once?.('destroyed', cancelRoot);
                log(`Auto Raiz BigQuery: carregando histórico de ${operation.name} (pipeline ${operation.pipelines.join(', ')})...`);
                const root = await state.bqRootService.loadRoot([...operation.pipelines], {
                    signal: rootController.signal,
                    onProgress: ({ documents }) => log(`Raiz BQ: ${Number(documents).toLocaleString('pt-BR')} documentos carregados.`),
                });
                if (rootController.signal.aborted || state.currentUser?.username !== owner || !isAdmin()) throw new Error('Carregamento da raiz cancelado. A sessão mudou ou a janela foi fechada.');
                if (!Array.isArray(root?.documents) || !root.documents.length) throw new Error('A raiz BQ não retornou documentos utilizáveis. A limpeza foi interrompida.');
                root.documents.forEach(document => rootSet.add(document));
                log(`✅ Raiz BQ carregada: ${operation.name} · ${rootSet.size.toLocaleString('pt-BR')} CNPJs · histórico disponível do pipeline.`);
            } else if (args.isAutoRoot) {
                log("Auto Raiz ATIVADO. Carregando lista raiz do Banco de Dados...");
                const result = await queryWithRetry('SELECT cnpj FROM raiz_cnpjs', [], 3, log);
                result.rows.forEach(row => rootSet.add(row.cnpj));
                log(`✅ Raiz do BD carregada. Total de CNPJs na raiz: ${rootSet.size}.`);
            } else if (args.rootFile) {
                if (!fs.existsSync(args.rootFile)) { return log(`❌ Arquivo raiz não encontrado: ${args.rootFile}`); }
                const wbRoot = await readSpreadsheet(args.rootFile);
                const sheetRoot = wbRoot.Sheets[wbRoot.SheetNames[0]];
                const dataRoot = XLSX.utils.sheet_to_json(sheetRoot, { header: 1 });

                let rootIdx = -1;
                if (dataRoot.length > 0) {
                    const headerRoot = dataRoot[0];
                    rootIdx = headerRoot.findIndex(h => {
                        const val = String(h || '').trim().toLowerCase();
                        return val === 'cpf' || val === 'cnpj';
                    });
                }

                if (rootIdx === -1) {
                    return log(`❌ Arquivo raiz inválido: coluna 'cpf' ou 'cnpj' não encontrada em ${path.basename(args.rootFile)}.`);
                }
                log(`✅ Coluna raiz detectada: "${dataRoot[0][rootIdx]}" (índice ${rootIdx})`);

                const rowsRoot = dataRoot.map(r => r[rootIdx]).filter(v => v).map(v => String(v).trim().replace(/\D/g, "")).filter(v => v);
                rowsRoot.forEach(item => rootSet.add(item));
                log(`Lista raiz do arquivo carregada com ${rootSet.size} valores.`);
            } else {
                log("⚠️ Nenhuma lista raiz (arquivo ou Auto Raiz) foi fornecida. A verificação PROCV será ignorada.");
            }

            if (args.checkBlocklist) log(`Opção "Verificar Blocklist" está ATIVADA (consulta via BD).`);
            if(args.checkNumerosInvalidos) log(`Opção "Verificar Números Inválidos" está ATIVADA (consulta via BD).`)
            if (args.fillLivre5) log(`Opção "Preencher Livre5" está ATIVADA. Data da limpeza: ${cleaningDate}.`);
            if (args.removeLandlines) log("Opção \"Remover Fones Fixos\" está ATIVADA.");
            log('CSV adicional: salvo ao lado de cada lista limpa.');
            log(`FILTRO DE CNAE PROIBIDO: ATIVADO (Padrão).`);
            if (args.machineCnaes) log(`Opção "CNAEs de máquina" está ATIVADA: ${MACHINE_CNAES.length} CNAEs salvos.`);
            if (args.keepCnaesText != null) log('Opção "Manter só estes CNAEs" está ATIVADA.');
            if (keepCnaes) log(`Filtro de CNAEs: ${keepCnaes.size} CNAE(s) na lista, conferidos pelo CNPJ no banco da Receita.`);
            if (ignoredCnaes.length) log(`⚠️ CNAEs proibidos ignorados: ${ignoredCnaes.join(', ')}. Essas empresas saem da lista.`);

            const fileEvent = { sender: { send } };
            let removedOutsideCnaesTotal = 0;
            for (let i = 0; i < args.cleanFiles.length; i++) {
                const file = args.cleanFiles[i];
                log(`\nPROCESSANDO ${i + 1}/${args.cleanFiles.length}: ${path.basename(file.path)}`);
                const { processed, logs: fileLogs, removedOutsideCnaes = 0 } = await processFile(file, rootSet, cleaningOptions, fileEvent, crossList);
                fileLogs.forEach(log);
                removedOutsideCnaesTotal += removedOutsideCnaes;
                if (processed) {
                    processados++;
                } else {
                    pulados++;
                }
            }
            success = processados > 0 && pulados === 0;
            log(`\n${success ? '✅ Processo concluído para todos os arquivos.' : 'Limpeza finalizada com avisos.'} Processados: ${processados} | Pulados: ${pulados}.`);
            if (keepCnaes) log(`Fora da lista de CNAEs no lote: ${removedOutsideCnaesTotal.toLocaleString('pt-BR')} linhas.`);
        } catch (err) {
            log(`❌ Erro inesperado no processo de limpeza: ${err.message}`);
            console.error(err);
        } finally {
            event.sender.removeListener?.('destroyed', cancelRoot);
            rootController = null;
            cleaningSender = null;
            send('cleaning-finished', { success, processados, pulados });
        }
    });

    ipcMain.on("feed-root-database", async (event, filePaths) => {
        if (!isAdmin() || !state.pool) { event.sender.send("log", "❌ Acesso negado ou conexão com BD inativa."); event.sender.send("root-feed-finished"); return; }
        const log = (msg) => event.sender.send("log", msg);
        log(`--- Iniciando Alimentação da Base Raiz ---`);
        logSystemAction(state.currentUser.username, 'Alimentar Raiz', `Iniciou alimentação com ${filePaths.length} arquivos.`);

        const BATCH_SIZE = 5000;
        let totalNewCnpjsAdded = 0;

        const processChunk = async (cnpjChunk, sourceFile, batchId) => {
            if (cnpjChunk.length === 0) return;
            try {
                const query = `
                    INSERT INTO raiz_cnpjs (cnpj, fonte, lote_id)
                    SELECT d.cnpj, $2, $3 FROM unnest($1::text[]) AS d(cnpj)
                    ON CONFLICT (cnpj) DO NOTHING;
                `;
                const result = await state.pool.query(query, [cnpjChunk, sourceFile, batchId]);
                const newCount = result.rowCount;
                if (newCount > 0) {
                    log(`✅ ${newCount} CNPJs novos salvos na coleção Raiz com sucesso.`);
                    totalNewCnpjsAdded += newCount;
                }
            } catch (e) {
                log(`❌ Erro ao salvar lote na coleção Raiz: ${e.message}`);
            }
        };

        for (const filePath of filePaths) {
            const fileName = path.basename(filePath);
            log(`\nIniciando processamento do arquivo: ${fileName}`);
            try {
                const workbook = new ExcelJS.Workbook();
                await workbook.xlsx.readFile(filePath);
                const worksheet = workbook.worksheets[0];
                if (!worksheet || worksheet.rowCount <= 1) { log(`⚠️ Arquivo ${fileName} está vazio ou não possui dados. Pulando.`); continue; }
                let cnpjColIdx = -1;
                worksheet.getRow(1).eachCell((cell, colNumber) => {
                    const header = String(cell.value || "").trim().toLowerCase();
                    if (header === 'cpf' || header === 'cnpj') cnpjColIdx = colNumber;
                });
                if (cnpjColIdx === -1) { log(`❌ ERRO: Coluna 'cpf' ou 'cnpj' não encontrada em ${fileName}. Pulando.`); continue; }

                let cnpjsFromFile = new Set();
                const batchId = `raiz-feed-${Date.now()}`;

                for (let i = 2; i <= worksheet.rowCount; i++) {
                    const row = worksheet.getRow(i);
                    const cellValue = row.getCell(cnpjColIdx).value;
                    const cnpj = cellValue ? String(cellValue).replace(/\D/g, "").trim() : null;
                    if (cnpj && (cnpj.length === 11 || cnpj.length === 14)) cnpjsFromFile.add(cnpj);

                    if (cnpjsFromFile.size >= BATCH_SIZE) {
                        await processChunk(Array.from(cnpjsFromFile), fileName, batchId);
                        cnpjsFromFile.clear();
                    }
                }
                if (cnpjsFromFile.size > 0) {
                    await processChunk(Array.from(cnpjsFromFile), fileName, batchId);
                    cnpjsFromFile.clear();
                }
                log(`\n✅ Finalizado o processamento do arquivo ${fileName}.`);
            } catch (err) {
                log(`❌ Erro catastrófico ao processar o arquivo ${fileName}: ${err.message}`);
            }
        }
        log(`\n--- Alimentação da Base Raiz Concluída ---`);
        log(`Total de CNPJs novos adicionados à Raiz: ${totalNewCnpjsAdded}`);
        event.sender.send("root-feed-finished");
    });
}

module.exports = { register, processFile, parseKeepCnaes, isCleaning: () => Boolean(cleaningSender) };
