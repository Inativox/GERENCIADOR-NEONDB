const { parentPort, workerData } = require('node:worker_threads');
const { createPonteClient } = require('../flows/ponte');
const { annotateFile } = require('../receitaSituacao');
const controller = new AbortController();
parentPort.on('message', message => { if (message?.type === 'cancel') controller.abort(); });
async function run() {
    // Workers cannot share the main-process client; the main process hands over the Ponte key.
    const bq = createPonteClient({ token: workerData.bq?.token || null });
    try {
        const result = await annotateFile({ ...workerData, bq, signal: controller.signal,
            onProgress: counts => parentPort.postMessage({ type: 'progress', counts }), onStage: message => parentPort.postMessage({ type: 'stage', message }) });
        parentPort.postMessage({ type: 'result', result });
    } catch (error) {
        parentPort.postMessage({ type: 'error', message: ['RECEITA_SITUACAO', 'FLOW_VALIDATION'].includes(error.code) ? error.message : 'Não foi possível consultar a lista. Confira o arquivo e o acesso à Ponte de Dados.' });
    } finally { parentPort.close(); }
}
void run();
