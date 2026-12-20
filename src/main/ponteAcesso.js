'use strict';
/**
 * Chave da Ponte de Dados deste computador. Fica cifrada pela proteção do Windows (safeStorage/DPAPI):
 * só abre na mesma conta do Windows. Ao salvar, apaga a credencial do Google que as versões até a
 * 1.8.33 guardavam em private/flow-bq-access.json.
 */
const fs = require('node:fs');
const path = require('node:path');
const KEY = 'ponte_dados_chave';
const ANTIGAS = ['flow_bq_key_file', 'flow_bq_auto_login'];

function createPonteAcesso({ store, safeStorage, privateDirectory }) {
    const canSave = () => { try { return safeStorage.isEncryptionAvailable(); } catch { return false; } };

    function token() {
        const saved = store.get(KEY);
        if (typeof saved !== 'string' || !saved || !canSave()) return null;
        try { return safeStorage.decryptString(Buffer.from(saved, 'base64')) || null; } catch { return null; }
    }

    function validate(value) {
        const text = typeof value === 'string' ? value.trim() : '';
        if (!/^mbf_[A-Za-z0-9_-]{20,200}$/.test(text)) throw Object.assign(new Error('Cole a chave da Ponte de Dados inteira. Ela começa com mbf_.'), { code: 'FLOW_VALIDATION' });
        return text;
    }

    function save(value) {
        const text = validate(value);
        if (!canSave()) throw Object.assign(new Error('A proteção do Windows não está disponível para salvar a chave.'), { code: 'FLOW_VALIDATION' });
        store.set(KEY, safeStorage.encryptString(text).toString('base64'));
        // Só o arquivo que o próprio aplicativo criou; uma credencial apontada em outra pasta não é nossa.
        if (privateDirectory) fs.rmSync(path.join(privateDirectory, 'flow-bq-access.json'), { force: true });
        for (const name of ANTIGAS) store.delete?.(name);
    }

    return { token, validate, save, configured: () => Boolean(token()) };
}

module.exports = { createPonteAcesso };
