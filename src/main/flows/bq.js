'use strict';
// Normalização de documento da raiz. O acesso ao BigQuery saiu do app na 1.8.34: tudo passa
// pela Ponte de Dados do hub (flows/ponte.js).
const { cnpjText, cnpjCheckDigits } = require('../documentos');
function restoreCnpj(value) {
    const text = cnpjText(value);
    if (text && /[A-Z]/.test(text)) return cnpjCheckDigits(text) ? text : '';
    if (typeof value === 'string' && /[A-Z]/i.test(value)) return '';
    const digits = String(value || '').replace(/\D/g, '');
    if (/^\d{14}$/.test(digits) && !/^(\d)\1+$/.test(digits)) return digits;
    if (!/^\d{12,13}$/.test(digits)) return '';
    const padded = digits.padStart(14, '0');
    if (/^(\d)\1+$/.test(padded)) return '';
    const check = size => {
        let sum = 0, weight = size - 7;
        for (let i = 0; i < size; i++) { sum += Number(padded[i]) * weight--; if (weight < 2) weight = 9; }
        const remainder = sum % 11; return remainder < 2 ? 0 : 11 - remainder;
    };
    return check(12) === Number(padded[12]) && check(13) === Number(padded[13]) ? padded : '';
}
module.exports = { restoreCnpj };
