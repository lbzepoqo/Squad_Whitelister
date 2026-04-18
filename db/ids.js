const crypto = require('crypto');

function newId() {
    return crypto.randomBytes(12).toString('hex');
}

function isValidId(id) {
    return typeof id === 'string' && /^[a-f0-9]{24}$/.test(id);
}

module.exports = { newId, isValidId };
