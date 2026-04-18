let driver = null;

function resolveDriverName(config) {
    if (config.database && config.database.driver) return config.database.driver;
    return 'sqlite';
}

async function init(config) {
    const driverName = resolveDriverName(config);

    if (driverName === 'mongodb') {
        driver = require('./mongo');
    } else {
        driver = require('./sqlite');
    }

    await driver.connect(config);

    if (driverName === 'sqlite') {
        const migrate = require('./migrate');
        const needsMigration = await migrate.shouldMigrate(driver, config);
        if (needsMigration) {
            console.log('[db] Auto-migrating MongoDB → SQLite. Set database.driver="mongodb" to keep using MongoDB.');
            await migrate.run(config);
        }
    }

    return driver;
}

module.exports = new Proxy({ init }, {
    get(target, prop) {
        if (prop in target) return target[prop];
        if (!driver) throw new Error('Database not initialized — call db.init(config) first');
        const value = driver[prop];
        if (typeof value === 'function') return value.bind(driver);
        return value;
    }
});
