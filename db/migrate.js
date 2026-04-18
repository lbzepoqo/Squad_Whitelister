'use strict';

const { MongoClient } = require('mongodb');
const { newId } = require('./ids');
const fs = require('fs');

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function resolveMongoUrl(config) {
    if (process.env.MONGODB_CONNECTION_STRING) return { url: process.env.MONGODB_CONNECTION_STRING, dbName: null };
    const mongoConfig = config.database.mongo;
    let url;
    if (mongoConfig.host && mongoConfig.host.includes('://')) {
        url = mongoConfig.host;
    } else {
        url = `mongodb://${mongoConfig.host}:${mongoConfig.port}`;
    }
    return { url, dbName: mongoConfig.database || null };
}

function resolveSqlitePath(config) {
    return (config.database && config.database.sqlite && config.database.sqlite.path)
        ? config.database.sqlite.path
        : './data/squad.db';
}

function toId(value) {
    if (value == null) return null;
    if (typeof value === 'string') return value;
    if (typeof value.toHexString === 'function') return value.toHexString();
    return value.toString();
}

function toMs(value) {
    if (value == null) return null;
    if (value instanceof Date) return value.getTime();
    if (typeof value === 'number') return value;
    return null;
}

function toBool(value) {
    if (value == null) return 0;
    return value ? 1 : 0;
}

function toJson(value) {
    if (value == null) return null;
    if (typeof value === 'string') return value;
    return JSON.stringify(value);
}

// ---------------------------------------------------------------------------
// Per-collection converters  (MongoDB doc → SQLite row object)
// ---------------------------------------------------------------------------

const CONVERTERS = {
    users(doc) {
        return {
            id: toId(doc._id),
            username: doc.username ?? null,
            username_lower: doc.username_lower ?? null,
            password: doc.password ?? null,
            access_level: doc.access_level ?? 100,
            clan_code: doc.clan_code ?? null,
            discord_username: doc.discord_username ?? null,
            registration_date: toMs(doc.registration_date) ?? Date.now(),
        };
    },

    players(doc) {
        return {
            id: toId(doc._id),
            steamid64: doc.steamid64 ?? null,
            eosID: doc.eosID ?? null,
            username: doc.username ?? null,
            discord_user_id: doc.discord_user_id ?? null,
            discord_username: doc.discord_username ?? null,
            discord_roles_ids: toJson(doc.discord_roles_ids ?? []),
            seeding_points: doc.seeding_points ?? 0,
            latest_seeding_activity: toMs(doc.latest_seeding_activity),
        };
    },

    clans(doc) {
        return {
            id: toId(doc._id),
            clan_code: doc.clan_code ?? null,
            full_name: doc.full_name ?? null,
            full_name_lower: doc.full_name_lower ?? null,
            tag: doc.tag ?? null,
            description: doc.description ?? null,
            discord_server_id: doc.discord_server_id ?? null,
            confirmation_ovrd: toBool(doc.confirmation_ovrd),
            player_limit: doc.player_limit ?? '',
            admins: toJson(doc.admins ?? []),
            available_groups: toJson(doc.available_groups ?? []),
        };
    },

    groups(doc) {
        return {
            id: toId(doc._id),
            group_name: doc.group_name ?? null,
            group_permissions: toJson(doc.group_permissions ?? []),
            require_appr: toBool(doc.require_appr),
            discord_roles: toJson(doc.discord_roles ?? []),
        };
    },

    lists(doc) {
        return {
            id: toId(doc._id),
            title: doc.title ?? null,
            output_path: doc.output_path ?? null,
            hidden_managers: toBool(doc.hidden_managers),
            require_appr: toBool(doc.require_appr),
            discord_roles: toJson(doc.discord_roles ?? []),
        };
    },

    whitelists(doc) {
        return {
            id: toId(doc._id),
            id_clan: toId(doc.id_clan),
            id_list: toId(doc.id_list),
            id_group: doc.id_group != null ? toId(doc.id_group) : null,
            username: doc.username ?? null,
            username_l: doc.username_l ?? null,
            steamid64: doc.steamid64 ?? null,
            eosID: doc.eosID ?? null,
            discord_username: doc.discord_username ?? null,
            approved: toBool(doc.approved),
            expiration: toMs(doc.expiration),
            inserted_by: doc.inserted_by != null ? toId(doc.inserted_by) : null,
            insertedViaApiKey: toBool(doc.insertedViaApiKey),
            insert_date: toMs(doc.insert_date),
        };
    },

    sessions(doc) {
        return {
            id: toId(doc._id),
            token: doc.token ?? null,
            id_user: toId(doc.id_user),
            ip: doc.ip ?? null,
            login_date: toMs(doc.login_date) ?? Date.now(),
            session_expiration: toMs(doc.session_expiration) ?? Date.now(),
        };
    },

    keys(doc) {
        return {
            id: toId(doc._id),
            name: doc.name ?? null,
            token: doc.token ?? null,
            access_level: doc.access_level ?? 100,
            inserted_by: doc.inserted_by != null ? toId(doc.inserted_by) : null,
            steamid64: doc.steamid64 ?? null,
        };
    },

    configs(doc) {
        return {
            id: toId(doc._id),
            category: doc.category ?? null,
            config: toJson(doc.config ?? {}),
        };
    },

    ip_blacklist(doc) {
        return {
            id: toId(doc._id),
            ip: doc.ip ?? null,
            reason: doc.reason ?? null,
            date: toMs(doc.date),
            strike_count: doc.strike_count ?? 1,
        };
    },

    app_metadata(doc) {
        return {
            id: toId(doc._id),
            key: doc.key ?? null,
            value: doc.value ?? null,
            updated_at: toMs(doc.updated_at),
        };
    },
};

const COLLECTIONS = [
    'users',
    'players',
    'clans',
    'groups',
    'lists',
    'whitelists',
    'sessions',
    'keys',
    'configs',
    'ip_blacklist',
    'app_metadata',
];

// ---------------------------------------------------------------------------
// Bulk insert helpers
// ---------------------------------------------------------------------------

function buildInsert(tableName, row) {
    const columns = Object.keys(row);
    const placeholders = columns.map(() => '?').join(', ');
    const sql = `INSERT OR IGNORE INTO ${tableName} (${columns.join(', ')}) VALUES (${placeholders})`;
    const values = Object.values(row);
    return { sql, values };
}

async function migrateCollection(mongoDb, sqliteDb, collectionName, converter) {
    const collection = mongoDb.collection(collectionName);
    const cursor = collection.find({}).batchSize(500);

    let batch = [];
    let totalInserted = 0;
    let insertStmt = null;
    let currentSql = null;

    const flushBatch = () => {
        if (batch.length === 0) return;

        sqliteDb.transaction(() => {
            for (const row of batch) {
                const { sql, values } = buildInsert(collectionName, row);
                // prepare once per unique sql shape (all rows from same collection share it)
                if (sql !== currentSql) {
                    insertStmt = sqliteDb.prepare(sql);
                    currentSql = sql;
                }
                insertStmt.run(values);
            }
        })();

        totalInserted += batch.length;
        batch = [];
    };

    while (await cursor.hasNext()) {
        const doc = await cursor.next();
        let row;
        try {
            row = converter(doc);
        } catch (conversionError) {
            console.warn(`[migrate] Skipping malformed doc in ${collectionName} (id=${doc._id}):`, conversionError.message);
            continue;
        }

        // Skip rows missing required non-nullable fields that have no useful default
        if (row.id == null) {
            console.warn(`[migrate] Skipping doc in ${collectionName} — could not resolve _id`);
            continue;
        }

        batch.push(row);
        if (batch.length >= 1000) flushBatch();
    }

    flushBatch();
    await cursor.close();

    console.log(`[migrate] ${collectionName}: ${totalInserted} rows`);
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

async function shouldMigrate(sqliteDriver, config) {
    // 1. Mongo config must exist
    if (!config.database || !config.database.mongo) return false;
    const hasMongo = !!(process.env.MONGODB_CONNECTION_STRING || config.database.mongo.host);
    if (!hasMongo) return false;

    // 2. Migration marker must not exist
    try {
        const marker = await sqliteDriver.getConfigByCategory('_migration_done');
        if (marker) return false;
    } catch (_) {
        // If the method doesn't exist yet or table is not ready, fall through
    }

    // 3. SQLite must be empty (no users at all)
    try {
        const users = await sqliteDriver.getAllUsers();
        if (Array.isArray(users) && users.length > 0) return false;
    } catch (_) {
        // Can't confirm empty — proceed cautiously and let run() handle it
    }

    return true;
}

async function run(config) {
    const sqlitePath = resolveSqlitePath(config);
    const Database = require('better-sqlite3');
    const sqliteDb = new Database(sqlitePath);

    sqliteDb.pragma('journal_mode = WAL');
    sqliteDb.pragma('foreign_keys = OFF');

    const { url, dbName } = resolveMongoUrl(config);
    let mongoClient = null;

    try {
        console.log('[migrate] Connecting to MongoDB...');
        mongoClient = await MongoClient.connect(url, { serverSelectionTimeoutMS: 10000 });

        const mongoDb = dbName ? mongoClient.db(dbName) : mongoClient.db();
        console.log('[migrate] Connected. Starting migration...');

        for (const collectionName of COLLECTIONS) {
            const converter = CONVERTERS[collectionName];
            // profiles_linking doesn't exist in old MongoDB installs — skip silently
            if (!converter) continue;

            try {
                await migrateCollection(mongoDb, sqliteDb, collectionName, converter);
            } catch (collectionError) {
                // If the collection doesn't exist in Mongo, skip it
                if (collectionError.message && collectionError.message.includes('ns does not exist')) {
                    console.log(`[migrate] ${collectionName}: collection not found in MongoDB, skipping`);
                } else {
                    throw collectionError;
                }
            }
        }

        // Write migration marker
        sqliteDb.pragma('foreign_keys = ON');
        sqliteDb.prepare(
            `INSERT OR IGNORE INTO configs (id, category, config) VALUES (?, '_migration_done', '{}')`
        ).run(newId());

        console.log('[migrate] Migration complete.');
    } catch (err) {
        console.error('[migrate] Migration failed:', err.message);
        sqliteDb.close();
        try { fs.unlinkSync(sqlitePath); } catch (_) {}
        throw err;
    } finally {
        if (mongoClient) {
            try { await mongoClient.close(); } catch (_) {}
        }
    }

    // Close the raw better-sqlite3 handle we opened here.
    // The shared SQLite driver (opened separately by db/index.js) stays open.
    sqliteDb.close();
}

module.exports = { shouldMigrate, run };
