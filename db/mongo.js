'use strict';

const { MongoClient, ObjectID } = require('mongodb');
const { EJSON } = require('bson');
const fs = require('fs');
const path = require('path');
const { createGzip, createGunzip } = require('zlib');
const { pipeline } = require('stream/promises');
const { Transform } = require('stream');
const readline = require('readline');

let db = null;
let client = null;

function toObjId(id) {
    try { return ObjectID(id); } catch (e) { return null; }
}

function normalizeDoc(doc) {
    if (!doc) return null;
    const out = { ...doc };
    if (out._id) { out._id = out._id.toString(); out.id = out._id; }
    return out;
}

function normalizeDocs(docs) {
    return docs.map(normalizeDoc);
}

// ─── Connection ──────────────────────────────────────────────────────────────

async function connect(config) {
    let url, dbName;
    if (process.env.MONGODB_CONNECTION_STRING) {
        url = process.env.MONGODB_CONNECTION_STRING;
    } else {
        const m = config.database.mongo;
        url = m.host.includes('://') ? m.host : `mongodb://${m.host}:${m.port}`;
        dbName = m.database;
    }
    client = await MongoClient.connect(url);
    db = dbName ? client.db(dbName) : client.db();
}

// ─── Users ───────────────────────────────────────────────────────────────────

async function getUserByUsernameLower(usernameLower) {
    const doc = await db.collection('users').findOne({ username_lower: usernameLower });
    return normalizeDoc(doc);
}

async function createUser(data) {
    const result = await db.collection('users').insertOne(data);
    return normalizeDoc({ ...data, _id: result.insertedId });
}

async function getUsersByClanCode(clanCode) {
    const docs = await db.collection('users').find({ clan_code: clanCode }, { projection: { password: 0 } }).toArray();
    return normalizeDocs(docs);
}

async function getUserById(id) {
    const doc = await db.collection('users').findOne({ _id: toObjId(id) });
    return normalizeDoc(doc);
}

async function deleteUsersWithInvalidClan(validClanCodes, cutoffDate) {
    return db.collection('users').deleteMany({
        clan_code: { $nin: validClanCodes },
        access_level: { $ne: 0 },
        registration_date: { $gte: cutoffDate }
    });
}

async function updateUserPassword(userId, oldHash, newHash) {
    return db.collection('users').updateOne(
        { _id: toObjId(userId), password: oldHash },
        { $set: { password: newHash } }
    );
}

async function getUserByLogin(usernameLower, passwordHash) {
    const doc = await db.collection('users').findOne({
        $or: [{ username_lower: usernameLower }, { username: usernameLower }],
        password: passwordHash
    });
    return normalizeDoc(doc);
}

async function getRootUser() {
    const doc = await db.collection('users').findOne({ access_level: 0 });
    return normalizeDoc(doc);
}

async function upsertDemoAdmin(passwordHash, accessLevel) {
    return db.collection('users').updateOne(
        { username: 'demoadmin' },
        { $set: { password: passwordHash, access_level: accessLevel } },
        { upsert: true }
    );
}

async function getAllUsers() {
    const rows = await db.collection('users').find({}, { projection: { password: 0 } }).toArray();
    return normalizeDocs(rows);
}

async function getAllUsersWithClanData() {
    const pipeline = [
        {
            $lookup: {
                from: 'clans',
                localField: 'clan_code',
                foreignField: 'clan_code',
                as: 'clan_data'
            }
        },
        { $sort: { username: 1 } },
        { $project: { password: 0 } }
    ];
    const docs = await db.collection('users').aggregate(pipeline).toArray();
    return normalizeDocs(docs);
}

async function deleteUser(userId) {
    return db.collection('users').deleteOne({ _id: toObjId(userId), access_level: { $gt: 1 } });
}

async function updateUserAccessLevel(userId, level) {
    return db.collection('users').updateOne(
        { _id: toObjId(userId), access_level: { $gt: 1 } },
        { $set: { access_level: level } }
    );
}

async function getUserForSession(sessionUserId) {
    const doc = await db.collection('users').findOne(
        { _id: toObjId(sessionUserId) },
        { projection: { password: 0 } }
    );
    return normalizeDoc(doc);
}

// ─── Players ─────────────────────────────────────────────────────────────────

async function getPlayerByEosOrSteam(eosID, steamid64) {
    const conditions = [];
    if (eosID) conditions.push({ eosID });
    if (steamid64) conditions.push({ steamid64 });
    if (!conditions.length) return null;
    const doc = await db.collection('players').findOne({ $or: conditions });
    return normalizeDoc(doc);
}

async function getSeedingPlayersWithPoints() {
    const docs = await db.collection('players').find({
        seeding_points: { $gte: 1 },
        username: { $ne: null }
    }).toArray();
    return normalizeDocs(docs);
}

async function getPlayerBySteamId(steamid64) {
    const doc = await db.collection('players').findOne({ steamid64 });
    return normalizeDoc(doc);
}

async function getPlayerByEosId(eosID) {
    const doc = await db.collection('players').findOne({ eosID });
    return normalizeDoc(doc);
}

async function getPlayerByDiscordId(discordUserId) {
    const doc = await db.collection('players').findOne({ discord_user_id: discordUserId });
    return normalizeDoc(doc);
}

async function updateSeedingPointsForSteamIds(steamIDs, mode, points) {
    return db.collection('players').updateMany(
        { steamid64: { $in: steamIDs } },
        { [mode]: { seeding_points: points } }
    );
}

async function getPlayersWithDiscordLink() {
    const docs = await db.collection('players').find({ discord_user_id: { $exists: true } }).toArray();
    return normalizeDocs(docs);
}

async function upsertDiscordPlayer(discordUserId, discordUsername, rolesIds) {
    return db.collection('players').updateOne(
        { discord_user_id: discordUserId },
        { $set: { discord_user_id: discordUserId, discord_username: discordUsername, discord_roles_ids: rolesIds } },
        { upsert: true }
    );
}

async function clearDiscordPlayerRoles(discordUserId) {
    return db.collection('players').updateOne(
        { discord_user_id: discordUserId },
        { $set: { discord_roles_ids: [] } }
    );
}

async function getTopSeeders(skip, limit) {
    const docs = await db.collection('players')
        .find({ seeding_points: { $gte: 1 } })
        .sort({ seeding_points: -1 })
        .skip(skip)
        .limit(limit)
        .toArray();
    return normalizeDocs(docs);
}

async function getPlayerSeedingPoints(steamid64) {
    const doc = await db.collection('players').findOne(
        { steamid64 },
        { projection: { _id: 0, seeding_points: 1 } }
    );
    return doc;
}

async function upsertPlayerFromGameData(steamid64, data) {
    return db.collection('players').updateOne(
        { steamid64 },
        { $set: data },
        { upsert: true }
    );
}

async function getPlayerBySteamIdFull(steamid64) {
    const doc = await db.collection('players').findOne({ steamid64 });
    return normalizeDoc(doc);
}

async function deleteOrphanPlayer(steamid64) {
    return db.collection('players').deleteOne({
        steamid64,
        discord_user_id: { $exists: false }
    });
}

async function upsertSeedingTick(steamid64, username, timestamp) {
    const result = await db.collection('players').findOneAndUpdate(
        { steamid64 },
        {
            $set: { steamid64, username, latest_seeding_activity: timestamp },
            $inc: { seeding_points: 1 }
        },
        { upsert: true, returnDocument: 'after' }
    );
    return normalizeDoc(result.value || result);
}

async function getPlayerById(id) {
    const doc = await db.collection('players').findOne({ _id: toObjId(id) });
    return normalizeDoc(doc);
}

async function updatePlayerById(id, data) {
    return db.collection('players').updateOne({ _id: toObjId(id) }, { $set: data });
}

async function deletePlayerById(id) {
    return db.collection('players').deleteOne({ _id: toObjId(id) });
}

async function deletePlayersWithoutSteam() {
    return db.collection('players').deleteMany({
        discord_user_id: { $exists: true },
        steamid64: { $exists: false }
    });
}

async function deductSeedingPoints(exemptSteamIds, deductAmount) {
    return db.collection('players').updateMany(
        { steamid64: { $nin: exemptSteamIds } },
        [{ $set: { seeding_points: { $max: [0, { $subtract: ['$seeding_points', deductAmount] }] } } }]
    );
}

async function getAllPlayersForSeedingCheck() {
    const docs = await db.collection('players').find({}).toArray();
    return normalizeDocs(docs);
}

// ─── Whitelists ───────────────────────────────────────────────────────────────

async function getWhitelistOutputForList(listId, clanIds) {
    const pipeline = [
        {
            $match: {
                approved: true,
                id_clan: { $in: clanIds.map(id => toObjId(id)) },
                id_list: toObjId(listId)
            }
        },
        {
            $lookup: {
                from: 'players',
                let: { steamid64: '$steamid64' },
                pipeline: [
                    {
                        $match: {
                            $expr: { $eq: ['$steamid64', '$$steamid64'] },
                            discord_user_id: { $exists: true }
                        }
                    }
                ],
                as: 'serverPlayerData'
            }
        },
        { $sort: { id_clan: 1, id_group: 1, username_l: 1 } }
    ];
    const docs = await db.collection('whitelists').aggregate(pipeline).toArray();
    return normalizeDocs(docs);
}

async function getAllWhitelistsForList(listId, clanId) {
    const matchFilter = { id_list: toObjId(listId) };
    if (clanId) matchFilter.id_clan = toObjId(clanId);
    const pipeline = [
        { $match: matchFilter },
        {
            $lookup: {
                from: 'groups',
                localField: 'id_group',
                foreignField: '_id',
                as: 'group_full_data'
            }
        },
        {
            $lookup: {
                from: 'users',
                localField: 'inserted_by',
                foreignField: '_id',
                as: 'inserted_by'
            }
        },
        {
            $lookup: {
                from: 'players',
                localField: 'steamid64',
                foreignField: 'steamid64',
                as: 'serverData'
            }
        },
        { $sort: { id_clan: 1, approved: -1, id_group: 1, username: 1 } }
    ];
    const docs = await db.collection('whitelists').aggregate(pipeline).toArray();
    return normalizeDocs(docs);
}

async function getWhitelistsForPendingApproval(listId, clanId) {
    const pipeline = [
        {
            $lookup: {
                from: 'whitelists',
                let: { id_list: '$_id' },
                pipeline: [
                    {
                        $match: {
                            $expr: { $eq: ['$id_list', '$$id_list'] },
                            approved: false,
                            id_clan: toObjId(clanId)
                        }
                    },
                    {
                        $lookup: {
                            from: 'groups',
                            localField: 'id_group',
                            foreignField: '_id',
                            as: 'group_full_data'
                        }
                    },
                    {
                        $lookup: {
                            from: 'users',
                            localField: 'inserted_by',
                            foreignField: '_id',
                            as: 'inserted_by'
                        }
                    },
                    { $sort: { id_clan: 1, approved: -1, id_group: 1, username: 1 } }
                ],
                as: 'wl_data'
            }
        },
        { $match: { wl_data: { $exists: true, $ne: [] } } }
    ];
    if (listId) {
        pipeline.unshift({ $match: { _id: toObjId(listId) } });
    }
    const docs = await db.collection('lists').aggregate(pipeline).toArray();
    return normalizeDocs(docs);
}

async function addWhitelistEntry(data) {
    const insertData = { ...data };
    if (insertData.id_clan) insertData.id_clan = toObjId(insertData.id_clan);
    if (insertData.id_list) insertData.id_list = toObjId(insertData.id_list);
    if (insertData.id_group) insertData.id_group = toObjId(insertData.id_group);
    const result = await db.collection('whitelists').insertOne(insertData);
    return normalizeDoc({ ...insertData, _id: result.insertedId });
}

async function removeWhitelistEntry(id) {
    return db.collection('whitelists').deleteOne({ _id: toObjId(id) });
}

async function clearClanWhitelist(clanId, listId) {
    return db.collection('whitelists').deleteMany({
        id_clan: toObjId(clanId),
        id_list: toObjId(listId)
    });
}

async function deleteWhitelistsByGroup(groupId) {
    return db.collection('whitelists').deleteMany({ id_group: toObjId(groupId) });
}

async function deleteWhitelistsByList(listId) {
    return db.collection('whitelists').deleteMany({ id_list: toObjId(listId) });
}

async function updateWhitelistEosIds(steamid64, eosID) {
    return db.collection('whitelists').updateMany(
        { steamid64, eosID: { $exists: false } },
        { $set: { eosID } }
    );
}

async function setListIdOnOrphanWhitelists(listId) {
    return db.collection('whitelists').updateMany(
        { id_list: { $exists: false } },
        { $set: { id_list: toObjId(listId) } }
    );
}

async function sanitizeInvalidWhitelistPlayerIds() {
    const injectionPattern = /Group=|Admin=/i;
    const invalidIdFilter = {
        $or: [
            { steamid64: { $exists: true, $nin: [null, ''], $not: { $regex: /^\d{17}$/ } } },
            { eosID: { $exists: true, $nin: [null, ''], $not: { $regex: /^[a-f\d]{32}$/ } } }
        ]
    };
    const injectionFilter = {
        $or: [
            { username: { $regex: injectionPattern } },
            { steamid64: { $regex: injectionPattern } },
            { eosID: { $regex: injectionPattern } },
            { discord_username: { $regex: injectionPattern } }
        ]
    };
    const wlResult = await db.collection('whitelists').deleteMany({ $or: [invalidIdFilter, injectionFilter] });
    if (wlResult.deletedCount > 0)
        console.log(`Sanitized ${wlResult.deletedCount} whitelist(s) with invalid player IDs or injected names`);
    return wlResult;
}

async function approveWhitelistEntry(id) {
    return db.collection('whitelists').updateOne(
        { _id: toObjId(id) },
        { $set: { approved: true } }
    );
}

async function getWhitelistsBySteamId(steamid64) {
    const docs = await db.collection('whitelists').find({ steamid64 }).toArray();
    return normalizeDocs(docs);
}

async function removeExpiredWhitelistEntries() {
    return db.collection('whitelists').deleteMany({ expiration: { $lte: new Date() } });
}

// ─── Clans ────────────────────────────────────────────────────────────────────

async function getClanCodes() {
    return db.collection('clans').distinct('clan_code');
}

async function getClansFiltered(filter) {
    const docs = await db.collection('clans').find(filter).sort({ full_name: 1 }).toArray();
    return normalizeDocs(docs);
}

async function getClansWithPlayerCount(filter) {
    const pipeline = [
        { $match: filter },
        {
            $lookup: {
                from: 'whitelists',
                localField: '_id',
                foreignField: 'id_clan',
                as: 'clan_whitelist'
            }
        },
        { $addFields: { player_count: { $size: '$clan_whitelist' } } },
        { $project: { clan_whitelist: 0 } },
        { $sort: { full_name: 1 } }
    ];
    const docs = await db.collection('clans').aggregate(pipeline).toArray();
    return normalizeDocs(docs);
}

async function getClanWithPlayerCount(clanId) {
    const pipeline = [
        { $match: { _id: toObjId(clanId) } },
        {
            $lookup: {
                from: 'whitelists',
                localField: '_id',
                foreignField: 'id_clan',
                as: 'clan_whitelist'
            }
        },
        { $addFields: { player_count: { $size: '$clan_whitelist' } } },
        { $project: { clan_whitelist: 0 } }
    ];
    const docs = await db.collection('clans').aggregate(pipeline).toArray();
    return normalizeDoc(docs[0] || null);
}

async function getClansWithPendingApprovals(filter) {
    const pipeline = [
        { $match: filter },
        {
            $lookup: {
                from: 'whitelists',
                let: { id_clan: '$_id' },
                pipeline: [
                    {
                        $match: {
                            $expr: { $eq: ['$id_clan', '$$id_clan'] },
                            approved: false
                        }
                    }
                ],
                as: 'whitelists'
            }
        },
        { $sort: { whitelists_data: -1 } },
        { $match: { whitelists: { $exists: true, $ne: [] } } }
    ];
    const docs = await db.collection('clans').aggregate(pipeline).toArray();
    return normalizeDocs(docs);
}

async function checkClanAdminAuth(clanCode, userId, accessLevel) {
    const filter = accessLevel >= 100 ? { clan_code: clanCode, admins: userId } : {};
    const doc = await db.collection('clans').findOne(filter);
    return normalizeDoc(doc);
}

async function getClanById(id) {
    const doc = await db.collection('clans').findOne({ _id: toObjId(id) });
    return normalizeDoc(doc);
}

async function deleteClan(id) {
    return db.collection('clans').deleteOne({ _id: toObjId(id) });
}

async function updateClan(id, data) {
    return db.collection('clans').updateOne({ _id: toObjId(id) }, { $set: data });
}

async function updateClanAdmins(id, adminsList) {
    return db.collection('clans').updateOne({ _id: toObjId(id) }, { $set: { admins: adminsList } });
}

async function getClanByFullNameLower(fullNameLower) {
    const doc = await db.collection('clans').findOne({ full_name_lower: fullNameLower });
    return normalizeDoc(doc);
}

async function getClanByClanCode(clanCode) {
    const doc = await db.collection('clans').findOne({ clan_code: clanCode });
    return normalizeDoc(doc);
}

async function createClan(data) {
    const result = await db.collection('clans').insertOne(data);
    return normalizeDoc({ ...data, _id: result.insertedId });
}

async function getClanByCode(clanCode) {
    const doc = await db.collection('clans').findOne({ clan_code: clanCode });
    return normalizeDoc(doc);
}

// ─── Groups ───────────────────────────────────────────────────────────────────

async function getAllGroups() {
    const docs = await db.collection('groups').find({}).sort({ group_name: 1 }).toArray();
    return normalizeDocs(docs);
}

async function getGroupById(id) {
    const doc = await db.collection('groups').findOne({ _id: toObjId(id) });
    return normalizeDoc(doc);
}

async function createGroup(data) {
    const result = await db.collection('groups').insertOne(data);
    return normalizeDoc({ ...data, _id: result.insertedId });
}

async function updateGroup(id, data) {
    return db.collection('groups').updateOne({ _id: toObjId(id) }, { $set: data });
}

async function deleteGroup(id) {
    return db.collection('groups').deleteOne({ _id: toObjId(id) });
}

async function getGroupsFiltered(filter) {
    const docs = await db.collection('groups').find(filter).sort({ group_name: 1 }).toArray();
    return normalizeDocs(docs);
}

async function getGroupWithOnlyReservePermission() {
    const doc = await db.collection('groups').findOne({
        group_permissions: { $size: 1, $all: ['reserve'] }
    });
    return normalizeDoc(doc);
}

// ─── Lists ────────────────────────────────────────────────────────────────────

async function getListByOutputPath(outputPath) {
    const doc = await db.collection('lists').findOne({ output_path: outputPath });
    return normalizeDoc(doc);
}

async function getListsFiltered(filter) {
    const docs = await db.collection('lists').find(filter).toArray();
    return normalizeDocs(docs);
}

async function createList(data) {
    const result = await db.collection('lists').insertOne(data);
    return normalizeDoc({ ...data, _id: result.insertedId });
}

async function deleteList(id) {
    return db.collection('lists').deleteOne({ _id: toObjId(id) });
}

async function updateList(id, data) {
    return db.collection('lists').updateOne({ _id: toObjId(id) }, { $set: data });
}

async function getListById(id) {
    const doc = await db.collection('lists').findOne({ _id: toObjId(id) });
    return normalizeDoc(doc);
}

async function getAllLists() {
    const docs = await db.collection('lists').find({}).toArray();
    return normalizeDocs(docs);
}

async function getListsWithPendingApprovals(clanId) {
    const pipeline = [
        {
            $lookup: {
                from: 'whitelists',
                let: { id_list: '$_id' },
                pipeline: [
                    {
                        $match: {
                            $expr: { $eq: ['$id_list', '$$id_list'] },
                            approved: false,
                            id_clan: toObjId(clanId)
                        }
                    },
                    {
                        $lookup: {
                            from: 'groups',
                            localField: 'id_group',
                            foreignField: '_id',
                            as: 'group_full_data'
                        }
                    },
                    {
                        $lookup: {
                            from: 'users',
                            localField: 'inserted_by',
                            foreignField: '_id',
                            as: 'inserted_by'
                        }
                    },
                    { $sort: { id_clan: 1, approved: -1, id_group: 1, username: 1 } }
                ],
                as: 'wl_data'
            }
        },
        { $match: { wl_data: { $exists: true, $ne: [] } } }
    ];
    const docs = await db.collection('lists').aggregate(pipeline).toArray();
    return normalizeDocs(docs);
}

async function getListsCount() {
    return db.collection('lists').countDocuments({});
}

async function createMainList(data) {
    const result = await db.collection('lists').insertOne(data);
    return normalizeDoc({ ...data, _id: result.insertedId });
}

async function repairListFormat(keysAndDefaults) {
    for (const [key, defaultVal] of keysAndDefaults) {
        await db.collection('lists').updateMany(
            { [key]: { $exists: false } },
            { $set: { [key]: defaultVal } }
        );
    }
}

// ─── Sessions ─────────────────────────────────────────────────────────────────

async function getSessionByToken(tokenHash) {
    const doc = await db.collection('sessions').findOne({ token: tokenHash }, { projection: { _id: 0 } });
    return doc;
}

async function createSession(data) {
    const result = await db.collection('sessions').insertOne(data);
    return normalizeDoc({ ...data, _id: result.insertedId });
}

async function countConcurrentSessions(ip, excludeUserId, expirationAfter) {
    return db.collection('sessions').countDocuments({
        ip,
        id_user: { $ne: toObjId(excludeUserId) },
        session_expiration: { $gt: expirationAfter }
    });
}

async function deleteSessionsByIp(ip) {
    return db.collection('sessions').deleteMany({ ip });
}

async function deleteSessionByToken(token) {
    return db.collection('sessions').deleteOne({ token });
}

async function deleteAllSessions() {
    return db.collection('sessions').deleteMany({});
}

// ─── Keys ─────────────────────────────────────────────────────────────────────

const KEY_LOOKUP_PIPELINE = [
    {
        $lookup: {
            from: 'users',
            localField: 'inserted_by',
            foreignField: '_id',
            as: 'inserted_by'
        }
    },
    {
        $lookup: {
            from: 'players',
            localField: 'steamid64',
            foreignField: 'steamid64',
            as: 'serverData'
        }
    },
    { $sort: { access_level: -1 } },
    { $project: { token: 0 } }
];

async function getKeyWithDetails(id) {
    const pipeline = [{ $match: { _id: toObjId(id) } }, ...KEY_LOOKUP_PIPELINE];
    const docs = await db.collection('keys').aggregate(pipeline).toArray();
    return normalizeDoc(docs[0] || null);
}

async function getAllKeysWithDetails() {
    const docs = await db.collection('keys').aggregate(KEY_LOOKUP_PIPELINE).toArray();
    return normalizeDocs(docs);
}

async function getKeyByName(name) {
    const doc = await db.collection('keys').findOne({ name });
    return normalizeDoc(doc);
}

async function getKeyByToken(token) {
    const doc = await db.collection('keys').findOne({ token });
    return normalizeDoc(doc);
}

async function createKey(data) {
    const result = await db.collection('keys').insertOne(data);
    return normalizeDoc({ ...data, _id: result.insertedId });
}

async function getKeyById(id) {
    const doc = await db.collection('keys').findOne({ _id: toObjId(id) });
    return normalizeDoc(doc);
}

async function deleteKey(id) {
    return db.collection('keys').deleteOne({ _id: toObjId(id) });
}

async function deleteAllKeys() {
    return db.collection('keys').deleteMany({});
}

// ─── Configs ──────────────────────────────────────────────────────────────────

async function getConfigByCategory(category) {
    const doc = await db.collection('configs').findOne({ category });
    return normalizeDoc(doc);
}

async function upsertConfig(category, configData) {
    return db.collection('configs').updateOne(
        { category },
        { $set: { config: configData } },
        { upsert: true }
    );
}

async function getAllConfigs() {
    const docs = await db.collection('configs').find({
        config: { $exists: true },
        category: { $exists: true }
    }).toArray();
    return normalizeDocs(docs);
}

async function initSeedingTrackerConfig() {
    return db.collection('configs').updateOne(
        { category: 'seeding_tracker' },
        { $set: { config: { tracking_mode: 'incremental' } } },
        { upsert: true }
    );
}

async function initBackupConfig() {
    const existing = await db.collection('configs').findOne({ category: 'backup' });
    if (existing) return;
    return db.collection('configs').updateOne(
        { category: 'backup' },
        {
            $set: {
                config: {
                    auto_backup: {
                        enabled: true,
                        schedule: { value: 1, option: 86400000 },
                        next_backup: new Date().toISOString().split('T')[0],
                        max_retention_count: 10
                    },
                    include_config_file: true
                }
            }
        },
        { upsert: true }
    );
}

async function repairSeedingTrackerConfigFormat(keysAndDefaults) {
    for (const [dotKey, defaultVal] of keysAndDefaults) {
        await db.collection('configs').updateOne(
            { category: 'seeding_tracker', [dotKey]: { $exists: false } },
            { $set: { [dotKey]: defaultVal } }
        );
    }
}

async function resetAllSeedingPoints() {
    return db.collection('players').updateMany({}, { $set: { seeding_points: 0 } });
}

async function updateNextReset(date) {
    return db.collection('configs').updateOne(
        { category: 'seeding_tracker' },
        { $set: { 'config.next_reset': date } },
        { upsert: true }
    );
}

async function updateNextBackup(date) {
    return db.collection('configs').updateOne(
        { category: 'backup' },
        { $set: { 'config.next_backup': date } },
        { upsert: true }
    );
}

async function updateSeedingRewardGroup(groupId) {
    return db.collection('configs').updateOne(
        { category: 'seeding_tracker' },
        { $set: { 'config.reward_group_id': groupId } },
        { upsert: true }
    );
}

// ─── IP Blacklist ─────────────────────────────────────────────────────────────

async function upsertIpBlacklist(ip, reason) {
    return db.collection('ip_blacklist').updateOne(
        { ip },
        { $set: { ip, reason, date: new Date() }, $inc: { strike_count: 1 } },
        { upsert: true }
    );
}

async function getAllBlacklistedIps() {
    const docs = await db.collection('ip_blacklist').find({}).toArray();
    return normalizeDocs(docs);
}

async function clearAllBlacklistedIps() {
    return db.collection('ip_blacklist').deleteMany({});
}

// ─── App Metadata ─────────────────────────────────────────────────────────────

async function getAppVersion() {
    const doc = await db.collection('app_metadata').findOne({ key: 'app_version' });
    return normalizeDoc(doc);
}

async function upsertAppVersion(version) {
    return db.collection('app_metadata').updateOne(
        { key: 'app_version' },
        { $set: { value: version, updated_at: new Date() } },
        { upsert: true }
    );
}

// ─── Profiles Linking ─────────────────────────────────────────────────────────

async function deleteExpiredProfileLinks() {
    return db.collection('profiles_linking').deleteMany({ expires_at: { $lte: new Date() } });
}

async function getProfileLinkByCode(code) {
    const row = await db.collection('profiles_linking').findOne({ code });
    if (!row) return null;
    return { ...row, expiration: row.expiration || row.expires_at };
}

async function createProfileLink(discordUserId, code, expiresAt) {
    await db.collection('profiles_linking').deleteOne({ discordUserId });
    const existing = await db.collection('profiles_linking').findOne({ code });
    if (existing) return null; // code collision
    const doc = { source: 'Discord', discordUserId, code, expiration: expiresAt instanceof Date ? expiresAt : new Date(expiresAt) };
    const result = await db.collection('profiles_linking').insertOne(doc);
    return { ...doc, id: result.insertedId.toString() };
}

async function deleteProfileLinkById(id) {
    const oid = toObjId(id);
    if (oid) await db.collection('profiles_linking').deleteOne({ _id: oid });
}

async function unlinkPlayerDiscord(discordUserId) {
    return db.collection('players').updateOne({ discord_user_id: discordUserId }, { $unset: { discord_user_id: 1, discord_username: 1 } });
}

// ─── Backup ───────────────────────────────────────────────────────────────────

class MongoBackup {
    constructor(dbo, options = {}) {
        this.dbo = dbo;
        this.batchSize = options.batchSize || 1000;
        this.cursorBatchSize = options.cursorBatchSize || 500;
    }

    async backup(outputDir, collections = null) {
        let collectionNames;
        if (collections === null) {
            const colList = await this.dbo.listCollections().toArray();
            collectionNames = colList.map(c => c.name);
        } else {
            collectionNames = collections;
        }

        const metaCollections = [];

        for (const name of collectionNames) {
            const col = this.dbo.collection(name);
            const estimatedCount = await col.estimatedDocumentCount();
            console.log(`Backing up collection: ${name} (~${estimatedCount} docs)`);

            const allIndexes = await col.indexes();
            const indexes = allIndexes.filter(idx => idx.name !== '_id_');

            const filePath = path.join(outputDir, `${name}.ndjson.gz`);
            const fileStream = fs.createWriteStream(filePath);

            const transform = new Transform({
                objectMode: true,
                transform(doc, encoding, callback) {
                    try {
                        const line = EJSON.stringify(doc, { relaxed: false }) + '\n';
                        callback(null, line);
                    } catch (err) {
                        callback(err);
                    }
                }
            });

            const gzipStream = createGzip();
            const pipelinePromise = pipeline(transform, gzipStream, fileStream);

            const cursor = col.find({}, { batchSize: this.cursorBatchSize });
            let docCount = 0;

            for await (const doc of cursor) {
                const canWrite = transform.write(doc);
                docCount++;

                if (docCount % 50000 === 0) {
                    console.log(`  ${name}: ${docCount} docs processed...`);
                }

                if (!canWrite) {
                    await new Promise(resolve => transform.once('drain', resolve));
                }
            }

            transform.end();
            await pipelinePromise;

            console.log(`  ${name}: ${docCount} docs backed up`);
            metaCollections.push({ name, indexes, documentCount: docCount });
        }

        const meta = {
            dbName: this.dbo.databaseName,
            date: new Date().toISOString(),
            collections: metaCollections
        };

        fs.writeFileSync(path.join(outputDir, '_meta.json'), JSON.stringify(meta, null, 2));

        return meta;
    }

    async restore(inputDir, { drop = false } = {}) {
        const metaRaw = fs.readFileSync(path.join(inputDir, '_meta.json'), 'utf-8');
        const meta = JSON.parse(metaRaw);

        const results = {};

        for (const colMeta of meta.collections) {
            const { name, indexes, documentCount } = colMeta;
            console.log(`Restoring collection: ${name} (${documentCount} docs)`);

            const collection = this.dbo.collection(name);

            if (drop) {
                try {
                    await collection.drop();
                } catch (err) {
                    // Silently ignore drop errors (e.g. collection doesn't exist)
                }
            }

            const filePath = path.join(inputDir, `${name}.ndjson.gz`);
            const fileStream = fs.createReadStream(filePath);
            const gunzipStream = createGunzip();
            const rl = readline.createInterface({
                input: fileStream.pipe(gunzipStream),
                crlfDelay: Infinity
            });

            let batch = [];
            let inserted = 0;
            let errors = 0;

            for await (const line of rl) {
                if (!line.trim()) continue;
                const doc = EJSON.parse(line);
                batch.push(doc);

                if (batch.length >= this.batchSize) {
                    try {
                        const result = await collection.insertMany(batch, { ordered: false });
                        inserted += result.insertedCount;
                    } catch (err) {
                        if (err.code === 11000) {
                            inserted += (err.result?.nInserted || err.insertedCount || 0);
                            errors += batch.length - (err.result?.nInserted || err.insertedCount || 0);
                        } else {
                            throw err;
                        }
                    }
                    batch = [];
                }
            }

            // Insert remaining docs
            if (batch.length > 0) {
                try {
                    const result = await collection.insertMany(batch, { ordered: false });
                    inserted += result.insertedCount;
                } catch (err) {
                    if (err.code === 11000) {
                        inserted += (err.result?.nInserted || err.insertedCount || 0);
                        errors += batch.length - (err.result?.nInserted || err.insertedCount || 0);
                    } else {
                        throw err;
                    }
                }
            }

            // Recreate indexes
            for (const idx of indexes) {
                if (idx.name === '_id_') continue;
                const { key, ...options } = idx;
                delete options.v;
                try {
                    await collection.createIndex(key, options);
                } catch (err) {
                    console.error(`  Warning: failed to create index ${idx.name} on ${name}:`, err.message);
                }
            }

            console.log(`  ${name}: ${inserted} inserted, ${errors} errors`);
            results[name] = { inserted, errors };
        }

        return { collections: meta.collections, results };
    }
}

const backup = {
    create: async (backupDir, dbo) => {
        const mb = new MongoBackup(dbo || db);
        return mb.backup(backupDir);
    },
    restore: async (backupDir, dbo) => {
        const mb = new MongoBackup(dbo || db);
        return mb.restore(backupDir);
    },
    list: (backupDir) => {
        if (!fs.existsSync(backupDir)) return [];
        return fs.readdirSync(backupDir)
            .filter(f => f.endsWith('.ndjson.gz'))
            .map(f => path.join(backupDir, f));
    },
    delete: (backupPath) => {
        fs.unlinkSync(backupPath);
    }
};

async function restore(inputDir, options) {
    const mb = new MongoBackup(db);
    return mb.restore(inputDir, options);
}

// ─── Export ───────────────────────────────────────────────────────────────────

module.exports = {
    connect,
    backup,
    restore,

    // Users
    getUserByUsernameLower,
    createUser,
    getUsersByClanCode,
    getUserById,
    deleteUsersWithInvalidClan,
    updateUserPassword,
    getUserByLogin,
    getRootUser,
    upsertDemoAdmin,
    getAllUsers,
    getAllUsersWithClanData,
    deleteUser,
    updateUserAccessLevel,
    getUserForSession,

    // Players
    getPlayerByEosOrSteam,
    getSeedingPlayersWithPoints,
    getPlayerBySteamId,
    getPlayerByEosId,
    getPlayerByDiscordId,
    updateSeedingPointsForSteamIds,
    getPlayersWithDiscordLink,
    upsertDiscordPlayer,
    clearDiscordPlayerRoles,
    getTopSeeders,
    getPlayerSeedingPoints,
    upsertPlayerFromGameData,
    getPlayerBySteamIdFull,
    deleteOrphanPlayer,
    upsertSeedingTick,
    getPlayerById,
    updatePlayerById,
    deletePlayerById,
    deletePlayersWithoutSteam,
    deductSeedingPoints,
    getAllPlayersForSeedingCheck,

    // Whitelists
    getWhitelistOutputForList,
    getAllWhitelistsForList,
    getWhitelistsForPendingApproval,
    addWhitelistEntry,
    removeWhitelistEntry,
    clearClanWhitelist,
    deleteWhitelistsByGroup,
    deleteWhitelistsByList,
    updateWhitelistEosIds,
    setListIdOnOrphanWhitelists,
    sanitizeInvalidWhitelistPlayerIds,
    approveWhitelistEntry,
    getWhitelistsBySteamId,
    removeExpiredWhitelistEntries,

    // Clans
    getClanCodes,
    getClansFiltered,
    getClansWithPlayerCount,
    getClanWithPlayerCount,
    getClansWithPendingApprovals,
    checkClanAdminAuth,
    getClanById,
    deleteClan,
    updateClan,
    updateClanAdmins,
    getClanByFullNameLower,
    getClanByClanCode,
    createClan,
    getClanByCode,

    // Groups
    getAllGroups,
    getGroupById,
    createGroup,
    updateGroup,
    deleteGroup,
    getGroupsFiltered,
    getGroupWithOnlyReservePermission,

    // Lists
    getListByOutputPath,
    getListsFiltered,
    createList,
    deleteList,
    updateList,
    getListById,
    getAllLists,
    getListsWithPendingApprovals,
    getListsCount,
    createMainList,
    repairListFormat,

    // Sessions
    getSessionByToken,
    createSession,
    countConcurrentSessions,
    deleteSessionsByIp,
    deleteSessionByToken,
    deleteAllSessions,

    // Keys
    getKeyWithDetails,
    getAllKeysWithDetails,
    getKeyByName,
    getKeyByToken,
    createKey,
    getKeyById,
    deleteKey,
    deleteAllKeys,

    // Configs
    getConfigByCategory,
    upsertConfig,
    getAllConfigs,
    initSeedingTrackerConfig,
    initBackupConfig,
    repairSeedingTrackerConfigFormat,
    resetAllSeedingPoints,
    updateNextReset,
    updateNextBackup,
    updateSeedingRewardGroup,

    // IP Blacklist
    upsertIpBlacklist,
    getAllBlacklistedIps,
    clearAllBlacklistedIps,

    // App Metadata
    getAppVersion,
    upsertAppVersion,

    // Profiles Linking
    deleteExpiredProfileLinks,
    getProfileLinkByCode,
    createProfileLink,
    deleteProfileLinkById,
    unlinkPlayerDiscord,
};
