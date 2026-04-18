const Database = require('better-sqlite3');
const fs = require('fs');
const path = require('path');
const { newId } = require('./ids');

let db = null;
let resolvedDbPath = null;

// ---------------------------------------------------------------------------
// Row transformation helpers
// ---------------------------------------------------------------------------

function addId(row) {
    if (!row) return null;
    row._id = row.id;
    return row;
}

function outUser(row) {
    if (!row) return null;
    row._id = row.id;
    if (row.registration_date != null) row.registration_date = new Date(row.registration_date);
    return row;
}

function outPlayer(row) {
    if (!row) return null;
    row._id = row.id;
    row.discord_roles_ids = JSON.parse(row.discord_roles_ids || '[]');
    if (row.latest_seeding_activity != null) row.latest_seeding_activity = new Date(row.latest_seeding_activity);
    return row;
}

function outClan(row) {
    if (!row) return null;
    row._id = row.id;
    row.admins = JSON.parse(row.admins || '[]');
    row.available_groups = JSON.parse(row.available_groups || '[]');
    row.confirmation_ovrd = row.confirmation_ovrd === 1 || row.confirmation_ovrd === true;
    return row;
}

function outGroup(row) {
    if (!row) return null;
    row._id = row.id;
    row.group_permissions = JSON.parse(row.group_permissions || '[]');
    row.discord_roles = JSON.parse(row.discord_roles || '[]');
    row.require_appr = row.require_appr === 1 || row.require_appr === true;
    return row;
}

function outList(row) {
    if (!row) return null;
    row._id = row.id;
    row.discord_roles = JSON.parse(row.discord_roles || '[]');
    row.hidden_managers = row.hidden_managers === 1 || row.hidden_managers === true;
    row.require_appr = row.require_appr === 1 || row.require_appr === true;
    return row;
}

function outWhitelist(row) {
    if (!row) return null;
    row._id = row.id;
    row.approved = row.approved === 1 || row.approved === true;
    row.insertedViaApiKey = row.insertedViaApiKey === 1 || row.insertedViaApiKey === true;
    row.expiration = row.expiration != null ? new Date(row.expiration) : null;
    if (row.insert_date != null) row.insert_date = new Date(row.insert_date);
    return row;
}

function outSession(row) {
    if (!row) return null;
    row._id = row.id;
    if (row.login_date != null) row.login_date = new Date(row.login_date);
    if (row.session_expiration != null) row.session_expiration = new Date(row.session_expiration);
    return row;
}

function outConfig(row) {
    if (!row) return null;
    row._id = row.id;
    row.config = JSON.parse(row.config || '{}');
    return row;
}

function outKey(row) {
    if (!row) return null;
    row._id = row.id;
    return row;
}

function outIpBlacklist(row) {
    if (!row) return null;
    row._id = row.id;
    if (row.date != null) row.date = new Date(row.date);
    return row;
}

function outAppMetadata(row) {
    if (!row) return null;
    row._id = row.id;
    if (row.updated_at != null) row.updated_at = new Date(row.updated_at);
    return row;
}

// ---------------------------------------------------------------------------
// Dynamic SET builder for updates
// ---------------------------------------------------------------------------

function buildSet(data) {
    const keys = Object.keys(data);
    const setClauses = keys.map(k => `${k} = ?`).join(', ');
    const values = keys.map(k => data[k]);
    return { setClauses, values };
}

// ---------------------------------------------------------------------------
// connect / close
// ---------------------------------------------------------------------------

async function connect(config) {
    const dbPath = (config.database && config.database.sqlite && config.database.sqlite.path)
        ? config.database.sqlite.path
        : './data/squad.db';

    resolvedDbPath = path.resolve(dbPath);
    const dir = path.dirname(resolvedDbPath);
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });

    db = new Database(resolvedDbPath);
    db.pragma('journal_mode = WAL');
    db.pragma('foreign_keys = ON');

    const schemaPath = path.join(__dirname, 'schema.sql');
    const schema = fs.readFileSync(schemaPath, 'utf8');
    db.exec(schema);

    // Prepare hot-path statements
    prepareStatements();
}

async function close() {
    if (db) db.close();
}

// ---------------------------------------------------------------------------
// Prepared statements (hot paths)
// ---------------------------------------------------------------------------

let stmtGetSessionByToken;
let stmtSeedingTick;

function prepareStatements() {
    stmtGetSessionByToken = db.prepare(`SELECT * FROM sessions WHERE token = ?`);

    stmtSeedingTick = db.prepare(`
        UPDATE players SET
            username = ?,
            latest_seeding_activity = ?,
            seeding_points = seeding_points + 1
        WHERE steamid64 = ?
    `);
}

// ---------------------------------------------------------------------------
// USERS
// ---------------------------------------------------------------------------

async function getUserByUsernameLower(usernameLower) {
    const row = db.prepare(`SELECT * FROM users WHERE username_lower = ?`).get(usernameLower);
    return outUser(row);
}

async function createUser(data) {
    const id = newId();
    const registrationDate = data.registration_date instanceof Date
        ? data.registration_date.getTime()
        : (data.registration_date || Date.now());

    db.prepare(`
        INSERT INTO users (id, username, username_lower, password, access_level, clan_code, discord_username, registration_date)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
        id,
        data.username,
        data.username_lower,
        data.password,
        data.access_level != null ? data.access_level : 100,
        data.clan_code || null,
        data.discord_username || null,
        registrationDate
    );

    const row = db.prepare(`SELECT * FROM users WHERE id = ?`).get(id);
    return outUser(row);
}

async function getUsersByClanCode(clanCode) {
    const rows = db.prepare(
        `SELECT id, username, username_lower, access_level, clan_code, discord_username, registration_date FROM users WHERE clan_code = ?`
    ).all(clanCode);
    return rows.map(outUser);
}

async function getUserById(id) {
    const row = db.prepare(`SELECT * FROM users WHERE id = ?`).get(id);
    return outUser(row);
}

async function deleteUsersWithInvalidClan(validClanCodes, cutoffDate) {
    if (!validClanCodes || validClanCodes.length === 0) return;
    const cutoffMs = cutoffDate instanceof Date ? cutoffDate.getTime() : cutoffDate;
    const placeholders = validClanCodes.map(() => '?').join(', ');
    db.prepare(`
        DELETE FROM users
        WHERE clan_code NOT IN (${placeholders})
          AND access_level != 0
          AND registration_date >= ?
    `).run(...validClanCodes, cutoffMs);
}

async function updateUserPassword(userId, oldPasswordHash, newPasswordHash) {
    db.prepare(`
        UPDATE users SET password = ? WHERE id = ? AND password = ?
    `).run(newPasswordHash, userId, oldPasswordHash);
}

async function getUserByLogin(usernameLower, passwordHash) {
    const row = db.prepare(`
        SELECT * FROM users WHERE username_lower = ? AND password = ?
    `).get(usernameLower, passwordHash);
    return outUser(row);
}

async function getRootUser() {
    const row = db.prepare(`SELECT * FROM users WHERE access_level = 0 LIMIT 1`).get();
    return outUser(row);
}

async function upsertDemoAdmin(passwordHash, accessLevel) {
    const existingId = newId();
    const now = Date.now();
    db.prepare(`
        INSERT INTO users (id, username, username_lower, password, access_level, clan_code, discord_username, registration_date)
        VALUES (?, 'demoadmin', 'demoadmin', ?, ?, NULL, NULL, ?)
        ON CONFLICT(username_lower) DO UPDATE SET password = excluded.password, access_level = excluded.access_level
    `).run(existingId, passwordHash, accessLevel, now);
}

async function getAllUsersWithClanData() {
    const rows = db.prepare(`
        SELECT u.id, u.username, u.username_lower, u.access_level, u.clan_code, u.discord_username, u.registration_date,
               c.full_name as clan_full_name, c.tag as clan_tag
        FROM users u
        LEFT JOIN clans c ON c.clan_code = u.clan_code
        ORDER BY u.username ASC
    `).all();
    return rows.map(outUser);
}

async function deleteUser(userId) {
    db.prepare(`DELETE FROM users WHERE id = ? AND access_level > 1`).run(userId);
}

async function updateUserAccessLevel(userId, newAccessLevel) {
    db.prepare(`UPDATE users SET access_level = ? WHERE id = ? AND access_level > 1`).run(newAccessLevel, userId);
}

async function getUserForSession(sessionUserId) {
    const row = db.prepare(
        `SELECT id, username, username_lower, access_level, clan_code, discord_username, registration_date FROM users WHERE id = ?`
    ).get(sessionUserId);
    return outUser(row);
}

// ---------------------------------------------------------------------------
// PLAYERS
// ---------------------------------------------------------------------------

async function getPlayerByEosOrSteam(eosID, steamid64) {
    const row = db.prepare(`SELECT * FROM players WHERE eosID = ? OR steamid64 = ? LIMIT 1`).get(eosID, steamid64);
    return outPlayer(row);
}

async function getSeedingPlayersWithPoints() {
    const rows = db.prepare(`SELECT * FROM players WHERE seeding_points >= 1 AND username IS NOT NULL`).all();
    return rows.map(outPlayer);
}

async function getPlayerBySteamId(steamid64) {
    const row = db.prepare(`SELECT * FROM players WHERE steamid64 = ?`).get(steamid64);
    return outPlayer(row);
}

async function getPlayerByEosId(eosID) {
    const row = db.prepare(`SELECT * FROM players WHERE eosID = ?`).get(eosID);
    return outPlayer(row);
}

async function getPlayerByDiscordId(discordUserId) {
    const row = db.prepare(`SELECT * FROM players WHERE discord_user_id = ?`).get(discordUserId);
    return outPlayer(row);
}

async function updateSeedingPointsForSteamIds(steamIDs, mode, points) {
    if (!steamIDs || steamIDs.length === 0) return;
    const placeholders = steamIDs.map(() => '?').join(', ');
    if (mode === '$set') {
        db.prepare(`UPDATE players SET seeding_points = ? WHERE steamid64 IN (${placeholders})`).run(points, ...steamIDs);
    } else if (mode === '$inc') {
        db.prepare(`UPDATE players SET seeding_points = seeding_points + ? WHERE steamid64 IN (${placeholders})`).run(points, ...steamIDs);
    }
}

async function getPlayersWithDiscordLink() {
    const rows = db.prepare(`SELECT * FROM players WHERE discord_user_id IS NOT NULL`).all();
    return rows.map(outPlayer);
}

async function upsertDiscordPlayer(discordUserId, discordUsername, rolesIds) {
    const rolesJson = JSON.stringify(rolesIds || []);
    const existing = db.prepare(`SELECT id FROM players WHERE discord_user_id = ?`).get(discordUserId);
    if (existing) {
        db.prepare(`
            UPDATE players SET discord_username = ?, discord_roles_ids = ?
            WHERE discord_user_id = ?
        `).run(discordUsername, rolesJson, discordUserId);
    } else {
        const id = newId();
        db.prepare(`
            INSERT OR IGNORE INTO players (id, discord_user_id, discord_username, discord_roles_ids)
            VALUES (?, ?, ?, ?)
        `).run(id, discordUserId, discordUsername, rolesJson);
    }
    const row = db.prepare(`SELECT * FROM players WHERE discord_user_id = ?`).get(discordUserId);
    return outPlayer(row);
}

async function clearDiscordPlayerRoles(discordUserId) {
    db.prepare(`UPDATE players SET discord_roles_ids = '[]' WHERE discord_user_id = ?`).run(discordUserId);
}

async function getTopSeeders(skip, limit) {
    const rows = db.prepare(`
        SELECT * FROM players WHERE seeding_points >= 1
        ORDER BY seeding_points DESC
        LIMIT ? OFFSET ?
    `).all(limit, skip);
    return rows.map(outPlayer);
}

async function getPlayerSeedingPoints(steamid64) {
    const row = db.prepare(`SELECT id, seeding_points FROM players WHERE steamid64 = ?`).get(steamid64);
    if (!row) return null;
    return addId(row);
}

async function upsertPlayerFromGameData(steamid64, data) {
    const existing = db.prepare(`SELECT id FROM players WHERE steamid64 = ?`).get(steamid64);
    if (!existing) {
        const id = newId();
        db.prepare(`
            INSERT OR IGNORE INTO players (id, steamid64, eosID, username, latest_seeding_activity)
            VALUES (?, ?, ?, ?, ?)
        `).run(
            id,
            steamid64,
            data.eosID || null,
            data.username || null,
            data.latest_seeding_activity instanceof Date
                ? data.latest_seeding_activity.getTime()
                : (data.latest_seeding_activity || null)
        );
    } else {
        const updateData = {};
        if (data.username != null) updateData.username = data.username;
        if (data.eosID != null) updateData.eosID = data.eosID;
        if (data.latest_seeding_activity != null) {
            updateData.latest_seeding_activity = data.latest_seeding_activity instanceof Date
                ? data.latest_seeding_activity.getTime()
                : data.latest_seeding_activity;
        }
        if (Object.keys(updateData).length > 0) {
            const { setClauses, values } = buildSet(updateData);
            db.prepare(`UPDATE players SET ${setClauses} WHERE steamid64 = ?`).run(...values, steamid64);
        }
    }
    const row = db.prepare(`SELECT * FROM players WHERE steamid64 = ?`).get(steamid64);
    return outPlayer(row);
}

async function getPlayerBySteamIdFull(steamid64) {
    const row = db.prepare(`SELECT * FROM players WHERE steamid64 = ?`).get(steamid64);
    return outPlayer(row);
}

async function deleteOrphanPlayer(steamid64) {
    db.prepare(`DELETE FROM players WHERE steamid64 = ? AND discord_user_id IS NULL`).run(steamid64);
}

async function upsertSeedingTick(steamid64, username, timestamp) {
    const timestampMs = timestamp instanceof Date ? timestamp.getTime() : (timestamp || Date.now());

    const tickTransaction = db.transaction(() => {
        const existing = db.prepare(`SELECT id FROM players WHERE steamid64 = ?`).get(steamid64);
        if (!existing) {
            const id = newId();
            db.prepare(`
                INSERT OR IGNORE INTO players (id, steamid64, username, latest_seeding_activity, seeding_points)
                VALUES (?, ?, ?, ?, 1)
            `).run(id, steamid64, username, timestampMs);
        } else {
            stmtSeedingTick.run(username, timestampMs, steamid64);
        }
        return db.prepare(`SELECT * FROM players WHERE steamid64 = ?`).get(steamid64);
    });

    const row = tickTransaction();
    return outPlayer(row);
}

async function getPlayerById(id) {
    const row = db.prepare(`SELECT * FROM players WHERE id = ?`).get(id);
    return outPlayer(row);
}

async function updatePlayerById(id, data) {
    const updateData = { ...data };
    if (updateData.discord_roles_ids && Array.isArray(updateData.discord_roles_ids)) {
        updateData.discord_roles_ids = JSON.stringify(updateData.discord_roles_ids);
    }
    if (updateData.latest_seeding_activity instanceof Date) {
        updateData.latest_seeding_activity = updateData.latest_seeding_activity.getTime();
    }
    const { setClauses, values } = buildSet(updateData);
    db.prepare(`UPDATE players SET ${setClauses} WHERE id = ?`).run(...values, id);
    const row = db.prepare(`SELECT * FROM players WHERE id = ?`).get(id);
    return outPlayer(row);
}

async function deletePlayerById(id) {
    db.prepare(`DELETE FROM players WHERE id = ?`).run(id);
}

async function deletePlayersWithoutSteam() {
    db.prepare(`DELETE FROM players WHERE discord_user_id IS NOT NULL AND steamid64 IS NULL`).run();
}

async function deductSeedingPoints(exemptSteamIds, minPoints) {
    if (!exemptSteamIds || exemptSteamIds.length === 0) {
        db.prepare(`UPDATE players SET seeding_points = MAX(0, seeding_points - ?)`).run(minPoints);
    } else {
        const placeholders = exemptSteamIds.map(() => '?').join(', ');
        db.prepare(`
            UPDATE players SET seeding_points = MAX(0, seeding_points - ?)
            WHERE steamid64 NOT IN (${placeholders})
        `).run(minPoints, ...exemptSteamIds);
    }
}

async function getAllPlayersForSeedingCheck() {
    const rows = db.prepare(`SELECT * FROM players`).all();
    return rows.map(outPlayer);
}

// ---------------------------------------------------------------------------
// WHITELISTS
// ---------------------------------------------------------------------------

async function getWhitelistOutputForList(listId, clanIds) {
    if (!clanIds || clanIds.length === 0) return [];
    const placeholders = clanIds.map(() => '?').join(', ');
    const rows = db.prepare(`
        SELECT w.*,
               p.discord_user_id as _p_discord_user_id,
               p.discord_username as _p_discord_username
        FROM whitelists w
        LEFT JOIN players p ON p.steamid64 = w.steamid64 AND p.discord_user_id IS NOT NULL
        WHERE w.approved = 1
          AND w.id_list = ?
          AND w.id_clan IN (${placeholders})
        ORDER BY w.id_clan ASC, w.id_group ASC, w.username_l ASC
    `).all(listId, ...clanIds);

    return rows.map(row => {
        const playerDiscordUserId = row._p_discord_user_id;
        const playerDiscordUsername = row._p_discord_username;
        delete row._p_discord_user_id;
        delete row._p_discord_username;

        const transformed = outWhitelist(row);
        transformed.serverPlayerData = playerDiscordUserId
            ? [{ discord_user_id: playerDiscordUserId, discord_username: playerDiscordUsername }]
            : [];
        return transformed;
    });
}

async function getAllWhitelistsForList(listId, clanId) {
    const rows = db.prepare(`
        SELECT w.*,
            json_object('id', g.id, 'group_name', g.group_name, 'group_permissions', g.group_permissions, 'discord_roles', g.discord_roles, 'require_appr', g.require_appr) as group_full_data_raw,
            json_object('id', u.id, 'username', u.username) as inserted_by_raw,
            json_object('steamid64', p.steamid64, 'username', p.username, 'seeding_points', p.seeding_points) as serverData_raw
        FROM whitelists w
        LEFT JOIN groups g ON g.id = w.id_group
        LEFT JOIN users u ON u.id = w.inserted_by
        LEFT JOIN players p ON p.steamid64 = w.steamid64
        WHERE w.id_list = ? AND (? IS NULL OR w.id_clan = ?)
        ORDER BY w.id_clan ASC, w.approved DESC, w.id_group ASC, w.username ASC
    `).all(listId, clanId || null, clanId || null);

    return rows.map(row => {
        const groupRaw = row.group_full_data_raw;
        const insertedByRaw = row.inserted_by_raw;
        const serverDataRaw = row.serverData_raw;
        delete row.group_full_data_raw;
        delete row.inserted_by_raw;
        delete row.serverData_raw;

        const transformed = outWhitelist(row);

        try {
            const groupParsed = JSON.parse(groupRaw);
            if (groupParsed && groupParsed.id) {
                groupParsed.group_permissions = JSON.parse(groupParsed.group_permissions || '[]');
                groupParsed.discord_roles = JSON.parse(groupParsed.discord_roles || '[]');
                groupParsed.require_appr = groupParsed.require_appr === 1;
                transformed.group_full_data = [groupParsed];
            } else {
                transformed.group_full_data = [];
            }
        } catch (e) {
            transformed.group_full_data = [];
        }

        try {
            const userParsed = JSON.parse(insertedByRaw);
            transformed.inserted_by = (userParsed && userParsed.id) ? [userParsed] : [];
        } catch (e) {
            transformed.inserted_by = [];
        }

        try {
            const playerParsed = JSON.parse(serverDataRaw);
            transformed.serverData = (playerParsed && playerParsed.steamid64) ? [playerParsed] : [];
        } catch (e) {
            transformed.serverData = [];
        }

        return transformed;
    });
}

async function getWhitelistsForPendingApproval(listId, clanId) {
    const rows = db.prepare(`
        SELECT w.*,
            json_object('id', g.id, 'group_name', g.group_name, 'group_permissions', g.group_permissions, 'discord_roles', g.discord_roles, 'require_appr', g.require_appr) as group_full_data_raw,
            json_object('id', u.id, 'username', u.username) as inserted_by_raw,
            json_object('steamid64', p.steamid64, 'username', p.username, 'seeding_points', p.seeding_points) as serverData_raw
        FROM whitelists w
        LEFT JOIN groups g ON g.id = w.id_group
        LEFT JOIN users u ON u.id = w.inserted_by
        LEFT JOIN players p ON p.steamid64 = w.steamid64
        WHERE w.approved = 0 AND w.id_list = ? AND w.id_clan = ?
        ORDER BY w.id_clan ASC, w.id_group ASC, w.username ASC
    `).all(listId, clanId);

    return rows.map(row => {
        const groupRaw = row.group_full_data_raw;
        const insertedByRaw = row.inserted_by_raw;
        const serverDataRaw = row.serverData_raw;
        delete row.group_full_data_raw;
        delete row.inserted_by_raw;
        delete row.serverData_raw;

        const transformed = outWhitelist(row);

        try {
            const groupParsed = JSON.parse(groupRaw);
            if (groupParsed && groupParsed.id) {
                groupParsed.group_permissions = JSON.parse(groupParsed.group_permissions || '[]');
                groupParsed.discord_roles = JSON.parse(groupParsed.discord_roles || '[]');
                groupParsed.require_appr = groupParsed.require_appr === 1;
                transformed.group_full_data = [groupParsed];
            } else {
                transformed.group_full_data = [];
            }
        } catch (e) {
            transformed.group_full_data = [];
        }

        try {
            const userParsed = JSON.parse(insertedByRaw);
            transformed.inserted_by = (userParsed && userParsed.id) ? [userParsed] : [];
        } catch (e) {
            transformed.inserted_by = [];
        }

        try {
            const playerParsed = JSON.parse(serverDataRaw);
            transformed.serverData = (playerParsed && playerParsed.steamid64) ? [playerParsed] : [];
        } catch (e) {
            transformed.serverData = [];
        }

        return transformed;
    });
}

async function addWhitelistEntry(data) {
    const id = newId();
    const expirationMs = data.expiration instanceof Date
        ? data.expiration.getTime()
        : (data.expiration || null);
    const insertDateMs = data.insert_date instanceof Date
        ? data.insert_date.getTime()
        : (data.insert_date || Date.now());

    db.prepare(`
        INSERT INTO whitelists
            (id, id_clan, id_list, id_group, username, username_l, steamid64, eosID, discord_username, approved, expiration, inserted_by, insertedViaApiKey, insert_date)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
        id,
        data.id_clan,
        data.id_list,
        data.id_group || null,
        data.username,
        data.username_l || null,
        data.steamid64 || null,
        data.eosID || null,
        data.discord_username || null,
        data.approved ? 1 : 0,
        expirationMs,
        data.inserted_by || null,
        data.insertedViaApiKey ? 1 : 0,
        insertDateMs
    );

    const row = db.prepare(`SELECT * FROM whitelists WHERE id = ?`).get(id);
    return outWhitelist(row);
}

async function removeWhitelistEntry(id) {
    db.prepare(`DELETE FROM whitelists WHERE id = ?`).run(id);
}

async function clearClanWhitelist(clanId, listId) {
    db.prepare(`DELETE FROM whitelists WHERE id_clan = ? AND id_list = ?`).run(clanId, listId);
}

async function deleteWhitelistsByGroup(groupId) {
    db.prepare(`DELETE FROM whitelists WHERE id_group = ?`).run(groupId);
}

async function deleteWhitelistsByList(listId) {
    db.prepare(`DELETE FROM whitelists WHERE id_list = ?`).run(listId);
}

async function updateWhitelistEosIds(steamid64, eosID) {
    db.prepare(`UPDATE whitelists SET eosID = ? WHERE steamid64 = ? AND (eosID IS NULL OR eosID = '')`).run(eosID, steamid64);
}

async function setListIdOnOrphanWhitelists(listId) {
    db.prepare(`UPDATE whitelists SET id_list = ? WHERE id_list IS NULL`).run(listId);
}

async function sanitizeInvalidWhitelistPlayerIds() {
    // Delete rows where both steamid64 and eosID are null or empty
    db.prepare(`
        DELETE FROM whitelists
        WHERE (steamid64 IS NULL OR steamid64 = '')
          AND (eosID IS NULL OR eosID = '')
    `).run();

    // Delete rows where steamid64 or eosID contain injection-like characters
    // (match MongoDB behavior: delete rows with regex injection patterns like $, {, })
    db.prepare(`
        DELETE FROM whitelists
        WHERE steamid64 LIKE '%$%' OR steamid64 LIKE '%{%' OR steamid64 LIKE '%}%'
           OR eosID LIKE '%$%' OR eosID LIKE '%{%' OR eosID LIKE '%}%'
    `).run();
}

async function approveWhitelistEntry(id) {
    db.prepare(`UPDATE whitelists SET approved = 1 WHERE id = ?`).run(id);
}

async function getWhitelistsBySteamId(steamid64) {
    const rows = db.prepare(`SELECT * FROM whitelists WHERE steamid64 = ?`).all(steamid64);
    return rows.map(outWhitelist);
}

async function removeExpiredWhitelistEntries() {
    const nowMs = Date.now();
    db.prepare(`DELETE FROM whitelists WHERE expiration IS NOT NULL AND expiration <= ?`).run(nowMs);
}

// ---------------------------------------------------------------------------
// CLANS
// ---------------------------------------------------------------------------

async function getClanCodes() {
    const rows = db.prepare(`SELECT DISTINCT clan_code FROM clans`).all();
    return rows.map(r => r.clan_code);
}

async function getClansFiltered(filter) {
    filter = filter || {};
    if (filter.clan_code) {
        const rows = db.prepare(`SELECT * FROM clans WHERE clan_code = ? ORDER BY full_name ASC`).all(filter.clan_code);
        return rows.map(outClan);
    }
    const rows = db.prepare(`SELECT * FROM clans ORDER BY full_name ASC`).all();
    return rows.map(outClan);
}

async function getClansWithPlayerCount(filter) {
    filter = filter || {};
    let whereClause = '1=1';
    const params = [];

    if (filter.clan_code) {
        whereClause += ' AND c.clan_code = ?';
        params.push(filter.clan_code);
    }
    if (filter.id) {
        whereClause += ' AND c.id = ?';
        params.push(filter.id);
    }

    const rows = db.prepare(`
        SELECT c.*, COUNT(w.id) as player_count
        FROM clans c
        LEFT JOIN whitelists w ON w.id_clan = c.id AND w.approved = 1
        WHERE ${whereClause}
        GROUP BY c.id
        ORDER BY c.full_name ASC
    `).all(...params);

    return rows.map(row => {
        const clan = outClan(row);
        clan.player_count = row.player_count;
        return clan;
    });
}

async function getClanWithPlayerCount(clanId) {
    const row = db.prepare(`
        SELECT c.*, COUNT(w.id) as player_count
        FROM clans c
        LEFT JOIN whitelists w ON w.id_clan = c.id AND w.approved = 1
        WHERE c.id = ?
        GROUP BY c.id
    `).get(clanId);

    if (!row) return null;
    const clan = outClan(row);
    clan.player_count = row.player_count;
    return clan;
}

async function getClansWithPendingApprovals(filter) {
    filter = filter || {};
    let whereClause = '1=1';
    const params = [];

    if (filter.clan_code) {
        whereClause += ' AND c.clan_code = ?';
        params.push(filter.clan_code);
    }
    if (filter.id) {
        whereClause += ' AND c.id = ?';
        params.push(filter.id);
    }

    const rows = db.prepare(`
        SELECT c.*, COUNT(w.id) as pending_count
        FROM clans c
        INNER JOIN whitelists w ON w.id_clan = c.id AND w.approved = 0
        WHERE ${whereClause}
        GROUP BY c.id
        HAVING COUNT(w.id) > 0
    `).all(...params);

    return rows.map(row => {
        const clan = outClan(row);
        clan.pending_count = row.pending_count;
        // server.js checks for non-empty whitelists array; provide placeholder
        clan.whitelists = new Array(row.pending_count).fill(null);
        return clan;
    });
}

async function checkClanAdminAuth(clanCode, userId, accessLevel) {
    if (accessLevel >= 100) {
        // Must be in clan's admins array
        const row = db.prepare(`
            SELECT c.* FROM clans c, json_each(c.admins) j
            WHERE c.clan_code = ? AND j.value = ?
            LIMIT 1
        `).get(clanCode, userId);
        return outClan(row);
    } else {
        // Any clan
        const row = db.prepare(`SELECT * FROM clans WHERE 1=1 LIMIT 1`).get();
        return outClan(row);
    }
}

async function getClanById(id) {
    const row = db.prepare(`SELECT * FROM clans WHERE id = ?`).get(id);
    return outClan(row);
}

async function deleteClan(id) {
    db.prepare(`DELETE FROM clans WHERE id = ?`).run(id);
}

async function updateClan(id, updateFields) {
    const data = { ...updateFields };
    if (data.admins && Array.isArray(data.admins)) data.admins = JSON.stringify(data.admins);
    if (data.available_groups && Array.isArray(data.available_groups)) data.available_groups = JSON.stringify(data.available_groups);
    if (data.confirmation_ovrd === true) data.confirmation_ovrd = 1;
    if (data.confirmation_ovrd === false) data.confirmation_ovrd = 0;
    const { setClauses, values } = buildSet(data);
    db.prepare(`UPDATE clans SET ${setClauses} WHERE id = ?`).run(...values, id);
}

async function updateClanAdmins(id, adminsList) {
    db.prepare(`UPDATE clans SET admins = ? WHERE id = ?`).run(JSON.stringify(adminsList), id);
}

async function getClanByFullNameLower(fullNameLower) {
    const row = db.prepare(`SELECT * FROM clans WHERE full_name_lower = ?`).get(fullNameLower);
    return outClan(row);
}

async function getClanByClanCode(clanCode) {
    const row = db.prepare(`SELECT * FROM clans WHERE clan_code = ?`).get(clanCode);
    return outClan(row);
}

async function createClan(data) {
    const id = newId();
    db.prepare(`
        INSERT INTO clans (id, clan_code, full_name, full_name_lower, tag, description, discord_server_id, confirmation_ovrd, player_limit, admins, available_groups)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
        id,
        data.clan_code,
        data.full_name,
        data.full_name_lower,
        data.tag || null,
        data.description || null,
        data.discord_server_id || null,
        data.confirmation_ovrd ? 1 : 0,
        data.player_limit != null ? data.player_limit : '',
        JSON.stringify(data.admins || []),
        JSON.stringify(data.available_groups || [])
    );

    const row = db.prepare(`SELECT * FROM clans WHERE id = ?`).get(id);
    return outClan(row);
}

// Alias
async function getClanByCode(clanCode) {
    return getClanByClanCode(clanCode);
}

// ---------------------------------------------------------------------------
// GROUPS
// ---------------------------------------------------------------------------

async function getAllGroups() {
    const rows = db.prepare(`SELECT * FROM groups ORDER BY group_name ASC`).all();
    return rows.map(outGroup);
}

async function getGroupById(id) {
    const row = db.prepare(`SELECT * FROM groups WHERE id = ?`).get(id);
    return outGroup(row);
}

async function createGroup(data) {
    const id = newId();
    db.prepare(`
        INSERT INTO groups (id, group_name, group_permissions, require_appr, discord_roles)
        VALUES (?, ?, ?, ?, ?)
    `).run(
        id,
        data.group_name,
        JSON.stringify(data.group_permissions || []),
        data.require_appr ? 1 : 0,
        JSON.stringify(data.discord_roles || [])
    );

    const row = db.prepare(`SELECT * FROM groups WHERE id = ?`).get(id);
    return outGroup(row);
}

async function updateGroup(id, updateFields) {
    const data = { ...updateFields };
    if (data.group_permissions && Array.isArray(data.group_permissions)) data.group_permissions = JSON.stringify(data.group_permissions);
    if (data.discord_roles && Array.isArray(data.discord_roles)) data.discord_roles = JSON.stringify(data.discord_roles);
    if (data.require_appr === true) data.require_appr = 1;
    if (data.require_appr === false) data.require_appr = 0;
    const { setClauses, values } = buildSet(data);
    db.prepare(`UPDATE groups SET ${setClauses} WHERE id = ?`).run(...values, id);
}

async function deleteGroup(id) {
    db.prepare(`DELETE FROM groups WHERE id = ?`).run(id);
}

async function getGroupsFiltered(filter) {
    filter = filter || {};
    const keys = Object.keys(filter);
    if (keys.length === 0) {
        const rows = db.prepare(`SELECT * FROM groups ORDER BY group_name ASC`).all();
        return rows.map(outGroup);
    }
    const whereClause = keys.map(k => `${k} = ?`).join(' AND ');
    const values = keys.map(k => filter[k]);
    const rows = db.prepare(`SELECT * FROM groups WHERE ${whereClause} ORDER BY group_name ASC`).all(...values);
    return rows.map(outGroup);
}

async function getGroupWithOnlyReservePermission() {
    const rows = db.prepare(`SELECT * FROM groups`).all();
    for (const row of rows) {
        const perms = JSON.parse(row.group_permissions || '[]');
        if (perms.length === 1 && perms[0] === 'reserve') {
            return outGroup(row);
        }
    }
    return null;
}

// ---------------------------------------------------------------------------
// LISTS
// ---------------------------------------------------------------------------

async function getListByOutputPath(outputPath) {
    const row = db.prepare(`SELECT * FROM lists WHERE output_path = ?`).get(outputPath);
    return outList(row);
}

async function getListsFiltered(filter) {
    filter = filter || {};
    const keys = Object.keys(filter);
    if (keys.length === 0) {
        const rows = db.prepare(`SELECT * FROM lists`).all();
        return rows.map(outList);
    }
    const whereClause = keys.map(k => `${k} = ?`).join(' AND ');
    const values = keys.map(k => filter[k]);
    const rows = db.prepare(`SELECT * FROM lists WHERE ${whereClause}`).all(...values);
    return rows.map(outList);
}

async function createList(data) {
    const id = newId();
    db.prepare(`
        INSERT INTO lists (id, title, output_path, hidden_managers, require_appr, discord_roles)
        VALUES (?, ?, ?, ?, ?, ?)
    `).run(
        id,
        data.title,
        data.output_path,
        data.hidden_managers ? 1 : 0,
        data.require_appr ? 1 : 0,
        JSON.stringify(data.discord_roles || [])
    );

    const row = db.prepare(`SELECT * FROM lists WHERE id = ?`).get(id);
    return outList(row);
}

async function deleteList(id) {
    db.prepare(`DELETE FROM lists WHERE id = ?`).run(id);
}

async function updateList(id, updateFields) {
    const data = { ...updateFields };
    if (data.discord_roles && Array.isArray(data.discord_roles)) data.discord_roles = JSON.stringify(data.discord_roles);
    if (data.hidden_managers === true) data.hidden_managers = 1;
    if (data.hidden_managers === false) data.hidden_managers = 0;
    if (data.require_appr === true) data.require_appr = 1;
    if (data.require_appr === false) data.require_appr = 0;
    const { setClauses, values } = buildSet(data);
    db.prepare(`UPDATE lists SET ${setClauses} WHERE id = ?`).run(...values, id);
}

async function getListById(id) {
    const row = db.prepare(`SELECT * FROM lists WHERE id = ?`).get(id);
    return outList(row);
}

async function getAllLists() {
    const rows = db.prepare(`SELECT * FROM lists`).all();
    return rows.map(outList);
}

async function getListsWithPendingApprovals(clanId) {
    const allLists = db.prepare(`SELECT * FROM lists`).all();
    const result = [];

    const pendingStmt = db.prepare(`
        SELECT w.*,
            json_object('id', g.id, 'group_name', g.group_name, 'group_permissions', g.group_permissions, 'discord_roles', g.discord_roles, 'require_appr', g.require_appr) as group_full_data_raw,
            json_object('id', u.id, 'username', u.username) as inserted_by_raw,
            json_object('steamid64', p.steamid64, 'username', p.username, 'seeding_points', p.seeding_points) as serverData_raw
        FROM whitelists w
        LEFT JOIN groups g ON g.id = w.id_group
        LEFT JOIN users u ON u.id = w.inserted_by
        LEFT JOIN players p ON p.steamid64 = w.steamid64
        WHERE w.approved = 0 AND w.id_list = ? AND w.id_clan = ?
        ORDER BY w.id_clan ASC, w.id_group ASC, w.username ASC
    `);

    for (const listRow of allLists) {
        const pendingRows = pendingStmt.all(listRow.id, clanId);
        if (pendingRows.length === 0) continue;

        const wlData = pendingRows.map(row => {
            const groupRaw = row.group_full_data_raw;
            const insertedByRaw = row.inserted_by_raw;
            const serverDataRaw = row.serverData_raw;
            delete row.group_full_data_raw;
            delete row.inserted_by_raw;
            delete row.serverData_raw;

            const transformed = outWhitelist(row);

            try {
                const groupParsed = JSON.parse(groupRaw);
                if (groupParsed && groupParsed.id) {
                    groupParsed.group_permissions = JSON.parse(groupParsed.group_permissions || '[]');
                    groupParsed.discord_roles = JSON.parse(groupParsed.discord_roles || '[]');
                    groupParsed.require_appr = groupParsed.require_appr === 1;
                    transformed.group_full_data = [groupParsed];
                } else {
                    transformed.group_full_data = [];
                }
            } catch (e) {
                transformed.group_full_data = [];
            }

            try {
                const userParsed = JSON.parse(insertedByRaw);
                transformed.inserted_by = (userParsed && userParsed.id) ? [userParsed] : [];
            } catch (e) {
                transformed.inserted_by = [];
            }

            try {
                const playerParsed = JSON.parse(serverDataRaw);
                transformed.serverData = (playerParsed && playerParsed.steamid64) ? [playerParsed] : [];
            } catch (e) {
                transformed.serverData = [];
            }

            return transformed;
        });

        const list = outList(listRow);
        list.wl_data = wlData;
        result.push(list);
    }

    return result;
}

async function getListsCount() {
    const row = db.prepare(`SELECT COUNT(*) as count FROM lists`).get();
    return row.count;
}

// Alias
async function createMainList(data) {
    return createList(data);
}

async function repairListFormat(keysAndDefaults) {
    let totalUpdated = 0;
    for (const [key, defaultValue] of Object.entries(keysAndDefaults)) {
        const result = db.prepare(`UPDATE lists SET ${key} = ? WHERE ${key} IS NULL`).run(defaultValue);
        totalUpdated += result.changes;
    }
    return totalUpdated;
}

// ---------------------------------------------------------------------------
// SESSIONS
// ---------------------------------------------------------------------------

async function getSessionByToken(tokenHash) {
    const row = stmtGetSessionByToken.get(tokenHash);
    return outSession(row);
}

async function createSession(data) {
    const id = newId();
    const loginDateMs = data.login_date instanceof Date ? data.login_date.getTime() : (data.login_date || Date.now());
    const expirationMs = data.session_expiration instanceof Date ? data.session_expiration.getTime() : data.session_expiration;

    db.prepare(`
        INSERT INTO sessions (id, token, id_user, ip, login_date, session_expiration)
        VALUES (?, ?, ?, ?, ?, ?)
    `).run(id, data.token, data.id_user, data.ip || null, loginDateMs, expirationMs);

    const row = db.prepare(`SELECT * FROM sessions WHERE id = ?`).get(id);
    return outSession(row);
}

async function countConcurrentSessions(ip, excludeUserId, expirationAfter) {
    const expirationMs = expirationAfter instanceof Date ? expirationAfter.getTime() : expirationAfter;
    const row = db.prepare(`
        SELECT COUNT(*) as count FROM sessions
        WHERE ip = ? AND id_user != ? AND session_expiration > ?
    `).get(ip, excludeUserId, expirationMs);
    return row.count;
}

async function deleteSessionsByIp(ip) {
    db.prepare(`DELETE FROM sessions WHERE ip = ?`).run(ip);
}

async function deleteSessionByToken(token) {
    db.prepare(`DELETE FROM sessions WHERE token = ?`).run(token);
}

async function deleteAllSessions() {
    db.prepare(`DELETE FROM sessions`).run();
}

// ---------------------------------------------------------------------------
// KEYS
// ---------------------------------------------------------------------------

async function getKeyWithDetails(id) {
    const row = db.prepare(`
        SELECT k.id, k.name, k.access_level, k.inserted_by, k.steamid64,
               u.username as user_username,
               p.username as player_username
        FROM keys k
        LEFT JOIN users u ON u.id = k.inserted_by
        LEFT JOIN players p ON p.steamid64 = k.steamid64
        WHERE k.id = ?
    `).get(id);

    if (!row) return null;
    const result = outKey(row);
    result.inserted_by = row.inserted_by && row.user_username
        ? [{ username: row.user_username }]
        : [];
    result.serverData = row.steamid64 && row.player_username != null
        ? [{ steamid64: row.steamid64, username: row.player_username }]
        : [];
    return result;
}

async function getAllKeysWithDetails() {
    const rows = db.prepare(`
        SELECT k.id, k.name, k.access_level, k.inserted_by, k.steamid64,
               u.username as user_username,
               p.username as player_username
        FROM keys k
        LEFT JOIN users u ON u.id = k.inserted_by
        LEFT JOIN players p ON p.steamid64 = k.steamid64
        ORDER BY k.access_level DESC
    `).all();

    return rows.map(row => {
        const result = outKey(row);
        result.inserted_by = row.inserted_by && row.user_username
            ? [{ username: row.user_username }]
            : [];
        result.serverData = row.steamid64 && row.player_username != null
            ? [{ steamid64: row.steamid64, username: row.player_username }]
            : [];
        return result;
    });
}

async function getKeyByName(name) {
    const row = db.prepare(`SELECT * FROM keys WHERE name = ?`).get(name);
    return outKey(row);
}

async function getKeyByToken(token) {
    const row = db.prepare(`SELECT * FROM keys WHERE token = ?`).get(token);
    return outKey(row);
}

async function createKey(data) {
    const id = newId();
    db.prepare(`
        INSERT INTO keys (id, name, token, access_level, inserted_by, steamid64)
        VALUES (?, ?, ?, ?, ?, ?)
    `).run(
        id,
        data.name,
        data.token,
        data.access_level != null ? data.access_level : 100,
        data.inserted_by || null,
        data.steamid64 || null
    );

    const row = db.prepare(`SELECT * FROM keys WHERE id = ?`).get(id);
    return outKey(row);
}

async function getKeyById(id) {
    const row = db.prepare(`SELECT * FROM keys WHERE id = ?`).get(id);
    return outKey(row);
}

async function deleteKey(id) {
    db.prepare(`DELETE FROM keys WHERE id = ?`).run(id);
}

async function deleteAllKeys() {
    db.prepare(`DELETE FROM keys`).run();
}

// ---------------------------------------------------------------------------
// CONFIGS
// ---------------------------------------------------------------------------

async function getConfigByCategory(category) {
    const row = db.prepare(`SELECT * FROM configs WHERE category = ?`).get(category);
    return outConfig(row);
}

async function upsertConfig(category, configData) {
    const existing = db.prepare(`SELECT id, config FROM configs WHERE category = ?`).get(category);
    if (existing) {
        // Merge with existing config to support partial updates
        const existingConfig = JSON.parse(existing.config || '{}');
        const mergedConfig = Object.assign({}, existingConfig, configData);
        db.prepare(`UPDATE configs SET config = ? WHERE category = ?`).run(JSON.stringify(mergedConfig), category);
    } else {
        const id = newId();
        db.prepare(`INSERT INTO configs (id, category, config) VALUES (?, ?, ?)`).run(
            id, category, JSON.stringify(configData)
        );
    }
}

async function getAllConfigs() {
    const rows = db.prepare(`SELECT * FROM configs WHERE config IS NOT NULL AND category IS NOT NULL`).all();
    return rows.map(outConfig);
}

async function initSeedingTrackerConfig() {
    const existing = db.prepare(`SELECT id FROM configs WHERE category = 'seeding_tracker'`).get();
    if (!existing) {
        db.prepare(`INSERT OR IGNORE INTO configs (id, category, config) VALUES (?, 'seeding_tracker', ?)`)
            .run(newId(), JSON.stringify({ tracking_mode: 'incremental' }));
    }
}

async function initBackupConfig() {
    const existing = db.prepare(`SELECT id FROM configs WHERE category = 'backup'`).get();
    if (!existing) {
        const defaultConfig = {
            auto_backup: {
                enabled: true,
                schedule: { value: 1, option: 86400000 },
                next_backup: new Date().toISOString().split('T')[0],
                max_retention_count: 10
            },
            include_config_file: true
        };
        db.prepare(`INSERT OR IGNORE INTO configs (id, category, config) VALUES (?, 'backup', ?)`)
            .run(newId(), JSON.stringify(defaultConfig));
    }
}

function setNestedKey(obj, dotPath, value) {
    const parts = dotPath.split('.');
    let cur = obj;
    for (let i = 0; i < parts.length - 1; i++) {
        if (cur[parts[i]] == null || typeof cur[parts[i]] !== 'object') cur[parts[i]] = {};
        cur = cur[parts[i]];
    }
    cur[parts[parts.length - 1]] = value;
}

async function updateConfigField(category, dotPath, value) {
    const existing = db.prepare(`SELECT config FROM configs WHERE category = ?`).get(category);
    const configObj = existing ? JSON.parse(existing.config || '{}') : {};
    setNestedKey(configObj, dotPath, value);
    db.prepare(`INSERT INTO configs (id, category, config) VALUES (?, ?, ?)
        ON CONFLICT(category) DO UPDATE SET config = excluded.config`)
        .run(newId(), category, JSON.stringify(configObj));
}

async function resetAllSeedingPoints() {
    db.prepare(`UPDATE players SET seeding_points = 0`).run();
}

async function updateNextReset(date) {
    const val = date instanceof Date ? date.toISOString() : date;
    return updateConfigField('seeding_tracker', 'next_reset', val);
}

async function updateNextBackup(date) {
    const val = date instanceof Date ? date.toISOString() : date;
    return updateConfigField('backup', 'next_backup', val);
}

async function updateSeedingRewardGroup(groupId) {
    return updateConfigField('seeding_tracker', 'reward_group_id', groupId || '');
}

async function getAllUsers() {
    const rows = db.prepare(`SELECT * FROM users`).all();
    return rows.map(outUser);
}

async function repairSeedingTrackerConfigFormat(keysAndDefaults) {
    const existing = db.prepare(`SELECT * FROM configs WHERE category = 'seeding_tracker'`).get();
    if (!existing) return;

    const config = JSON.parse(existing.config || '{}');
    let changed = false;
    for (const [key, defaultValue] of Object.entries(keysAndDefaults)) {
        if (config[key] === undefined) {
            config[key] = defaultValue;
            changed = true;
        }
    }
    if (changed) {
        db.prepare(`UPDATE configs SET config = ? WHERE category = 'seeding_tracker'`).run(JSON.stringify(config));
    }
}

// ---------------------------------------------------------------------------
// IP_BLACKLIST
// ---------------------------------------------------------------------------

async function upsertIpBlacklist(ip, reason) {
    const upsertTx = db.transaction(() => {
        const existing = db.prepare(`SELECT id FROM ip_blacklist WHERE ip = ?`).get(ip);
        if (existing) {
            db.prepare(`
                UPDATE ip_blacklist SET strike_count = strike_count + 1, reason = ?, date = ?
                WHERE ip = ?
            `).run(reason, Date.now(), ip);
        } else {
            const id = newId();
            db.prepare(`
                INSERT INTO ip_blacklist (id, ip, reason, date, strike_count) VALUES (?, ?, ?, ?, 1)
            `).run(id, ip, reason, Date.now());
        }
    });
    upsertTx();
}

async function getAllBlacklistedIps() {
    const rows = db.prepare(`SELECT * FROM ip_blacklist`).all();
    return rows.map(outIpBlacklist);
}

async function clearAllBlacklistedIps() {
    db.prepare(`DELETE FROM ip_blacklist`).run();
}

// ---------------------------------------------------------------------------
// APP_METADATA
// ---------------------------------------------------------------------------

async function getAppVersion() {
    const row = db.prepare(`SELECT * FROM app_metadata WHERE key = 'app_version'`).get();
    return outAppMetadata(row);
}

async function upsertAppVersion(version) {
    const existing = db.prepare(`SELECT id FROM app_metadata WHERE key = 'app_version'`).get();
    const now = Date.now();
    if (existing) {
        db.prepare(`UPDATE app_metadata SET value = ?, updated_at = ? WHERE key = 'app_version'`).run(version, now);
    } else {
        const id = newId();
        db.prepare(`INSERT INTO app_metadata (id, key, value, updated_at) VALUES (?, 'app_version', ?, ?)`).run(id, version, now);
    }
}

// ---------------------------------------------------------------------------
// BACKUP (SQLite-specific)
// ---------------------------------------------------------------------------

const backup = {
    async create(backupDir, dbInstance) {
        const targetDb = dbInstance || db;
        if (!fs.existsSync(backupDir)) fs.mkdirSync(backupDir, { recursive: true });
        const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
        const backupPath = path.join(backupDir, `backup-${timestamp}.db`);
        await targetDb.backup(backupPath);
        return backupPath;
    },

    list(backupDir) {
        if (!fs.existsSync(backupDir)) return [];
        return fs.readdirSync(backupDir)
            .filter(f => f.endsWith('.db'))
            .map(f => path.join(backupDir, f))
            .sort();
    },

    delete(backupPath) {
        if (fs.existsSync(backupPath)) fs.unlinkSync(backupPath);
    },

    restore(backupPath, dbPath) {
        if (db) {
            db.close();
            db = null;
        }
        fs.copyFileSync(backupPath, dbPath);
        db = new Database(dbPath);
        db.pragma('journal_mode = WAL');
        db.pragma('foreign_keys = ON');
        prepareStatements();
    }
};

async function restore(inputDir) {
    const files = fs.readdirSync(inputDir).filter(f => f.endsWith('.db'));
    if (!files.length) throw new Error('No .db file found in restore directory');
    backup.restore(path.join(inputDir, files[0]), resolvedDbPath);
}

// ---------------------------------------------------------------------------
// PROFILES LINKING
// ---------------------------------------------------------------------------

async function deleteExpiredProfileLinks() {
    const nowMs = Date.now();
    db.prepare(`DELETE FROM profiles_linking WHERE expires_at <= ?`).run(nowMs);
}

async function getProfileLinkByCode(code) {
    const row = db.prepare(`SELECT * FROM profiles_linking WHERE code = ?`).get(code);
    if (!row) return null;
    return { ...row, expiration: new Date(row.expires_at) };
}

async function createProfileLink(discordUserId, code, expiresAt) {
    const expiresAtMs = expiresAt instanceof Date ? expiresAt.getTime() : expiresAt;
    db.prepare(`DELETE FROM profiles_linking WHERE discord_user_id = ?`).run(discordUserId);
    const id = newId();
    const existing = db.prepare(`SELECT id FROM profiles_linking WHERE code = ?`).get(code);
    if (existing) return null; // code collision
    db.prepare(`INSERT INTO profiles_linking (id, discord_user_id, code, expires_at) VALUES (?, ?, ?, ?)`).run(id, discordUserId, code, expiresAtMs);
    return { id, discordUserId, code, expiration: new Date(expiresAtMs) };
}

async function deleteProfileLinkById(id) {
    db.prepare(`DELETE FROM profiles_linking WHERE id = ?`).run(id);
}

async function unlinkPlayerDiscord(discordUserId) {
    const result = db.prepare(`UPDATE players SET discord_user_id = NULL, discord_username = NULL WHERE discord_user_id = ?`).run(discordUserId);
    return result;
}

// ---------------------------------------------------------------------------
// Module exports
// ---------------------------------------------------------------------------

module.exports = {
    connect,
    close,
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
    getAllUsers,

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
