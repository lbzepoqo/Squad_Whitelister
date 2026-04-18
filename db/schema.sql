PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    username TEXT NOT NULL,
    username_lower TEXT NOT NULL UNIQUE,
    password TEXT NOT NULL,
    access_level INTEGER NOT NULL DEFAULT 100,
    clan_code TEXT,
    discord_username TEXT,
    registration_date INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS players (
    id TEXT PRIMARY KEY,
    steamid64 TEXT UNIQUE,
    eosID TEXT,
    username TEXT,
    discord_user_id TEXT UNIQUE,
    discord_username TEXT,
    discord_roles_ids TEXT NOT NULL DEFAULT '[]',
    seeding_points REAL NOT NULL DEFAULT 0,
    latest_seeding_activity INTEGER
);

CREATE TABLE IF NOT EXISTS clans (
    id TEXT PRIMARY KEY,
    clan_code TEXT NOT NULL UNIQUE,
    full_name TEXT NOT NULL,
    full_name_lower TEXT NOT NULL UNIQUE,
    tag TEXT,
    description TEXT,
    discord_server_id TEXT,
    confirmation_ovrd INTEGER NOT NULL DEFAULT 0,
    player_limit TEXT NOT NULL DEFAULT '',
    admins TEXT NOT NULL DEFAULT '[]',
    available_groups TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS groups (
    id TEXT PRIMARY KEY,
    group_name TEXT NOT NULL,
    group_permissions TEXT NOT NULL DEFAULT '[]',
    require_appr INTEGER NOT NULL DEFAULT 0,
    discord_roles TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS lists (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    output_path TEXT NOT NULL UNIQUE,
    hidden_managers INTEGER NOT NULL DEFAULT 0,
    require_appr INTEGER NOT NULL DEFAULT 0,
    discord_roles TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS whitelists (
    id TEXT PRIMARY KEY,
    id_clan TEXT NOT NULL,
    id_list TEXT NOT NULL,
    id_group TEXT,
    username TEXT NOT NULL,
    username_l TEXT,
    steamid64 TEXT,
    eosID TEXT,
    discord_username TEXT,
    approved INTEGER NOT NULL DEFAULT 1,
    expiration INTEGER,
    inserted_by TEXT,
    insertedViaApiKey INTEGER NOT NULL DEFAULT 0,
    insert_date INTEGER
);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    token TEXT NOT NULL UNIQUE,
    id_user TEXT NOT NULL,
    ip TEXT,
    login_date INTEGER NOT NULL,
    session_expiration INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS keys (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    token TEXT NOT NULL UNIQUE,
    access_level INTEGER NOT NULL DEFAULT 100,
    inserted_by TEXT,
    steamid64 TEXT
);

CREATE TABLE IF NOT EXISTS configs (
    id TEXT PRIMARY KEY,
    category TEXT NOT NULL UNIQUE,
    config TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS ip_blacklist (
    id TEXT PRIMARY KEY,
    ip TEXT NOT NULL UNIQUE,
    reason TEXT,
    date INTEGER,
    strike_count INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS app_metadata (
    id TEXT PRIMARY KEY,
    key TEXT NOT NULL UNIQUE,
    value TEXT,
    updated_at INTEGER
);

CREATE TABLE IF NOT EXISTS profiles_linking (
    id TEXT PRIMARY KEY,
    discord_user_id TEXT NOT NULL UNIQUE,
    code TEXT NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_players_steamid64 ON players(steamid64);
CREATE INDEX IF NOT EXISTS idx_players_eosID ON players(eosID);
CREATE INDEX IF NOT EXISTS idx_players_discord_user_id ON players(discord_user_id);
CREATE INDEX IF NOT EXISTS idx_players_seeding_points ON players(seeding_points);
CREATE INDEX IF NOT EXISTS idx_sessions_token ON sessions(token);
CREATE INDEX IF NOT EXISTS idx_clans_clan_code ON clans(clan_code);
CREATE INDEX IF NOT EXISTS idx_lists_output_path ON lists(output_path);
CREATE INDEX IF NOT EXISTS idx_whitelists_id_clan ON whitelists(id_clan);
CREATE INDEX IF NOT EXISTS idx_whitelists_steamid64 ON whitelists(steamid64);
CREATE INDEX IF NOT EXISTS idx_whitelists_eosID ON whitelists(eosID);
CREATE INDEX IF NOT EXISTS idx_whitelists_id_group ON whitelists(id_group);
CREATE INDEX IF NOT EXISTS idx_whitelists_id_list ON whitelists(id_list);
CREATE INDEX IF NOT EXISTS idx_keys_token ON keys(token);
