-- ============================================================================
-- PocketLeads PRO v10.26.00 — Cloudflare D1 Atomic Schema (DI-02)
-- Paste into Cloudflare Dashboard -> Storage & Databases -> D1 -> Console -> Execute
-- ============================================================================

CREATE TABLE IF NOT EXISTS users (
  phone10 TEXT PRIMARY KEY,
  name TEXT DEFAULT '',
  email TEXT DEFAULT '',
  role TEXT DEFAULT 'user',
  status TEXT DEFAULT 'active',
  credits INTEGER DEFAULT 0,
  unlimited INTEGER DEFAULT 0,
  expires_at TEXT DEFAULT '',
  api_mode TEXT DEFAULT 'central',
  partner_phone TEXT DEFAULT '',
  updated_at TEXT DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS credit_ledger (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  phone10 TEXT NOT NULL,
  delta INTEGER NOT NULL,
  reason TEXT DEFAULT '',
  ref_id TEXT DEFAULT '',
  created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_credit_ledger_phone ON credit_ledger(phone10, created_at);

CREATE TABLE IF NOT EXISTS partner_slots (
  partner_phone TEXT PRIMARY KEY,
  partner_name TEXT DEFAULT '',
  slots_available INTEGER DEFAULT 0,
  slots_sold INTEGER DEFAULT 0,
  updated_at TEXT DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS pending_manual_fulfillment (
  payment_id TEXT PRIMARY KEY,
  amount_paise INTEGER NOT NULL,
  buyer_phone TEXT DEFAULT '',
  buyer_email TEXT DEFAULT '',
  reason TEXT NOT NULL,
  notes_json TEXT DEFAULT '{}',
  resolved INTEGER DEFAULT 0,
  created_at TEXT DEFAULT CURRENT_TIMESTAMP
);

-- v10.27.0 additive migration. Keep existing tables and data.
CREATE TABLE IF NOT EXISTS pl_accounts(
 k TEXT PRIMARY KEY, phone TEXT NOT NULL, enabled INTEGER NOT NULL, unlimited INTEGER NOT NULL,
 balance INTEGER NOT NULL CHECK(balance>=0), spent INTEGER NOT NULL DEFAULT 0, applied INTEGER NOT NULL DEFAULT 0,
 stamp INTEGER NOT NULL, profile TEXT NOT NULL, dirty INTEGER NOT NULL DEFAULT 0, next_sync INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS pl_due ON pl_accounts(dirty,next_sync);
CREATE TABLE IF NOT EXISTS pl_events(
 id TEXT PRIMARY KEY,k TEXT NOT NULL,device TEXT NOT NULL,qty INTEGER NOT NULL,
 until_ms INTEGER NOT NULL,created INTEGER NOT NULL,settled INTEGER,saved INTEGER,debit INTEGER,
 CHECK(qty BETWEEN 0 AND 50000),CHECK(debit BETWEEN 0 AND saved),CHECK(saved BETWEEN 0 AND qty));
CREATE INDEX IF NOT EXISTS pl_window ON pl_events(k,until_ms);
CREATE TABLE IF NOT EXISTS pl_api_cache(id TEXT PRIMARY KEY,expires INTEGER NOT NULL,payload TEXT NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pl_api_expiry ON pl_api_cache(expires);
CREATE TABLE IF NOT EXISTS pl_devices(k TEXT PRIMARY KEY,rev INTEGER NOT NULL,doc TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pl_push(id TEXT,kind TEXT,device TEXT,ts INTEGER NOT NULL,PRIMARY KEY(id,kind,device)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pl_config(k TEXT PRIMARY KEY,v TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pl_usage(day TEXT,kind TEXT,n INTEGER NOT NULL,PRIMARY KEY(day,kind)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pl_partners(phone TEXT PRIMARY KEY,parent TEXT,slots INTEGER,sold INTEGER,creator TEXT,stamp INTEGER);
CREATE TABLE IF NOT EXISTS pl_push_devices(id TEXT PRIMARY KEY,doc TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS pl_by_date ON pl_events(created);
CREATE INDEX IF NOT EXISTS pl_phone ON pl_accounts(phone);
CREATE TABLE IF NOT EXISTS pl_slots(id TEXT PRIMARY KEY,until_ms INTEGER NOT NULL);
-- Keep settled receipts for late/offline replay without the live hold indexes.
CREATE TABLE IF NOT EXISTS pl_receipts(
 id TEXT PRIMARY KEY,k TEXT NOT NULL,device TEXT NOT NULL,qty INTEGER NOT NULL,
 created INTEGER NOT NULL,settled INTEGER NOT NULL,saved INTEGER NOT NULL,debit INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pl_settled_date ON pl_events(settled,id) WHERE settled IS NOT NULL;
CREATE TABLE IF NOT EXISTS pl_schedule(singleton INTEGER PRIMARY KEY, rev INTEGER NOT NULL,checked INTEGER NOT NULL,items TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pl_dispatch(id TEXT PRIMARY KEY, claimed INTEGER NOT NULL,state TEXT NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pl_dispatch_date ON pl_dispatch(claimed);
CREATE TABLE IF NOT EXISTS pl_retired_ids(id TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pl_receipt_age ON pl_receipts(settled,id);
CREATE TRIGGER IF NOT EXISTS pl_retired_guard BEFORE INSERT ON pl_events WHEN EXISTS(SELECT 1 FROM pl_retired_ids WHERE id=NEW.id) BEGIN SELECT RAISE(IGNORE); END;
CREATE TRIGGER IF NOT EXISTS pl_receipt_guard BEFORE INSERT ON pl_events
WHEN EXISTS(SELECT 1 FROM pl_receipts WHERE id=NEW.id)
BEGIN
 SELECT RAISE(IGNORE);
END;
CREATE TRIGGER IF NOT EXISTS pl_on_settle AFTER UPDATE OF settled ON pl_events
WHEN OLD.settled IS NULL AND NEW.settled IS NOT NULL
BEGIN
 UPDATE pl_accounts SET balance=balance-NEW.debit,spent=spent+NEW.debit,dirty=1 WHERE k=NEW.k;
END;

CREATE INDEX IF NOT EXISTS pl_day22 ON pl_events(k,created);
CREATE TABLE IF NOT EXISTS pl_pay22(id TEXT PRIMARY KEY,k TEXT NOT NULL,phone TEXT NOT NULL,kind TEXT NOT NULL,qty INTEGER NOT NULL,amount INTEGER NOT NULL,created INTEGER NOT NULL,pid TEXT UNIQUE,paid INTEGER,expiry TEXT,claim TEXT,mirrored INTEGER DEFAULT 0,attempt INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS pl_pay22_due ON pl_pay22(mirrored,attempt,paid);
CREATE INDEX IF NOT EXISTS pl_pay22_owner ON pl_pay22(k,created);
