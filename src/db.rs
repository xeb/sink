use crate::error::Result;
use crate::poller::Attachment;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::path::Path;

#[derive(Debug, Clone, Serialize)]
#[allow(dead_code)]
pub struct Message {
    pub id: Option<i64>,
    pub guid: String,
    pub chat_guid: String,
    pub sender: String,
    pub text: String,
    pub date_received: i64,
    pub processed_at: Option<i64>,
    pub response_guid: Option<String>,
    pub session_id: Option<String>,
    pub status: String,
    pub is_from_me: bool,
    pub gemini_reason: Option<String>,
    pub error_reason: Option<String>,
    #[serde(skip)]
    pub attachments: Vec<Attachment>,
}

pub struct Database {
    conn: Connection,
}

impl Database {
    /// Get a reference to the underlying connection (for web queries)
    pub fn conn(&self) -> &Connection {
        &self.conn
    }
}

impl Database {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let conn = Connection::open(path)?;
        let _ = conn.execute_batch("PRAGMA busy_timeout = 5000;");
        let db = Database { conn };
        db.init()?;
        Ok(db)
    }

    fn init(&self) -> Result<()> {
        self.conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY,
                guid TEXT UNIQUE NOT NULL,
                chat_guid TEXT NOT NULL,
                sender TEXT NOT NULL,
                text TEXT NOT NULL,
                date_received INTEGER NOT NULL,
                processed_at INTEGER,
                response_guid TEXT,
                session_id TEXT,
                status TEXT DEFAULT 'pending',
                is_from_me INTEGER NOT NULL DEFAULT 0,
                gemini_reason TEXT,
                attachments_json TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_messages_chat_guid ON messages(chat_guid);
            CREATE INDEX IF NOT EXISTS idx_messages_status ON messages(status);
            CREATE INDEX IF NOT EXISTS idx_messages_date ON messages(date_received);
            "#,
        )?;

        // Migration: add gemini_reason column if it doesn't exist
        let has_gemini_reason: bool = self.conn.query_row(
            "SELECT COUNT(*) > 0 FROM pragma_table_info('messages') WHERE name = 'gemini_reason'",
            [],
            |row| row.get(0),
        )?;
        if !has_gemini_reason {
            self.conn.execute("ALTER TABLE messages ADD COLUMN gemini_reason TEXT", [])?;
        }

        // Migration: add attachments_json column if it doesn't exist
        let has_attachments_json: bool = self.conn.query_row(
            "SELECT COUNT(*) > 0 FROM pragma_table_info('messages') WHERE name = 'attachments_json'",
            [],
            |row| row.get(0),
        )?;
        if !has_attachments_json {
            self.conn.execute("ALTER TABLE messages ADD COLUMN attachments_json TEXT", [])?;
        }

        // Migration: add error_reason column if it doesn't exist
        let has_error_reason: bool = self.conn.query_row(
            "SELECT COUNT(*) > 0 FROM pragma_table_info('messages') WHERE name = 'error_reason'",
            [],
            |row| row.get(0),
        )?;
        if !has_error_reason {
            self.conn.execute("ALTER TABLE messages ADD COLUMN error_reason TEXT", [])?;
        }

        crate::recovery::init(&self.conn)?;

        self.conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS acp_sessions (
                session_key TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                working_dir TEXT NOT NULL,
                model TEXT,
                updated_at INTEGER NOT NULL
            );
            "#,
        )?;

        Ok(())
    }

    pub fn message_exists(&self, guid: &str) -> Result<bool> {
        let exists: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE guid = ?)",
            [guid],
            |row| row.get(0),
        )?;
        Ok(exists)
    }

    pub fn insert_message(&self, msg: &Message) -> Result<i64> {
        let attachments_json = if msg.attachments.is_empty() {
            None
        } else {
            serde_json::to_string(&msg.attachments).ok()
        };
        self.conn.execute(
            r#"
            INSERT OR IGNORE INTO messages
                (guid, chat_guid, sender, text, date_received, status, is_from_me, attachments_json)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
            "#,
            params![
                msg.guid,
                msg.chat_guid,
                msg.sender,
                msg.text,
                msg.date_received,
                msg.status,
                msg.is_from_me as i32,
                attachments_json,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    pub fn get_pending_messages(&self) -> Result<Vec<Message>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT id, guid, chat_guid, sender, text, date_received,
                   processed_at, response_guid, session_id, status, is_from_me, gemini_reason, attachments_json, error_reason
            FROM messages
            WHERE status = 'pending' AND is_from_me = 0
            ORDER BY date_received ASC
            "#,
        )?;

        let messages = stmt
            .query_map([], |row| {
                Ok(Message {
                    id: Some(row.get(0)?),
                    guid: row.get(1)?,
                    chat_guid: row.get(2)?,
                    sender: row.get(3)?,
                    text: row.get(4)?,
                    date_received: row.get(5)?,
                    processed_at: row.get(6)?,
                    response_guid: row.get(7)?,
                    session_id: row.get(8)?,
                    status: row.get(9)?,
                    is_from_me: row.get::<_, i32>(10)? != 0,
                    gemini_reason: row.get(11)?,
                    attachments: row
                        .get::<_, Option<String>>(12)?
                        .and_then(|s| serde_json::from_str(&s).ok())
                        .unwrap_or_default(),
                    error_reason: row.get(13)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(messages)
    }

    pub fn get_recent_messages_for_chat(&self, chat_guid: &str, limit: usize) -> Result<Vec<Message>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT id, guid, chat_guid, sender, text, date_received,
                   processed_at, response_guid, session_id, status, is_from_me, gemini_reason, attachments_json, error_reason
            FROM messages
            WHERE chat_guid = ?
            ORDER BY date_received DESC
            LIMIT ?
            "#,
        )?;

        let messages = stmt
            .query_map(params![chat_guid, limit as i64], |row| {
                Ok(Message {
                    id: Some(row.get(0)?),
                    guid: row.get(1)?,
                    chat_guid: row.get(2)?,
                    sender: row.get(3)?,
                    text: row.get(4)?,
                    date_received: row.get(5)?,
                    processed_at: row.get(6)?,
                    response_guid: row.get(7)?,
                    session_id: row.get(8)?,
                    status: row.get(9)?,
                    is_from_me: row.get::<_, i32>(10)? != 0,
                    gemini_reason: row.get(11)?,
                    attachments: row
                        .get::<_, Option<String>>(12)?
                        .and_then(|s| serde_json::from_str(&s).ok())
                        .unwrap_or_default(),
                    error_reason: row.get(13)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        // Reverse to get chronological order
        let mut messages = messages;
        messages.reverse();
        Ok(messages)
    }

    pub fn update_status(&self, guid: &str, status: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE messages SET status = ? WHERE guid = ?",
            params![status, guid],
        )?;
        Ok(())
    }

    pub fn mark_processed(&self, guid: &str, response_guid: Option<&str>, session_id: Option<&str>) -> Result<()> {
        let now = chrono::Utc::now().timestamp_millis();
        self.conn.execute(
            r#"
            UPDATE messages
            SET status = 'replied', processed_at = ?, response_guid = ?, session_id = ?
            WHERE guid = ?
            "#,
            params![now, response_guid, session_id, guid],
        )?;
        Ok(())
    }

    pub fn mark_failed(&self, guid: &str, reason: &str) -> Result<()> {
        let now = chrono::Utc::now().timestamp_millis();
        self.conn.execute(
            "UPDATE messages SET status = 'failed', processed_at = ?, error_reason = ? WHERE guid = ?",
            params![now, reason, guid],
        )?;
        Ok(())
    }

    pub fn get_session_for_chat(&self, chat_guid: &str) -> Result<Option<String>> {
        let session: Option<String> = self.conn.query_row(
            r#"
            SELECT session_id FROM messages
            WHERE chat_guid = ? AND session_id IS NOT NULL
            ORDER BY date_received DESC
            LIMIT 1
            "#,
            [chat_guid],
            |row| row.get(0),
        ).optional()?;
        Ok(session)
    }

    pub fn is_processing(&self) -> Result<bool> {
        let processing: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE status = 'processing')",
            [],
            |row| row.get(0),
        )?;
        Ok(processing)
    }

    /// Mark a message as not directed at Claude (for group chat filtering)
    pub fn mark_not_for_claude(&self, guid: &str, reason: &str) -> Result<()> {
        let now = chrono::Utc::now().timestamp_millis();
        self.conn.execute(
            "UPDATE messages SET status = 'not_for_claude', processed_at = ?, gemini_reason = ? WHERE guid = ?",
            params![now, reason, guid],
        )?;
        Ok(())
    }

    /// Get all pending messages for a specific chat, ordered chronologically
    pub fn get_pending_messages_for_chat(&self, chat_guid: &str) -> Result<Vec<Message>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT id, guid, chat_guid, sender, text, date_received,
                   processed_at, response_guid, session_id, status, is_from_me, gemini_reason, attachments_json, error_reason
            FROM messages
            WHERE status = 'pending' AND is_from_me = 0 AND chat_guid = ?
            ORDER BY date_received ASC
            "#,
        )?;

        let messages = stmt
            .query_map(params![chat_guid], |row| {
                Ok(Message {
                    id: Some(row.get(0)?),
                    guid: row.get(1)?,
                    chat_guid: row.get(2)?,
                    sender: row.get(3)?,
                    text: row.get(4)?,
                    date_received: row.get(5)?,
                    processed_at: row.get(6)?,
                    response_guid: row.get(7)?,
                    session_id: row.get(8)?,
                    status: row.get(9)?,
                    is_from_me: row.get::<_, i32>(10)? != 0,
                    gemini_reason: row.get(11)?,
                    attachments: row
                        .get::<_, Option<String>>(12)?
                        .and_then(|s| serde_json::from_str(&s).ok())
                        .unwrap_or_default(),
                    error_reason: row.get(13)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(messages)
    }

    /// Get the newest pending message timestamp for a chat
    pub fn newest_pending_timestamp_for_chat(&self, chat_guid: &str) -> Result<Option<i64>> {
        let ts: Option<i64> = self.conn.query_row(
            r#"
            SELECT MAX(date_received) FROM messages
            WHERE status = 'pending' AND is_from_me = 0 AND chat_guid = ?
            "#,
            [chat_guid],
            |row| row.get(0),
        ).optional()?.flatten();
        Ok(ts)
    }

    /// Recover any messages stuck in "processing" status (e.g., after a crash)
    /// Returns the number of messages recovered
    pub fn recover_stuck_processing(&self) -> Result<usize> {
        let count = self.conn.execute(
            "UPDATE messages SET status = CASE WHEN tmux_command_id IS NULL THEN 'pending' ELSE 'awaiting_reply' END WHERE status = 'processing'",
            [],
        )?;
        Ok(count)
    }

    pub fn get_acp_session(&self, session_key: &str) -> Result<Option<String>> {
        let sid: Option<String> = self
            .conn
            .query_row(
                "SELECT session_id FROM acp_sessions WHERE session_key = ?1",
                [session_key],
                |row| row.get(0),
            )
            .optional()?;
        Ok(sid)
    }

    pub fn save_acp_session(
        &self,
        session_key: &str,
        session_id: &str,
        working_dir: &str,
        model: Option<&str>,
    ) -> Result<()> {
        let now = chrono::Utc::now().timestamp_millis();
        self.conn.execute(
            r#"
            INSERT INTO acp_sessions (session_key, session_id, working_dir, model, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5)
            ON CONFLICT(session_key) DO UPDATE SET
                session_id = excluded.session_id,
                working_dir = excluded.working_dir,
                model = excluded.model,
                updated_at = excluded.updated_at
            "#,
            params![session_key, session_id, working_dir, model, now],
        )?;
        Ok(())
    }

    pub fn delete_acp_session(&self, session_key: &str) -> Result<()> {
        self.conn.execute(
            "DELETE FROM acp_sessions WHERE session_key = ?1",
            [session_key],
        )?;
        Ok(())
    }
}
