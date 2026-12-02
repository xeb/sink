use crate::error::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;

/// Maximum persisted thinking trace size (256 KiB, head+tail elided like scribe).
pub const THINKING_CAP: usize = 256 * 1024;
/// Maximum persisted prompt size (64 KiB).
pub const PROMPT_CAP: usize = 64 * 1024;
/// Maximum persisted raw stdout size (128 KiB).
pub const RAW_STDOUT_CAP: usize = 128 * 1024;
/// Maximum per-tool input payload stored (4 KiB).
pub const TOOL_INPUT_CAP: usize = 4 * 1024;
/// Maximum per-tool output payload stored (8 KiB).
pub const TOOL_OUTPUT_CAP: usize = 8 * 1024;
/// Maximum structured steps stored per turn (head + tail kept if exceeded).
pub const MAX_EXECUTION_STEPS: usize = 400;

/// Keep head and tail, elide the middle so late errors/results are never lost.
pub fn cap_head_tail(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let half = max_bytes / 2;
    let head_end = floor_char_boundary(s, half);
    let tail_start = ceil_char_boundary(s, s.len().saturating_sub(half));
    if head_end >= tail_start {
        return s.to_string();
    }
    let elided = tail_start - head_end;
    format!(
        "{}\n\n… [{} bytes elided] …\n\n{}",
        &s[..head_end],
        elided,
        &s[tail_start..]
    )
}

fn floor_char_boundary(s: &str, mut i: usize) -> usize {
    if i > s.len() {
        i = s.len();
    }
    while i > 0 && !s.is_char_boundary(i) {
        i -= 1;
    }
    i
}

fn ceil_char_boundary(s: &str, mut i: usize) -> usize {
    if i > s.len() {
        return s.len();
    }
    while i < s.len() && !s.is_char_boundary(i) {
        i += 1;
    }
    i
}

/// Cap structured steps by keeping the head and tail with a notice step in between.
pub fn cap_steps(steps: &[ExecutionStep]) -> Vec<ExecutionStep> {
    if steps.len() <= MAX_EXECUTION_STEPS {
        return steps.to_vec();
    }
    let head_count = 150;
    let tail_count = MAX_EXECUTION_STEPS - head_count - 1;
    let elided = steps.len() - head_count - tail_count;
    let mut out = Vec::with_capacity(MAX_EXECUTION_STEPS);
    out.extend_from_slice(&steps[..head_count]);
    out.push(ExecutionStep::Note {
        text: format!("… [{elided} intermediate execution steps elided] …"),
        ts_ms: steps[head_count].ts_ms(),
    });
    out.extend_from_slice(&steps[steps.len() - tail_count..]);
    out
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PlanEntry {
    pub content: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExecutionStep {
    Thought {
        text: String,
        ts_ms: i64,
    },
    ToolCall {
        id: String,
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        tool_kind: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        status: String,
        started_at_ms: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        finished_at_ms: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        duration_ms: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        input: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        output: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        exit_code: Option<i64>,
    },
    Message {
        text: String,
        intermediate: bool,
        ts_ms: i64,
    },
    Plan {
        entries: Vec<PlanEntry>,
        ts_ms: i64,
    },
    Note {
        text: String,
        ts_ms: i64,
    },
}

impl ExecutionStep {
    pub fn ts_ms(&self) -> i64 {
        match self {
            ExecutionStep::Thought { ts_ms, .. } => *ts_ms,
            ExecutionStep::ToolCall { started_at_ms, .. } => *started_at_ms,
            ExecutionStep::Message { ts_ms, .. } => *ts_ms,
            ExecutionStep::Plan { ts_ms, .. } => *ts_ms,
            ExecutionStep::Note { ts_ms, .. } => *ts_ms,
        }
    }
}

/// Lightweight execution summary included on each row in `GET /api/messages`.
#[derive(Debug, Clone, Serialize)]
pub struct ExecutionSummary {
    pub transcript_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub duration_ms: i64,
    pub tool_calls_count: i64,
    pub has_thinking: bool,
    pub has_steps: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Transcript {
    pub id: Option<i64>,
    pub message_guid: String,
    pub chat_guid: String,
    pub session_id: Option<String>,
    pub prompt_sent: String,
    pub raw_stdout: String,
    pub raw_stderr: Option<String>,
    pub exit_code: i32,
    pub messages_json: Option<String>,
    pub tool_calls_json: Option<String>,
    pub cost_usd: Option<f64>,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub claude_model: Option<String>,
    pub working_dir: String,
    pub duration_ms: i64,
    pub created_at: i64,
    pub backend: Option<String>,
    pub thinking: Option<String>,
    pub steps_json: Option<String>,
    pub stop_reason: Option<String>,
    pub thought_tokens: Option<i64>,
    pub cached_read_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub context_used: Option<i64>,
    pub context_size: Option<i64>,
    pub error_text: Option<String>,
    pub tool_calls_count: Option<i64>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct TranscriptMessage {
    pub id: Option<i64>,
    pub transcript_id: i64,
    pub role: String,
    pub content: String,
    pub tool_name: Option<String>,
    pub tool_input_json: Option<String>,
    pub tool_output_json: Option<String>,
    pub sequence_num: i32,
}

pub struct TranscriptsDb {
    conn: Connection,
}

impl TranscriptsDb {
    #[allow(dead_code)]
    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        let _ = conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;");
        let db = TranscriptsDb { conn };
        db.init()?;
        Ok(db)
    }

    fn init(&self) -> Result<()> {
        self.conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS transcripts (
                id INTEGER PRIMARY KEY,
                message_guid TEXT NOT NULL,
                chat_guid TEXT NOT NULL,
                session_id TEXT,
                prompt_sent TEXT NOT NULL,
                raw_stdout TEXT NOT NULL,
                raw_stderr TEXT,
                exit_code INTEGER NOT NULL,
                messages_json TEXT,
                tool_calls_json TEXT,
                cost_usd REAL,
                input_tokens INTEGER,
                output_tokens INTEGER,
                claude_model TEXT,
                working_dir TEXT NOT NULL,
                duration_ms INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_transcripts_chat ON transcripts(chat_guid);
            CREATE INDEX IF NOT EXISTS idx_transcripts_session ON transcripts(session_id);
            CREATE INDEX IF NOT EXISTS idx_transcripts_created ON transcripts(created_at);
            CREATE INDEX IF NOT EXISTS idx_transcripts_message ON transcripts(message_guid);

            CREATE TABLE IF NOT EXISTS transcript_messages (
                id INTEGER PRIMARY KEY,
                transcript_id INTEGER NOT NULL,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                tool_name TEXT,
                tool_input_json TEXT,
                tool_output_json TEXT,
                sequence_num INTEGER NOT NULL,
                FOREIGN KEY (transcript_id) REFERENCES transcripts(id)
            );

            CREATE INDEX IF NOT EXISTS idx_tmsg_transcript ON transcript_messages(transcript_id);

            CREATE TABLE IF NOT EXISTS transcript_message_guids (
                message_guid TEXT NOT NULL,
                transcript_id INTEGER NOT NULL,
                PRIMARY KEY (message_guid, transcript_id),
                FOREIGN KEY (transcript_id) REFERENCES transcripts(id)
            );

            CREATE INDEX IF NOT EXISTS idx_tmg_guid ON transcript_message_guids(message_guid);
            "#,
        )?;

        for (col, ty) in [
            ("backend", "TEXT"),
            ("thinking", "TEXT"),
            ("steps_json", "TEXT"),
            ("stop_reason", "TEXT"),
            ("thought_tokens", "INTEGER"),
            ("cached_read_tokens", "INTEGER"),
            ("total_tokens", "INTEGER"),
            ("context_used", "INTEGER"),
            ("context_size", "INTEGER"),
            ("error_text", "TEXT"),
            ("tool_calls_count", "INTEGER"),
        ] {
            let exists: bool = self.conn.query_row(
                "SELECT COUNT(*) > 0 FROM pragma_table_info('transcripts') WHERE name = ?1",
                [col],
                |row| row.get(0),
            )?;
            if !exists {
                self.conn
                    .execute(&format!("ALTER TABLE transcripts ADD COLUMN {col} {ty}"), [])?;
            }
        }

        Ok(())
    }

    pub fn insert_transcript(&self, transcript: &Transcript) -> Result<i64> {
        let prompt_sent = cap_head_tail(&transcript.prompt_sent, PROMPT_CAP);
        let raw_stdout = cap_head_tail(&transcript.raw_stdout, RAW_STDOUT_CAP);
        let thinking = transcript
            .thinking
            .as_deref()
            .map(|t| cap_head_tail(t, THINKING_CAP));

        self.conn.execute(
            r#"
            INSERT INTO transcripts (
                message_guid, chat_guid, session_id, prompt_sent, raw_stdout, raw_stderr,
                exit_code, messages_json, tool_calls_json, cost_usd, input_tokens,
                output_tokens, claude_model, working_dir, duration_ms, created_at,
                backend, thinking, steps_json, stop_reason, thought_tokens,
                cached_read_tokens, total_tokens, context_used, context_size,
                error_text, tool_calls_count
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6,
                ?7, ?8, ?9, ?10, ?11,
                ?12, ?13, ?14, ?15, ?16,
                ?17, ?18, ?19, ?20, ?21,
                ?22, ?23, ?24, ?25,
                ?26, ?27
            )
            "#,
            params![
                transcript.message_guid,
                transcript.chat_guid,
                transcript.session_id,
                prompt_sent,
                raw_stdout,
                transcript.raw_stderr,
                transcript.exit_code,
                transcript.messages_json,
                transcript.tool_calls_json,
                transcript.cost_usd,
                transcript.input_tokens,
                transcript.output_tokens,
                transcript.claude_model,
                transcript.working_dir,
                transcript.duration_ms,
                transcript.created_at,
                transcript.backend,
                thinking,
                transcript.steps_json,
                transcript.stop_reason,
                transcript.thought_tokens,
                transcript.cached_read_tokens,
                transcript.total_tokens,
                transcript.context_used,
                transcript.context_size,
                transcript.error_text,
                transcript.tool_calls_count,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    pub fn update_transcript(&self, id: i64, transcript: &Transcript) -> Result<()> {
        let prompt_sent = cap_head_tail(&transcript.prompt_sent, PROMPT_CAP);
        let raw_stdout = cap_head_tail(&transcript.raw_stdout, RAW_STDOUT_CAP);
        let thinking = transcript
            .thinking
            .as_deref()
            .map(|t| cap_head_tail(t, THINKING_CAP));

        self.conn.execute(
            r#"
            UPDATE transcripts SET
                session_id = ?2,
                prompt_sent = ?3,
                raw_stdout = ?4,
                raw_stderr = ?5,
                exit_code = ?6,
                messages_json = ?7,
                tool_calls_json = ?8,
                cost_usd = ?9,
                input_tokens = ?10,
                output_tokens = ?11,
                claude_model = ?12,
                working_dir = ?13,
                duration_ms = ?14,
                backend = ?15,
                thinking = ?16,
                steps_json = ?17,
                stop_reason = ?18,
                thought_tokens = ?19,
                cached_read_tokens = ?20,
                total_tokens = ?21,
                context_used = ?22,
                context_size = ?23,
                error_text = ?24,
                tool_calls_count = ?25
            WHERE id = ?1
            "#,
            params![
                id,
                transcript.session_id,
                prompt_sent,
                raw_stdout,
                transcript.raw_stderr,
                transcript.exit_code,
                transcript.messages_json,
                transcript.tool_calls_json,
                transcript.cost_usd,
                transcript.input_tokens,
                transcript.output_tokens,
                transcript.claude_model,
                transcript.working_dir,
                transcript.duration_ms,
                transcript.backend,
                thinking,
                transcript.steps_json,
                transcript.stop_reason,
                transcript.thought_tokens,
                transcript.cached_read_tokens,
                transcript.total_tokens,
                transcript.context_used,
                transcript.context_size,
                transcript.error_text,
                transcript.tool_calls_count,
            ],
        )?;
        Ok(())
    }

    /// Insert or update a transcript row and link every message GUID in the batch.
    pub fn upsert_transcript(
        &self,
        existing_id: Option<i64>,
        transcript: &Transcript,
        batch_guids: &[String],
    ) -> Result<i64> {
        let id = match existing_id {
            Some(id) => {
                self.update_transcript(id, transcript)?;
                id
            }
            None => self.insert_transcript(transcript)?,
        };
        if !transcript.message_guid.is_empty() {
            self.conn.execute(
                "INSERT OR IGNORE INTO transcript_message_guids (message_guid, transcript_id) VALUES (?1, ?2)",
                params![transcript.message_guid, id],
            )?;
        }
        for guid in batch_guids {
            if !guid.is_empty() {
                self.conn.execute(
                    "INSERT OR IGNORE INTO transcript_message_guids (message_guid, transcript_id) VALUES (?1, ?2)",
                    params![guid, id],
                )?;
            }
        }
        Ok(id)
    }

    #[allow(dead_code)]
    pub fn insert_transcript_message(&self, msg: &TranscriptMessage) -> Result<i64> {
        self.conn.execute(
            r#"
            INSERT INTO transcript_messages (
                transcript_id, role, content, tool_name, tool_input_json,
                tool_output_json, sequence_num
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            "#,
            params![
                msg.transcript_id,
                msg.role,
                msg.content,
                msg.tool_name,
                msg.tool_input_json,
                msg.tool_output_json,
                msg.sequence_num,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    fn row_to_transcript(row: &rusqlite::Row) -> rusqlite::Result<Transcript> {
        Ok(Transcript {
            id: Some(row.get(0)?),
            message_guid: row.get(1)?,
            chat_guid: row.get(2)?,
            session_id: row.get(3)?,
            prompt_sent: row.get(4)?,
            raw_stdout: row.get(5)?,
            raw_stderr: row.get(6)?,
            exit_code: row.get(7)?,
            messages_json: row.get(8)?,
            tool_calls_json: row.get(9)?,
            cost_usd: row.get(10)?,
            input_tokens: row.get(11)?,
            output_tokens: row.get(12)?,
            claude_model: row.get(13)?,
            working_dir: row.get(14)?,
            duration_ms: row.get(15)?,
            created_at: row.get(16)?,
            backend: row.get(17)?,
            thinking: row.get(18)?,
            steps_json: row.get(19)?,
            stop_reason: row.get(20)?,
            thought_tokens: row.get(21)?,
            cached_read_tokens: row.get(22)?,
            total_tokens: row.get(23)?,
            context_used: row.get(24)?,
            context_size: row.get(25)?,
            error_text: row.get(26)?,
            tool_calls_count: row.get(27)?,
        })
    }

    const SELECT_COLS: &'static str = r#"
        t.id, t.message_guid, t.chat_guid, t.session_id, t.prompt_sent, t.raw_stdout,
        t.raw_stderr, t.exit_code, t.messages_json, t.tool_calls_json, t.cost_usd,
        t.input_tokens, t.output_tokens, t.claude_model, t.working_dir, t.duration_ms,
        t.created_at, t.backend, t.thinking, t.steps_json, t.stop_reason,
        t.thought_tokens, t.cached_read_tokens, t.total_tokens, t.context_used,
        t.context_size, t.error_text, t.tool_calls_count
    "#;

    pub fn get_transcript_by_message_guid(&self, guid: &str) -> Result<Option<Transcript>> {
        // First check the batch-aware junction table.
        let sql_linked = format!(
            r#"
            SELECT {}
            FROM transcript_message_guids m
            JOIN transcripts t ON t.id = m.transcript_id
            WHERE m.message_guid = ?1
            ORDER BY t.created_at DESC, t.id DESC
            LIMIT 1
            "#,
            Self::SELECT_COLS
        );
        if let Some(t) = self
            .conn
            .query_row(&sql_linked, [guid], Self::row_to_transcript)
            .optional()?
        {
            return Ok(Some(t));
        }

        // Fallback to direct message_guid match (covers all historical Claude CLI transcripts).
        let sql_direct = format!(
            r#"
            SELECT {}
            FROM transcripts t
            WHERE t.message_guid = ?1
            ORDER BY t.created_at DESC, t.id DESC
            LIMIT 1
            "#,
            Self::SELECT_COLS
        );
        let transcript = self
            .conn
            .query_row(&sql_direct, [guid], Self::row_to_transcript)
            .optional()?;
        Ok(transcript)
    }

    /// Batch lookup of lightweight execution summaries for a page of message GUIDs.
    pub fn get_summaries_for_guids(
        &self,
        guids: &[String],
    ) -> Result<HashMap<String, ExecutionSummary>> {
        let mut out: HashMap<String, ExecutionSummary> = HashMap::new();
        if guids.is_empty() {
            return Ok(out);
        }

        let placeholders = vec!["?"; guids.len()].join(", ");
        let param_refs: Vec<&dyn rusqlite::ToSql> =
            guids.iter().map(|g| g as &dyn rusqlite::ToSql).collect();

        // 1. Direct message_guid matches (older transcripts + first guid of new ones).
        let sql_direct = format!(
            r#"
            SELECT message_guid, id, backend, claude_model, duration_ms,
                   COALESCE(tool_calls_count, 0),
                   (thinking IS NOT NULL AND length(thinking) > 0),
                   (steps_json IS NOT NULL AND length(steps_json) > 2),
                   stop_reason, input_tokens, output_tokens
            FROM transcripts
            WHERE message_guid IN ({placeholders})
            ORDER BY created_at ASC, id ASC
            "#
        );
        let mut stmt = self.conn.prepare(&sql_direct)?;
        let rows = stmt.query_map(param_refs.as_slice(), |row| {
            Ok((
                row.get::<_, String>(0)?,
                ExecutionSummary {
                    transcript_id: row.get(1)?,
                    backend: row.get(2)?,
                    model: row.get(3)?,
                    duration_ms: row.get(4)?,
                    tool_calls_count: row.get(5)?,
                    has_thinking: row.get::<_, i64>(6)? != 0,
                    has_steps: row.get::<_, i64>(7)? != 0,
                    stop_reason: row.get(8)?,
                    input_tokens: row.get(9)?,
                    output_tokens: row.get(10)?,
                },
            ))
        })?;
        for r in rows {
            let (guid, summary) = r?;
            out.insert(guid, summary);
        }

        // 2. Junction table matches (batched messages + newer transcripts).
        let sql_linked = format!(
            r#"
            SELECT m.message_guid, t.id, t.backend, t.claude_model, t.duration_ms,
                   COALESCE(t.tool_calls_count, 0),
                   (t.thinking IS NOT NULL AND length(t.thinking) > 0),
                   (t.steps_json IS NOT NULL AND length(t.steps_json) > 2),
                   t.stop_reason, t.input_tokens, t.output_tokens
            FROM transcript_message_guids m
            JOIN transcripts t ON t.id = m.transcript_id
            WHERE m.message_guid IN ({placeholders})
            ORDER BY t.created_at ASC, t.id ASC
            "#
        );
        let mut stmt2 = self.conn.prepare(&sql_linked)?;
        let rows2 = stmt2.query_map(param_refs.as_slice(), |row| {
            Ok((
                row.get::<_, String>(0)?,
                ExecutionSummary {
                    transcript_id: row.get(1)?,
                    backend: row.get(2)?,
                    model: row.get(3)?,
                    duration_ms: row.get(4)?,
                    tool_calls_count: row.get(5)?,
                    has_thinking: row.get::<_, i64>(6)? != 0,
                    has_steps: row.get::<_, i64>(7)? != 0,
                    stop_reason: row.get(8)?,
                    input_tokens: row.get(9)?,
                    output_tokens: row.get(10)?,
                },
            ))
        })?;
        for r in rows2 {
            let (guid, summary) = r?;
            out.insert(guid, summary);
        }

        Ok(out)
    }

    #[allow(dead_code)]
    pub fn get_transcript_messages(&self, transcript_id: i64) -> Result<Vec<TranscriptMessage>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT id, transcript_id, role, content, tool_name, tool_input_json,
                   tool_output_json, sequence_num
            FROM transcript_messages
            WHERE transcript_id = ?
            ORDER BY sequence_num ASC
            "#,
        )?;

        let messages = stmt
            .query_map([transcript_id], |row| {
                Ok(TranscriptMessage {
                    id: Some(row.get(0)?),
                    transcript_id: row.get(1)?,
                    role: row.get(2)?,
                    content: row.get(3)?,
                    tool_name: row.get(4)?,
                    tool_input_json: row.get(5)?,
                    tool_output_json: row.get(6)?,
                    sequence_num: row.get(7)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(messages)
    }

    #[allow(dead_code)]
    pub fn get_recent_for_chat(&self, chat_guid: &str, limit: usize) -> Result<Vec<Transcript>> {
        let sql = format!(
            r#"
            SELECT {}
            FROM transcripts t
            WHERE t.chat_guid = ?1
            ORDER BY t.created_at DESC
            LIMIT ?2
            "#,
            Self::SELECT_COLS
        );
        let mut stmt = self.conn.prepare(&sql)?;

        let transcripts = stmt
            .query_map(params![chat_guid, limit as i64], Self::row_to_transcript)?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(transcripts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cap_head_tail_preserves_utf8_and_both_ends() {
        let s = "a".repeat(200) + &"雪".repeat(50) + &"z".repeat(200);
        let capped = cap_head_tail(&s, 100);
        assert!(capped.starts_with("aaaaa"));
        assert!(capped.ends_with("zzzzz"));
        assert!(capped.contains("bytes elided"));
        assert_eq!(cap_head_tail("short", 100), "short");
    }

    #[test]
    fn upsert_and_batch_lookup_resolve_all_guids() {
        let path = std::env::temp_dir().join(format!("sink-tdb-{}.db", uuid::Uuid::new_v4()));
        let db = TranscriptsDb::open(&path).unwrap();
        let steps = vec![
            ExecutionStep::Thought {
                text: "Checking status".into(),
                ts_ms: 1000,
            },
            ExecutionStep::ToolCall {
                id: "call_1".into(),
                name: "run_command".into(),
                tool_kind: Some("execute".into()),
                title: Some("echo hi".into()),
                summary: Some("Echo hi".into()),
                status: "completed".into(),
                started_at_ms: 1010,
                finished_at_ms: 1060.into(),
                duration_ms: Some(50),
                input: Some("{\"CommandLine\":\"echo hi\"}".into()),
                output: Some("hi".into()),
                exit_code: Some(0),
            },
        ];
        let mut t = Transcript {
            message_guid: "g1".into(),
            chat_guid: "chat1".into(),
            session_id: Some("sess-1".into()),
            prompt_sent: "hello".into(),
            raw_stdout: "world".into(),
            working_dir: "/tmp".into(),
            duration_ms: 250,
            created_at: 1000,
            backend: Some("acp".into()),
            thinking: Some("Checking status\n• run_command: Echo hi\n".into()),
            steps_json: Some(serde_json::to_string(&steps).unwrap()),
            stop_reason: Some("end_turn".into()),
            claude_model: Some("gemini-4-neon-medium".into()),
            tool_calls_count: Some(1),
            ..Default::default()
        };
        let batch = vec!["g1".to_string(), "g2".to_string()];
        let id = db.upsert_transcript(None, &t, &batch).unwrap();

        // Update same row in place (checkpoint -> final)
        t.duration_ms = 500;
        t.raw_stdout = "final answer".into();
        let id2 = db.upsert_transcript(Some(id), &t, &batch).unwrap();
        assert_eq!(id, id2);

        // Both batched GUIDs resolve to the same updated transcript.
        let found = db.get_transcript_by_message_guid("g2").unwrap().unwrap();
        assert_eq!(found.id, Some(id));
        assert_eq!(found.raw_stdout, "final answer");
        assert_eq!(found.duration_ms, 500);
        assert_eq!(found.tool_calls_count, Some(1));

        let summaries = db.get_summaries_for_guids(&batch).unwrap();
        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries["g1"].tool_calls_count, 1);
        assert_eq!(summaries["g2"].duration_ms, 500);

        let _ = std::fs::remove_file(&path);
    }
}
