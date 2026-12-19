//! Statements sent together and answered together: [`Pipeline`] (any statements, each with its
//! own result) and the batch behind `execute_many` (one statement, many parameter sets). The
//! frames and the reading of the replies are shared by the sync and async connections.

use crate::connection::{bind_frame, describe_portal, execute_portal, param_tags, parse_frame};
use crate::connection::{decode_error, QueryResult, Row, StreamState, StreamStep};
use crate::error::{Error, Result};
use crate::types::value::ToSql;
use crate::wire::protocol::{backend, frontend, Frame, Reader, Writer};

/// How many statements go out before their replies are read. Past this, the replies of a long
/// batch could fill the socket while the driver is still writing, and both sides would wait.
pub(crate) const CHUNK: usize = 256;

/// One statement's SQL and its parameters, already rendered.
#[derive(Debug, Clone)]
pub(crate) struct Queued {
    pub(crate) sql: String,
    pub(crate) params: Vec<Option<Vec<u8>>>,
    pub(crate) tags: Vec<u8>,
}

/// A row of parameters, rendered: each value's text (`None` for `NULL`), and the type tags the
/// statement declares for them.
pub(crate) type Encoded = (Vec<Option<Vec<u8>>>, Vec<u8>);

/// Render a row of parameters: each value's text and the type tags the statement declares.
pub(crate) fn encode_params<P: ToSql>(params: &[P]) -> Result<Encoded> {
    let encoded = params
        .iter()
        .map(ToSql::try_to_sql_text)
        .collect::<Result<Vec<_>>>()?;
    let refs: Vec<&dyn ToSql> = params.iter().map(|p| p as &dyn ToSql).collect();
    Ok((encoded, param_tags(&refs)))
}

/// Statements queued to run together. Build it with [`Pipeline::push`], then run it with
/// `Connection::run_pipeline` (or the async twin): every statement is sent, the server answers
/// them in order, and one `Sync` ends each chunk of up to 256 statements.
///
/// When a statement fails, the server skips the rest, and the call returns
/// [`Error::Pipeline`] naming the failed statement, with the results of the ones before it.
/// Inside a transaction, the transaction is failed, as with any other error. Outside one, what
/// the statements before the failure leave depends on the server: from NusaDB 0.1.0-beta.25 on,
/// the statements of one chunk run as one transaction, which the failure rolls back, so none of
/// them is applied (their results still say what each did); older servers commit each statement
/// on its own, so the ones before the failure stay. The driver sends the same messages to both.
/// Run the pipeline inside a transaction for all or nothing on every server, or run the
/// statements one at a time to keep each one that succeeds.
///
/// ```no_run
/// # fn demo(conn: &mut nusadb::Connection) -> nusadb::Result<()> {
/// let mut pipeline = nusadb::Pipeline::new();
/// pipeline
///     .push("INSERT INTO t VALUES ($1)", &[&1_i64])?
///     .push("INSERT INTO t VALUES ($1)", &[&2_i64])?
///     .push("SELECT count(*) FROM t", &[])?;
/// let results = conn.run_pipeline(&pipeline)?;
/// assert_eq!(results.len(), 3);
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Default)]
pub struct Pipeline {
    items: Vec<Queued>,
}

impl Pipeline {
    /// An empty pipeline.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue `sql` with `params` (`$1`, `$2`, ...). The values are rendered now, so a value that
    /// cannot be is an error here rather than half way through the pipeline.
    ///
    /// # Errors
    /// [`Error::Conversion`] when a parameter cannot be rendered.
    pub fn push(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<&mut Self> {
        let (params, tags) = encode_params(params)?;
        self.items.push(Queued {
            sql: sql.to_owned(),
            params,
            tags,
        });
        Ok(self)
    }

    /// How many statements are queued.
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether nothing is queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Drop every queued statement.
    pub fn clear(&mut self) {
        self.items.clear();
    }

    /// The queued statements, a chunk at a time.
    pub(crate) fn chunks(&self) -> std::slice::Chunks<'_, Queued> {
        self.items.chunks(CHUNK)
    }
}

/// The frames of one chunk of a pipeline, ending in `Sync`.
pub(crate) fn pipeline_frames(chunk: &[Queued], binary: bool) -> Vec<u8> {
    let mut out = Vec::new();
    for item in chunk {
        out.extend_from_slice(&parse_frame("", &item.sql, &item.tags));
        out.extend_from_slice(&bind_frame("", "", &item.params, binary));
        out.extend_from_slice(&describe_portal(""));
        out.extend_from_slice(&execute_portal("", 0));
    }
    out.extend_from_slice(&Writer::new().frame(frontend::SYNC));
    out
}

/// Reads the replies to one chunk of a pipeline: a result per statement until one fails.
pub(crate) struct PipelineReader {
    state: StreamState,
    binary: bool,
    results: Vec<QueryResult>,
    failure: Option<Error>,
}

impl PipelineReader {
    pub(crate) fn new(binary: bool) -> Self {
        Self {
            state: StreamState::new(binary),
            binary,
            results: Vec::new(),
            failure: None,
        }
    }

    /// Fold one frame in; `true` at the `ReadyForQuery` that ends the chunk.
    pub(crate) fn push(&mut self, frame: &Frame) -> Result<bool> {
        if frame.kind == backend::READY {
            return Ok(true);
        }
        if self.failure.is_some() {
            // The server skips everything up to the Sync; nothing more should come but its
            // ReadyForQuery, and anything that does is not a result.
            return Ok(false);
        }
        match self.state.push(frame)? {
            StreamStep::More => {}
            StreamStep::Suspended => {
                return Err(Error::Protocol(
                    "a pipelined statement was suspended part way".to_owned(),
                ))
            }
            StreamStep::Complete => {
                let state = std::mem::replace(&mut self.state, StreamState::new(self.binary));
                self.results.push(state.into_result());
            }
            StreamStep::Failed(error) => self.failure = Some(error),
        }
        Ok(false)
    }

    /// The results read, and the error that stopped the chunk, if one did.
    pub(crate) fn finish(self) -> (Vec<QueryResult>, Option<Error>) {
        (self.results, self.failure)
    }
}

/// Finish a pipeline after a chunk: append its results and turn a failure into
/// [`Error::Pipeline`].
pub(crate) fn settle_chunk(
    completed: &mut Vec<QueryResult>,
    results: Vec<QueryResult>,
    failure: Option<Error>,
) -> Result<()> {
    completed.extend(results);
    match failure {
        None => Ok(()),
        Some(error) => Err(Error::Pipeline {
            index: completed.len(),
            source: Box::new(error),
            completed: std::mem::take(completed),
        }),
    }
}

/// One chunk of an `execute_many`: the rows rendered so far, and the error that stopped the
/// rendering (a value that cannot be rendered), if one did.
pub(crate) struct BatchChunk {
    pub(crate) rows: Vec<Encoded>,
    pub(crate) failure: Option<Error>,
}

/// More attempts an `execute_many` that opened its own transaction gets after that transaction
/// lost a write conflict or a deadlock: the server's budget for one statement in autocommit, which
/// each row of such a batch had before the batch ran in a transaction of its own.
pub(crate) const BATCH_RETRIES: u32 = 50;

/// How much rendered parameter data an `execute_many` keeps so it can send its rows again after a
/// conflict. The rows themselves are read once (any iterator will do, also one larger than memory),
/// so a batch past this size is not retried rather than held in memory whole.
pub(crate) const REPLAY_LIMIT: usize = 8 << 20;

/// Whether an `execute_many` that opened its own transaction may run again after `error`: a write
/// conflict or a deadlock. The caller also checks that the transaction is gone.
pub(crate) fn retryable(error: &Error) -> bool {
    matches!(error.code(), Some("40001" | "40P01"))
}

/// How long to wait before retry number `attempt` (1 for the first): a random time below 0.2 ms
/// doubled per attempt and capped at 5 ms, the schedule the server keeps for one statement.
pub(crate) fn retry_pause(attempt: u32) -> std::time::Duration {
    use rand::Rng as _;
    let ceiling = (200_u64 << attempt.min(5)).min(5_000);
    std::time::Duration::from_micros(rand::thread_rng().gen_range(0..ceiling))
}

/// The chunks of an `execute_many`, rendered from its rows when first needed. While the batch is
/// one that may be retried and its rendered rows stay under [`REPLAY_LIMIT`], every chunk is kept,
/// so a retry sends the same rows again; otherwise a chunk is let go once the next one is sent.
pub(crate) struct BatchChunks<I, P> {
    rows: I,
    /// The chunks from number `base` on.
    chunks: Vec<BatchChunk>,
    base: usize,
    kept: usize,
    keep: bool,
    /// The rows are used up, or one could not be rendered.
    done: bool,
    /// The parameter type of a row.
    param: std::marker::PhantomData<fn(&P)>,
}

impl<I, R, P> BatchChunks<I, P>
where
    I: Iterator<Item = R>,
    R: AsRef<[P]>,
    P: ToSql,
{
    pub(crate) fn new(rows: I, keep: bool) -> Self {
        Self {
            rows,
            chunks: Vec::new(),
            base: 0,
            kept: 0,
            keep,
            done: false,
            param: std::marker::PhantomData,
        }
    }

    /// Whether chunk `i` exists, rendering the chunks up to it first.
    pub(crate) fn has(&mut self, i: usize) -> bool {
        while self.base + self.chunks.len() <= i && !self.done {
            match next_batch_chunk(&mut self.rows) {
                Some(chunk) => {
                    self.done = chunk.failure.is_some();
                    self.kept += chunk
                        .rows
                        .iter()
                        .map(|(values, tags)| {
                            tags.len() + values.iter().flatten().map(|v| v.len() + 8).sum::<usize>()
                        })
                        .sum::<usize>();
                    self.keep &= self.kept <= REPLAY_LIMIT;
                    self.chunks.push(chunk);
                }
                None => self.done = true,
            }
        }
        i >= self.base && i < self.base + self.chunks.len()
    }

    /// Chunk `i`, which [`Self::has`] said exists.
    pub(crate) fn get(&mut self, i: usize) -> &mut BatchChunk {
        &mut self.chunks[i - self.base]
    }

    /// Chunk `i` is about to be sent: let the ones before it go unless they are kept for a retry.
    pub(crate) fn sending(&mut self, i: usize) {
        if !self.keep && i > self.base {
            self.chunks.drain(..(i - self.base).min(self.chunks.len()));
            self.base = i;
        }
    }

    /// Whether every chunk sent so far can be sent again.
    pub(crate) fn replayable(&self) -> bool {
        self.keep && self.base == 0
    }
}

/// Render up to [`CHUNK`] rows of parameters from `rows`. A row that cannot be rendered ends the
/// chunk (and the batch), so a pipeline is never left half sent.
pub(crate) fn next_batch_chunk<I, R, P>(rows: &mut I) -> Option<BatchChunk>
where
    I: Iterator<Item = R>,
    R: AsRef<[P]>,
    P: ToSql,
{
    let mut chunk = BatchChunk {
        rows: Vec::new(),
        failure: None,
    };
    for row in rows.by_ref() {
        match encode_params(row.as_ref()) {
            Ok(encoded) => chunk.rows.push(encoded),
            Err(e) => {
                chunk.failure = Some(e);
                return Some(chunk);
            }
        }
        if chunk.rows.len() == CHUNK {
            break;
        }
    }
    (!chunk.rows.is_empty()).then_some(chunk)
}

/// The frames that run `sql` through the unnamed statement with no parameters: the `BEGIN` and
/// `COMMIT` of an `execute_many` that brings its own transaction. Sent with its first and last
/// chunks, they cost no round trip; a failing row makes the server skip the `COMMIT`.
fn control_frames(sql: &str) -> Vec<u8> {
    let mut out = parse_frame("", sql, &[]);
    out.extend_from_slice(&bind_frame("", "", &[], false));
    out.extend_from_slice(&execute_portal("", 0));
    out
}

/// The frames that run `sql` once per row, ending in `Sync`, opened by a `BEGIN` when `begin` and
/// closed by a `COMMIT` when `commit`. The statement is parsed again only when a row's parameter
/// types differ from the row before (a `NULL` among numbers, say).
pub(crate) fn batch_frames(sql: &str, rows: &[Encoded], begin: bool, commit: bool) -> Vec<u8> {
    let mut out = if begin {
        control_frames("BEGIN")
    } else {
        Vec::new()
    };
    let mut parsed: Option<&[u8]> = None;
    for (params, tags) in rows {
        if parsed != Some(tags.as_slice()) {
            out.extend_from_slice(&parse_frame("", sql, tags));
            parsed = Some(tags);
        }
        out.extend_from_slice(&bind_frame("", "", params, false));
        out.extend_from_slice(&execute_portal("", 0));
    }
    if commit {
        out.extend_from_slice(&control_frames("COMMIT"));
    }
    out.extend_from_slice(&Writer::new().frame(frontend::SYNC));
    out
}

/// Reads the replies to one chunk of an `execute_many`: the affected rows, and the first error.
#[derive(Default)]
pub(crate) struct BatchReader {
    pub(crate) affected: u64,
    pub(crate) failure: Option<Error>,
}

impl BatchReader {
    /// Fold one frame in; `true` at the `ReadyForQuery` that ends the chunk.
    pub(crate) fn push(&mut self, frame: &Frame) -> Result<bool> {
        match frame.kind {
            backend::READY => return Ok(true),
            backend::COMMAND_COMPLETE => {
                let tag = Reader::new(&frame.payload).str()?;
                self.affected += crate::connection::copy_count(&tag);
            }
            backend::ERROR => {
                if self.failure.is_none() {
                    self.failure = Some(decode_error(&frame.payload));
                }
            }
            // A statement that returns rows (`RETURNING`) sends them; a batch only counts.
            backend::DATA_ROW
            | backend::ROW_DESCRIPTION
            | backend::ROW_DESCRIPTION_TYPED
            | backend::PARSE_COMPLETE
            | backend::BIND_COMPLETE
            | backend::NO_DATA => {}
            other => {
                return Err(Error::Protocol(format!(
                    "unexpected message {:?} in a batch",
                    other as char
                )))
            }
        }
        Ok(false)
    }
}

impl StreamState {
    /// Everything read for one statement, as its result.
    pub(crate) fn into_result(self) -> QueryResult {
        let rows: Vec<Row> = self.buffered.into_iter().collect();
        QueryResult {
            columns: self.columns.as_ref().clone(),
            column_types: self.types,
            rows,
            tag: self.tag.unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(kind: u8, payload: Vec<u8>) -> Frame {
        Frame { kind, payload }
    }

    fn complete(tag: &str) -> Frame {
        frame(backend::COMMAND_COMPLETE, Writer::new().str(tag).payload())
    }

    fn error(code: &str) -> Frame {
        frame(
            backend::ERROR,
            Writer::new().str(code).str("boom").payload(),
        )
    }

    #[test]
    fn a_batch_reparses_only_when_the_types_change() {
        let rows = vec![
            (vec![Some(b"1".to_vec())], vec![2]),
            (vec![Some(b"2".to_vec())], vec![2]),
            (vec![None], vec![]),
            (vec![Some(b"3".to_vec())], vec![2]),
        ];
        let frames = batch_frames("INSERT INTO t VALUES ($1)", &rows, false, false);
        let kinds: Vec<u8> = {
            let mut kinds = Vec::new();
            let mut at = 0;
            while at < frames.len() {
                kinds.push(frames[at]);
                let len = u32::from_be_bytes([
                    frames[at + 1],
                    frames[at + 2],
                    frames[at + 3],
                    frames[at + 4],
                ]) as usize;
                at += len;
            }
            kinds
        };
        assert_eq!(kinds, b"PBEBEPBEPBEY");
    }

    #[test]
    fn a_batch_of_its_own_opens_and_commits_inside_its_chunks() {
        let rows = vec![(vec![Some(b"1".to_vec())], vec![2])];
        let kinds = |frames: &[u8]| {
            let mut out = Vec::new();
            let mut at = 0;
            while at < frames.len() {
                out.push(frames[at]);
                at += u32::from_be_bytes([
                    frames[at + 1],
                    frames[at + 2],
                    frames[at + 3],
                    frames[at + 4],
                ]) as usize;
            }
            out
        };
        assert_eq!(kinds(&batch_frames("I", &rows, true, false)), b"PBEPBEY");
        assert_eq!(kinds(&batch_frames("I", &rows, false, true)), b"PBEPBEY");
        assert_eq!(kinds(&batch_frames("I", &rows, true, true)), b"PBEPBEPBEY");
        let both = batch_frames("I", &rows, true, true);
        let text = String::from_utf8_lossy(&both);
        let begin = text.find("BEGIN").unwrap();
        let commit = text.find("COMMIT").unwrap();
        assert!(begin < commit, "BEGIN first, COMMIT last");
    }

    #[test]
    fn a_batch_counts_every_statement_and_keeps_the_first_error() {
        let mut reader = BatchReader::default();
        for f in [
            frame(backend::PARSE_COMPLETE, vec![]),
            complete("INSERT 1"),
            complete("INSERT 2"),
            error("23505"),
            error("XX000"),
        ] {
            assert!(!reader.push(&f).unwrap());
        }
        assert!(reader.push(&frame(backend::READY, b"I".to_vec())).unwrap());
        assert_eq!(reader.affected, 3);
        assert_eq!(reader.failure.unwrap().code(), Some("23505"));
    }

    #[test]
    fn a_pipeline_names_the_statement_that_failed() {
        let mut reader = PipelineReader::new(false);
        for f in [
            frame(backend::PARSE_COMPLETE, vec![]),
            frame(backend::NO_DATA, vec![]),
            complete("INSERT 1"),
            error("42601"),
        ] {
            assert!(!reader.push(&f).unwrap());
        }
        assert!(reader.push(&frame(backend::READY, b"I".to_vec())).unwrap());
        let (results, failure) = reader.finish();
        let mut completed = vec![QueryResult {
            columns: vec![],
            column_types: vec![],
            rows: vec![],
            tag: "SET".to_owned(),
        }];
        let err = settle_chunk(&mut completed, results, failure).unwrap_err();
        match err {
            Error::Pipeline {
                index,
                source,
                completed,
            } => {
                assert_eq!(index, 2, "two statements finished before it");
                assert_eq!(source.code(), Some("42601"));
                assert_eq!(completed.len(), 2);
                assert_eq!(completed[1].tag, "INSERT 1");
            }
            other => panic!("{other:?}"),
        }
    }
}
