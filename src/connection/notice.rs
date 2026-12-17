//! Notices: messages the server sends alongside a reply, or while the connection is idle, that do
//! not fail the statement (a warning, a note about an implicit action, a `RAISE NOTICE`). Protocol
//! 1.3; an older server sends none.

use std::collections::VecDeque;
use std::fmt;

use crate::error::Result;
use crate::wire::protocol::Reader;

/// A notice from the server: `NoticeResponse` (`N`), `[severity:Str][code:Str][message:Str]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    /// How serious it is (`WARNING`, `NOTICE`, `INFO`, ...).
    pub severity: String,
    /// The 5-character SQLSTATE (`01000` for a plain warning, `00000` for a note).
    pub code: String,
    /// The human-readable text.
    pub message: String,
}

impl fmt::Display for Notice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} [{}]: {}", self.severity, self.code, self.message)
    }
}

/// A function that receives every notice as it arrives, set with `set_notice_handler`. `Send` and
/// `Sync` so the connection holding it stays both.
pub type NoticeHandler = Box<dyn FnMut(&Notice) + Send + Sync>;

/// Where a connection's notices go: to the handler when one is set, otherwise into a queue that
/// `notices()` drains.
#[derive(Default)]
pub(crate) struct NoticeSink {
    queue: VecDeque<Notice>,
    handler: Option<NoticeHandler>,
}

impl NoticeSink {
    pub(crate) fn deliver(&mut self, notice: Notice) {
        match self.handler.as_mut() {
            Some(handler) => handler(&notice),
            None => self.queue.push_back(notice),
        }
    }

    pub(crate) fn drain(&mut self) -> Vec<Notice> {
        self.queue.drain(..).collect()
    }

    pub(crate) fn set_handler(&mut self, handler: Option<NoticeHandler>) {
        self.handler = handler;
    }

    /// Forget queued notices and the handler (a pool hands the connection to someone else).
    pub(crate) fn reset(&mut self) {
        self.queue.clear();
        self.handler = None;
    }
}

/// Decode a `NoticeResponse` payload.
pub(crate) fn decode_notice(payload: &[u8]) -> Result<Notice> {
    let mut r = Reader::new(payload);
    Ok(Notice {
        severity: r.str()?,
        code: r.str()?,
        message: r.str()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn send_and_sync<T: Send + Sync>() {}

    #[test]
    fn connections_stay_send_and_sync() {
        send_and_sync::<crate::Connection>();
        send_and_sync::<crate::Pool>();
        send_and_sync::<crate::Error>();
        send_and_sync::<crate::Pipeline>();
        #[cfg(feature = "async")]
        {
            send_and_sync::<crate::AsyncConnection>();
            send_and_sync::<crate::AsyncClient>();
            send_and_sync::<crate::AsyncPool>();
        }
    }
    use crate::wire::protocol::Writer;
    use std::sync::{Arc, Mutex};

    #[test]
    fn notices_queue_until_a_handler_takes_them() {
        let payload = Writer::new()
            .str("WARNING")
            .str("01000")
            .str("careful")
            .payload();
        let notice = decode_notice(&payload).unwrap();
        assert_eq!(notice.to_string(), "WARNING [01000]: careful");
        assert!(decode_notice(&payload[..6]).is_err());

        let mut sink = NoticeSink::default();
        sink.deliver(notice.clone());
        assert_eq!(sink.drain(), vec![notice.clone()]);
        assert!(sink.drain().is_empty());

        let seen = Arc::new(Mutex::new(Vec::new()));
        let into = Arc::clone(&seen);
        sink.set_handler(Some(Box::new(move |n| {
            into.lock().unwrap().push(n.clone())
        })));
        sink.deliver(notice.clone());
        assert_eq!(*seen.lock().unwrap(), vec![notice.clone()]);
        assert!(
            sink.drain().is_empty(),
            "a handled notice is not queued as well"
        );
        sink.reset();
        sink.deliver(notice);
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "the handler is gone after a reset"
        );
        assert_eq!(sink.drain().len(), 1);
    }
}
