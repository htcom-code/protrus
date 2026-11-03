use crate::component_host::CancellationToken;
use crate::debug_session::PauseClock;
use std::time::Instant;

pub const MAX_STREAM_CHUNK_BYTES: usize = 16 * 1024;
pub const DEFAULT_STREAM_TOTAL_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamChunk {
    pub sequence: u64,
    pub bytes: Vec<u8>,
    pub eof: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamFailure {
    pub code: &'static str,
    pub message: String,
}

pub trait StreamProducer: Send {
    fn read(&mut self, credit: usize) -> Result<Option<Vec<u8>>, StreamFailure>;
    fn close(&mut self) -> Result<(), StreamFailure>;
}

/// Invocation-bound pull reader. Reads consume explicit byte credit, are sequenced, and are
/// bounded by chunk size, total bytes, cancellation, and an absolute deadline.
pub struct PullStreamReader {
    producer: Box<dyn StreamProducer>,
    cancellation: CancellationToken,
    deadline: Instant,
    /// Time the request spent stopped in a debug session moves the deadline back (design 17 §5.3).
    paused: Option<PauseClock>,
    max_chunk_bytes: usize,
    max_total_bytes: usize,
    total_bytes: usize,
    next_sequence: u64,
    closed: bool,
}

impl PullStreamReader {
    pub fn new(
        mut producer: Box<dyn StreamProducer>,
        cancellation: CancellationToken,
        deadline: Instant,
        max_chunk_bytes: usize,
        max_total_bytes: usize,
    ) -> Result<Self, StreamFailure> {
        if max_chunk_bytes == 0 || max_total_bytes == 0 || max_chunk_bytes > max_total_bytes {
            let _ = producer.close();
            return Err(StreamFailure {
                code: "invalid_limits",
                message: "stream limits must be positive and chunk limit cannot exceed total limit"
                    .into(),
            });
        }
        Ok(Self {
            producer,
            cancellation,
            deadline,
            paused: None,
            max_chunk_bytes,
            max_total_bytes,
            total_bytes: 0,
            next_sequence: 0,
            closed: false,
        })
    }

    /// Counts only the time the request runs against the deadline, not the time `clock` says it
    /// was stopped at a breakpoint.
    pub(crate) fn with_pause_clock(mut self, clock: Option<PauseClock>) -> Self {
        self.paused = clock;
        self
    }

    fn deadline_elapsed(&self) -> bool {
        let stopped = self
            .paused
            .as_ref()
            .map(|clock| clock.paused().0)
            .unwrap_or_default();
        Instant::now() >= self.deadline + stopped
    }

    pub fn read(&mut self, credit: usize) -> Result<StreamChunk, StreamFailure> {
        if self.closed {
            return Err(StreamFailure {
                code: "closed",
                message: "stream is already closed".into(),
            });
        }
        if credit == 0 || credit > self.max_chunk_bytes {
            self.close_once()?;
            return Err(StreamFailure {
                code: "invalid_credit",
                message: "read credit is outside the configured chunk bound".into(),
            });
        }
        if self.cancellation.is_cancelled() {
            self.close_once()?;
            return Err(StreamFailure {
                code: "cancelled",
                message: "invocation was cancelled".into(),
            });
        }
        if self.deadline_elapsed() {
            self.close_once()?;
            return Err(StreamFailure {
                code: "deadline",
                message: "stream deadline elapsed".into(),
            });
        }
        let bytes = match self.producer.read(credit) {
            Ok(bytes) => bytes,
            Err(error) => {
                let _ = self.close_once();
                return Err(error);
            }
        };
        let Some(bytes) = bytes else {
            self.close_once()?;
            return Ok(StreamChunk {
                sequence: self.next_sequence,
                bytes: Vec::new(),
                eof: true,
            });
        };
        if bytes.len() > credit
            || bytes.len() > self.max_chunk_bytes
            || self.total_bytes.saturating_add(bytes.len()) > self.max_total_bytes
        {
            self.close_once()?;
            return Err(StreamFailure {
                code: "limit_exceeded",
                message: "producer exceeded stream credit or total byte limit".into(),
            });
        }
        self.total_bytes += bytes.len();
        let sequence = self.next_sequence;
        self.next_sequence = match self.next_sequence.checked_add(1) {
            Some(sequence) => sequence,
            None => {
                let _ = self.close_once();
                return Err(StreamFailure {
                    code: "sequence_overflow",
                    message: "stream sequence exhausted".into(),
                });
            }
        };
        Ok(StreamChunk {
            sequence,
            bytes,
            eof: false,
        })
    }

    pub fn close(&mut self) -> Result<(), StreamFailure> {
        self.close_once()
    }

    fn close_once(&mut self) -> Result<(), StreamFailure> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.producer.close()
    }
}

impl Drop for PullStreamReader {
    fn drop(&mut self) {
        let _ = self.close_once();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct BytesProducer {
        bytes: Vec<u8>,
        offset: usize,
        closes: Arc<AtomicUsize>,
    }
    impl StreamProducer for BytesProducer {
        fn read(&mut self, credit: usize) -> Result<Option<Vec<u8>>, StreamFailure> {
            if self.offset == self.bytes.len() {
                return Ok(None);
            }
            let end = (self.offset + credit).min(self.bytes.len());
            let result = self.bytes[self.offset..end].to_vec();
            self.offset = end;
            Ok(Some(result))
        }
        fn close(&mut self) -> Result<(), StreamFailure> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    fn reader(bytes: &[u8], closes: Arc<AtomicUsize>) -> PullStreamReader {
        PullStreamReader::new(
            Box::new(BytesProducer {
                bytes: bytes.to_vec(),
                offset: 0,
                closes,
            }),
            CancellationToken::default(),
            Instant::now() + std::time::Duration::from_secs(2),
            4,
            8,
        )
        .unwrap()
    }

    #[test]
    fn pull_stream_obeys_credit_sequence_eof_and_closes_once() {
        let closes = Arc::new(AtomicUsize::new(0));
        let mut reader = reader(b"abcdef", closes.clone());
        assert_eq!(
            reader.read(4).unwrap(),
            StreamChunk {
                sequence: 0,
                bytes: b"abcd".to_vec(),
                eof: false
            }
        );
        assert_eq!(
            reader.read(4).unwrap(),
            StreamChunk {
                sequence: 1,
                bytes: b"ef".to_vec(),
                eof: false
            }
        );
        assert!(reader.read(4).unwrap().eof);
        reader.close().unwrap();
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn invalid_credit_and_drop_close_once() {
        let closes = Arc::new(AtomicUsize::new(0));
        let mut reader = reader(b"data", closes.clone());
        assert_eq!(reader.read(0).unwrap_err().code, "invalid_credit");
        drop(reader);
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn time_stopped_at_a_breakpoint_does_not_count_against_the_deadline() {
        let clock = PauseClock::default();
        let mut reader = PullStreamReader::new(
            Box::new(BytesProducer {
                bytes: b"abcdef".to_vec(),
                offset: 0,
                closes: Arc::new(AtomicUsize::new(0)),
            }),
            CancellationToken::default(),
            Instant::now() + std::time::Duration::from_millis(50),
            4,
            8,
        )
        .unwrap()
        .with_pause_clock(Some(clock.clone()));
        clock.pause();
        std::thread::sleep(std::time::Duration::from_millis(100));
        clock.resume();
        assert_eq!(reader.read(4).unwrap().bytes, b"abcd");
        std::thread::sleep(std::time::Duration::from_millis(60));
        assert_eq!(reader.read(4).unwrap_err().code, "deadline");
    }
}
