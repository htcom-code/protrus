//! Request-owned database transaction lifecycle.
//!
//! This deliberately contains no driver or connection string. A future SQLx adapter implements
//! `DbExecutor`; component/runtime code only owns opaque transaction handles for one request.

use super::component_host::CancellationToken;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbFailure {
    pub code: String,
    pub message: String,
}

impl DbFailure {
    pub fn new(code: &str, message: &str) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TransactionId(u64);

impl TransactionId {
    pub(crate) fn from_rep(rep: u32) -> Self {
        Self(u64::from(rep))
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

/// Host policy for a module/request pair. The allowed scope set is host configuration, never a
/// guest-provided DSN or credential.
#[derive(Clone, Debug)]
pub struct DbPolicy {
    pub allowed_scopes: BTreeSet<String>,
    pub max_open_transactions: usize,
    pub max_statement_bytes: usize,
    pub max_parameter_bytes: usize,
    pub max_result_bytes: usize,
}

impl Default for DbPolicy {
    fn default() -> Self {
        Self {
            allowed_scopes: BTreeSet::new(),
            max_open_transactions: 1,
            max_statement_bytes: 16 * 1024,
            max_parameter_bytes: 64 * 1024,
            max_result_bytes: 1024 * 1024,
        }
    }
}

/// Driver boundary for an explicitly allow-listed database scope. Implementations own pools and
/// credentials; neither escapes through this API.
pub trait DbExecutor: Send + Sync {
    fn begin(&self, scope: &str) -> Result<Box<dyn DbTransaction>, DbFailure>;
}

/// Opaque transaction owned by one `RequestDbSession`.
pub trait DbTransaction: Send {
    fn query(&mut self, statement: &str, parameters: &[u8]) -> Result<Vec<u8>, DbFailure>;
    fn commit(&mut self) -> Result<(), DbFailure>;
    fn rollback(&mut self) -> Result<(), DbFailure>;
}

/// Object-safe async driver boundary for the async component host. Implementations may own SQLx
/// pools, but futures keep all driver types outside this crate's public WIT/runtime surface.
pub type DbFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, DbFailure>> + Send + 'a>>;

pub trait AsyncDbExecutor: Send + Sync {
    fn begin(&self, scope: &str) -> DbFuture<'_, Box<dyn AsyncDbTransaction>>;
}

pub trait AsyncDbTransaction: Send {
    fn query(&mut self, statement: &str, parameters: &[u8]) -> DbFuture<'_, Vec<u8>>;
    fn commit(&mut self) -> DbFuture<'_, ()>;
    fn rollback(&mut self) -> DbFuture<'_, ()>;
}

/// Async counterpart to [`RequestDbSession`]. Unlike the synchronous session its finalizer must
/// be awaited by the invocation owner, because a database rollback can itself perform I/O. The
/// component host calls [`Self::finish`] after every export return or trap; guest resource drop
/// calls [`Self::rollback`] earlier when possible.
pub struct AsyncRequestDbSession {
    executor: Arc<dyn AsyncDbExecutor>,
    policy: DbPolicy,
    cancellation: CancellationToken,
    transactions: BTreeMap<TransactionId, Box<dyn AsyncDbTransaction>>,
    next_id: u64,
}

impl AsyncRequestDbSession {
    pub fn new(
        executor: Arc<dyn AsyncDbExecutor>,
        policy: DbPolicy,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            executor,
            policy,
            cancellation,
            transactions: BTreeMap::new(),
            next_id: 1,
        }
    }

    pub async fn begin(&mut self, scope: &str) -> Result<TransactionId, DbFailure> {
        self.ensure_active()?;
        if !self.policy.allowed_scopes.contains(scope) {
            return Err(DbFailure::new(
                "scope_forbidden",
                "database scope is not granted",
            ));
        }
        if self.transactions.len() >= self.policy.max_open_transactions {
            return Err(DbFailure::new(
                "transaction_quota_exceeded",
                "open transaction quota exceeded",
            ));
        }
        let transaction = self
            .cancellation
            .await_or_cancel(self.executor.begin(scope))
            .await?;
        self.ensure_active()?;
        let id = TransactionId(self.next_id);
        self.next_id = self.next_id.saturating_add(1);
        self.transactions.insert(id, transaction);
        Ok(id)
    }

    pub async fn query(
        &mut self,
        id: TransactionId,
        statement: &str,
        parameters: &[u8],
    ) -> Result<Vec<u8>, DbFailure> {
        self.ensure_active()?;
        if statement.len() > self.policy.max_statement_bytes {
            return Err(DbFailure::new(
                "statement_too_large",
                "statement exceeds host limit",
            ));
        }
        if parameters.len() > self.policy.max_parameter_bytes {
            return Err(DbFailure::new(
                "parameters_too_large",
                "parameters exceed host limit",
            ));
        }
        let cancellation = self.cancellation.clone();
        let transaction = self
            .transactions
            .get_mut(&id)
            .ok_or_else(|| DbFailure::new("transaction_not_found", "transaction is closed"))?;
        let result = cancellation
            .await_or_cancel(transaction.query(statement, parameters))
            .await?;
        self.ensure_active()?;
        if result.len() > self.policy.max_result_bytes {
            return Err(DbFailure::new(
                "result_too_large",
                "query result exceeds host limit",
            ));
        }
        Ok(result)
    }

    pub async fn commit(&mut self, id: TransactionId) -> Result<(), DbFailure> {
        self.ensure_active()?;
        let cancellation = self.cancellation.clone();
        let mut transaction = self
            .transactions
            .remove(&id)
            .ok_or_else(|| DbFailure::new("transaction_not_found", "transaction is closed"))?;
        cancellation.await_or_cancel(transaction.commit()).await
    }

    pub async fn rollback(&mut self, id: TransactionId) -> Result<(), DbFailure> {
        let mut transaction = self
            .transactions
            .remove(&id)
            .ok_or_else(|| DbFailure::new("transaction_not_found", "transaction is closed"))?;
        transaction.rollback().await
    }

    /// Roll back every handle left by a return, trap, cancellation, or drain. All handles are
    /// removed before awaiting so a failed driver rollback cannot strand a capability.
    pub async fn finish(&mut self) -> Vec<DbFailure> {
        let transactions = std::mem::take(&mut self.transactions);
        let mut failures = Vec::new();
        for mut transaction in transactions.into_values() {
            if let Err(error) = transaction.rollback().await {
                failures.push(error);
            }
        }
        failures
    }

    pub fn open_transactions(&self) -> usize {
        self.transactions.len()
    }

    fn ensure_active(&self) -> Result<(), DbFailure> {
        if self.cancellation.is_cancelled() {
            Err(DbFailure::new(
                "cancelled",
                "invocation cancellation is active",
            ))
        } else {
            Ok(())
        }
    }
}

/// Owns all DB resources for exactly one invocation. A successful commit consumes the handle;
/// every remaining handle is rolled back by `finish` or, defensively, by `Drop`.
pub struct RequestDbSession {
    executor: Arc<dyn DbExecutor>,
    policy: DbPolicy,
    cancellation: CancellationToken,
    transactions: BTreeMap<TransactionId, Box<dyn DbTransaction>>,
    next_id: u64,
}

impl RequestDbSession {
    pub fn new(
        executor: Arc<dyn DbExecutor>,
        policy: DbPolicy,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            executor,
            policy,
            cancellation,
            transactions: BTreeMap::new(),
            next_id: 1,
        }
    }

    pub fn begin(&mut self, scope: &str) -> Result<TransactionId, DbFailure> {
        self.ensure_active()?;
        if !self.policy.allowed_scopes.contains(scope) {
            return Err(DbFailure::new(
                "scope_forbidden",
                "database scope is not granted",
            ));
        }
        if self.transactions.len() >= self.policy.max_open_transactions {
            return Err(DbFailure::new(
                "transaction_quota_exceeded",
                "open transaction quota exceeded",
            ));
        }
        let transaction = self.executor.begin(scope)?;
        let id = TransactionId(self.next_id);
        self.next_id = self.next_id.saturating_add(1);
        self.transactions.insert(id, transaction);
        Ok(id)
    }

    pub fn query(
        &mut self,
        id: TransactionId,
        statement: &str,
        parameters: &[u8],
    ) -> Result<Vec<u8>, DbFailure> {
        self.ensure_active()?;
        if statement.len() > self.policy.max_statement_bytes {
            return Err(DbFailure::new(
                "statement_too_large",
                "statement exceeds host limit",
            ));
        }
        if parameters.len() > self.policy.max_parameter_bytes {
            return Err(DbFailure::new(
                "parameters_too_large",
                "parameters exceed host limit",
            ));
        }
        let transaction = self
            .transactions
            .get_mut(&id)
            .ok_or_else(|| DbFailure::new("transaction_not_found", "transaction is closed"))?;
        let result = transaction.query(statement, parameters)?;
        if result.len() > self.policy.max_result_bytes {
            return Err(DbFailure::new(
                "result_too_large",
                "query result exceeds host limit",
            ));
        }
        Ok(result)
    }

    /// Commit always closes the capability handle, even when the driver reports a commit error.
    /// That prevents a guest from retrying an unknown transaction outcome through the same handle.
    pub fn commit(&mut self, id: TransactionId) -> Result<(), DbFailure> {
        self.ensure_active()?;
        let mut transaction = self
            .transactions
            .remove(&id)
            .ok_or_else(|| DbFailure::new("transaction_not_found", "transaction is closed"))?;
        transaction.commit()
    }

    pub fn rollback(&mut self, id: TransactionId) -> Result<(), DbFailure> {
        let mut transaction = self
            .transactions
            .remove(&id)
            .ok_or_else(|| DbFailure::new("transaction_not_found", "transaction is closed"))?;
        transaction.rollback()
    }

    /// Request finalization path. It attempts every rollback and reports failures after all
    /// handles are removed, so a faulty driver cannot strand later transactions.
    pub fn finish(&mut self) -> Vec<DbFailure> {
        let transactions = std::mem::take(&mut self.transactions);
        transactions
            .into_values()
            .filter_map(|mut transaction| transaction.rollback().err())
            .collect()
    }

    pub fn open_transactions(&self) -> usize {
        self.transactions.len()
    }

    fn ensure_active(&self) -> Result<(), DbFailure> {
        if self.cancellation.is_cancelled() {
            Err(DbFailure::new(
                "cancelled",
                "invocation cancellation is active",
            ))
        } else {
            Ok(())
        }
    }
}

impl Drop for RequestDbSession {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct Recorder {
        events: Arc<Mutex<Vec<String>>>,
    }

    impl DbExecutor for Recorder {
        fn begin(&self, scope: &str) -> Result<Box<dyn DbTransaction>, DbFailure> {
            self.events.lock().unwrap().push(format!("begin:{scope}"));
            Ok(Box::new(RecordedTransaction {
                events: self.events.clone(),
            }))
        }
    }

    struct RecordedTransaction {
        events: Arc<Mutex<Vec<String>>>,
    }

    impl DbTransaction for RecordedTransaction {
        fn query(&mut self, statement: &str, _parameters: &[u8]) -> Result<Vec<u8>, DbFailure> {
            self.events
                .lock()
                .unwrap()
                .push(format!("query:{statement}"));
            Ok(b"[]".to_vec())
        }

        fn commit(&mut self) -> Result<(), DbFailure> {
            self.events.lock().unwrap().push("commit".into());
            Ok(())
        }

        fn rollback(&mut self) -> Result<(), DbFailure> {
            self.events.lock().unwrap().push("rollback".into());
            Ok(())
        }
    }

    fn policy() -> DbPolicy {
        DbPolicy {
            allowed_scopes: ["orders".into()].into(),
            ..DbPolicy::default()
        }
    }

    #[test]
    fn request_finish_rolls_back_all_uncommitted_transactions() {
        let recorder = Arc::new(Recorder::default());
        let events = recorder.events.clone();
        let mut session =
            RequestDbSession::new(recorder.clone(), policy(), CancellationToken::default());
        let transaction = session.begin("orders").unwrap();
        session.query(transaction, "select 1", b"[]").unwrap();
        assert!(session.finish().is_empty());
        assert_eq!(session.open_transactions(), 0);
        assert_eq!(
            *events.lock().unwrap(),
            vec!["begin:orders", "query:select 1", "rollback"]
        );
    }

    #[test]
    fn commit_consumes_handle_and_drop_rolls_back_the_rest() {
        let recorder = Arc::new(Recorder::default());
        let events = recorder.events.clone();
        {
            let mut session =
                RequestDbSession::new(recorder.clone(), policy(), CancellationToken::default());
            let transaction = session.begin("orders").unwrap();
            session.commit(transaction).unwrap();
            assert_eq!(
                session.commit(transaction).unwrap_err().code,
                "transaction_not_found"
            );
            let _uncommitted = session.begin("orders").unwrap();
        }
        assert_eq!(
            *events.lock().unwrap(),
            vec!["begin:orders", "commit", "begin:orders", "rollback"]
        );
    }

    #[test]
    fn scope_quota_and_cancellation_are_enforced_before_driver_access() {
        let recorder = Arc::new(Recorder::default());
        let events = recorder.events.clone();
        let cancellation = CancellationToken::default();
        let mut session = RequestDbSession::new(recorder.clone(), policy(), cancellation.clone());
        assert_eq!(session.begin("other").unwrap_err().code, "scope_forbidden");
        let _transaction = session.begin("orders").unwrap();
        assert_eq!(
            session.begin("orders").unwrap_err().code,
            "transaction_quota_exceeded"
        );
        cancellation.cancel();
        assert_eq!(
            session
                .query(TransactionId(1), "select 1", b"[]")
                .unwrap_err()
                .code,
            "cancelled"
        );
        assert_eq!(*events.lock().unwrap(), vec!["begin:orders"]);
    }

    #[derive(Default)]
    struct AsyncRecorder {
        events: Arc<Mutex<Vec<String>>>,
    }

    impl AsyncDbExecutor for AsyncRecorder {
        fn begin(&self, scope: &str) -> DbFuture<'_, Box<dyn AsyncDbTransaction>> {
            let events = self.events.clone();
            let scope = scope.to_owned();
            Box::pin(async move {
                events.lock().unwrap().push(format!("begin:{scope}"));
                Ok(Box::new(AsyncRecordedTransaction { events }) as Box<dyn AsyncDbTransaction>)
            })
        }
    }

    struct AsyncRecordedTransaction {
        events: Arc<Mutex<Vec<String>>>,
    }

    impl AsyncDbTransaction for AsyncRecordedTransaction {
        fn query(&mut self, statement: &str, _parameters: &[u8]) -> DbFuture<'_, Vec<u8>> {
            let events = self.events.clone();
            let statement = statement.to_owned();
            Box::pin(async move {
                events.lock().unwrap().push(format!("query:{statement}"));
                Ok(b"[]".to_vec())
            })
        }

        fn commit(&mut self) -> DbFuture<'_, ()> {
            let events = self.events.clone();
            Box::pin(async move {
                events.lock().unwrap().push("commit".into());
                Ok(())
            })
        }

        fn rollback(&mut self) -> DbFuture<'_, ()> {
            let events = self.events.clone();
            Box::pin(async move {
                events.lock().unwrap().push("rollback".into());
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn async_finish_rolls_back_all_uncommitted_transactions() {
        let recorder = Arc::new(AsyncRecorder::default());
        let events = recorder.events.clone();
        let mut session =
            AsyncRequestDbSession::new(recorder, policy(), CancellationToken::default());
        let transaction = session.begin("orders").await.unwrap();
        session.query(transaction, "select 1", b"[]").await.unwrap();
        assert!(session.finish().await.is_empty());
        assert_eq!(session.open_transactions(), 0);
        assert_eq!(
            *events.lock().unwrap(),
            vec!["begin:orders", "query:select 1", "rollback"]
        );
    }

    #[tokio::test]
    async fn async_commit_consumes_handle_and_cancellation_blocks_driver_access() {
        let recorder = Arc::new(AsyncRecorder::default());
        let events = recorder.events.clone();
        let cancellation = CancellationToken::default();
        let mut session = AsyncRequestDbSession::new(recorder, policy(), cancellation.clone());
        let transaction = session.begin("orders").await.unwrap();
        session.commit(transaction).await.unwrap();
        assert_eq!(
            session.commit(transaction).await.unwrap_err().code,
            "transaction_not_found"
        );
        cancellation.cancel();
        assert_eq!(session.begin("orders").await.unwrap_err().code, "cancelled");
        assert!(session.finish().await.is_empty());
        assert_eq!(*events.lock().unwrap(), vec!["begin:orders", "commit"]);
    }

    struct PendingExecutor;

    impl AsyncDbExecutor for PendingExecutor {
        fn begin(&self, _scope: &str) -> DbFuture<'_, Box<dyn AsyncDbTransaction>> {
            Box::pin(std::future::pending())
        }
    }

    #[tokio::test]
    async fn async_begin_is_woken_and_cancelled_while_driver_io_is_pending() {
        let cancellation = CancellationToken::default();
        let session =
            AsyncRequestDbSession::new(Arc::new(PendingExecutor), policy(), cancellation.clone());
        let task = tokio::spawn(async move {
            let mut session = session;
            session.begin("orders").await
        });
        tokio::task::yield_now().await;
        cancellation.cancel();
        assert_eq!(task.await.unwrap().unwrap_err().code, "cancelled");
    }
}
