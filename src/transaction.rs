//! Borrowed transactions with explicit asynchronous completion.

use std::ops::{Deref, DerefMut};

use crate::operation::Operation;
use crate::{Client, Error, ExecuteOptions, Result};

pub use mssql_tds::message::transaction_management::TransactionIsolationLevel;

/// A transaction borrowing one client until explicit commit or rollback.
///
/// Query, streaming, prepared and bulk methods are available through the
/// borrowed [`Client`]. Do not issue raw transaction-control SQL or reset the
/// session while using this guard.
///
/// Dropping an unfinished guard, including a dropped commit/rollback future,
/// marks the client dead. No asynchronous rollback runs in `Drop`: discard the
/// client promptly so SQL Server can roll back when the connection closes.
/// A pool rejects the retired connection instead of lending it to another caller.
/// A failed commit has an unknown outcome and must not be automatically retried.
///
/// ```rust,no_run
/// use mssql_tiberius_bridge::{Client, Result, TransactionIsolationLevel};
///
/// # async fn example(client: &mut Client) -> Result<()> {
/// let mut tx = client.begin_transaction(TransactionIsolationLevel::ReadCommitted).await?;
/// tx.execute("INSERT INTO items (id) VALUES (@P1)", &[&42i32]).await?;
/// tx.commit().await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "Commit or roll back the transaction; dropping it retires the client"]
pub struct Transaction<'a> {
    client: &'a mut Client,
    complete: bool,
}

impl<'a> Transaction<'a> {
    pub(crate) async fn begin(
        client: &'a mut Client,
        isolation: TransactionIsolationLevel,
        options: ExecuteOptions<'_>,
    ) -> Result<Self> {
        let mut operation = Operation::new(client.inner_mut())?;
        operation.close_query().await.map_err(Error::Tds)?;
        if operation.has_active_transaction() {
            return operation.complete(Err(Error::Tds(mssql_tds::error::Error::UsageError(
                "A transaction is already active; nested transaction guards are not supported"
                    .into(),
            ))));
        }
        operation
            .begin_transaction_with_options(isolation, None, options)
            .await
            .map_err(Error::Tds)?;
        operation.complete(());
        Ok(Self {
            client,
            complete: false,
        })
    }

    /// Commit and release the client. A failed or interrupted commit retires it.
    pub async fn commit(self) -> Result<()> {
        self.commit_with_options(ExecuteOptions::default()).await
    }

    /// Commit with a native timeout or cooperative cancellation handle.
    ///
    /// Options apply to the commit request, not draining previous results.
    pub async fn commit_with_options(mut self, options: ExecuteOptions<'_>) -> Result<()> {
        let mut operation = Operation::new(self.client.inner_mut())?;
        operation.close_query().await.map_err(Error::Tds)?;
        operation
            .commit_transaction_with_options(None, None, options)
            .await
            .map_err(Error::Tds)?;
        operation.complete(());
        self.complete = true;
        Ok(())
    }

    /// Roll back and release the client. A failed or interrupted rollback retires it.
    pub async fn rollback(self) -> Result<()> {
        self.rollback_with_options(ExecuteOptions::default()).await
    }

    /// Roll back with a native timeout or cooperative cancellation handle.
    ///
    /// Options apply to the rollback request, not draining previous results.
    pub async fn rollback_with_options(mut self, options: ExecuteOptions<'_>) -> Result<()> {
        let mut operation = Operation::new(self.client.inner_mut())?;
        operation.close_query().await.map_err(Error::Tds)?;
        operation
            .rollback_transaction_with_options(None, None, options)
            .await
            .map_err(Error::Tds)?;
        operation.complete(());
        self.complete = true;
        Ok(())
    }
}

impl Deref for Transaction<'_> {
    type Target = Client;

    fn deref(&self) -> &Client {
        self.client
    }
}

impl DerefMut for Transaction<'_> {
    fn deref_mut(&mut self) -> &mut Client {
        self.client
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.client.inner_mut().mark_connection_dead();
        }
    }
}
