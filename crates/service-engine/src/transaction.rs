use std::ops::{Deref, DerefMut};

use sqlx::pool::PoolConnection;
use sqlx::postgres::PgTransactionManager;
use sqlx::{Executor, PgConnection, PgPool, Postgres, TransactionManager};

const STATEMENT_THAT_SHOWS_THE_STATUS: &str = "SELECT";
const IN_FAILED_SQL_TRANSACTION: &str = "25P02";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Found {
    Idle,
    LeftOpen,
}

pub(crate) async fn end_left_open(conn: &mut PgConnection) -> Result<Found, sqlx::Error> {
    match PgTransactionManager::begin(conn, Some(STATEMENT_THAT_SHOWS_THE_STATUS.into())).await {
        Err(sqlx::Error::BeginFailed) => Ok(Found::Idle),
        Ok(()) => {
            PgTransactionManager::rollback(conn).await?;
            Ok(Found::LeftOpen)
        }
        Err(sqlx::Error::Database(refused))
            if refused.code().as_deref() == Some(IN_FAILED_SQL_TRANSACTION) =>
        {
            conn.execute("ROLLBACK").await?;
            Ok(Found::LeftOpen)
        }
        Err(broken) => Err(broken),
    }
}

struct Beginning(Option<PoolConnection<Postgres>>);

impl Drop for Beginning {
    fn drop(&mut self) {
        let Some(mut connection) = self.0.take() else {
            return;
        };
        tokio::spawn(async move {
            if end_left_open(&mut connection).await.is_err() {
                connection.close_on_drop();
            }
        });
    }
}

pub(crate) struct Transaction {
    connection: PoolConnection<Postgres>,
    is_open: bool,
}

pub(crate) async fn begin(pool: &PgPool) -> Result<Transaction, sqlx::Error> {
    let mut beginning = Beginning(None);
    let connection = beginning.0.insert(pool.acquire().await?);
    PgTransactionManager::begin(connection, None).await?;
    let connection = beginning.0.take().ok_or(sqlx::Error::BeginFailed)?;
    Ok(Transaction {
        connection,
        is_open: true,
    })
}

impl Transaction {
    pub(crate) async fn commit(mut self) -> Result<(), sqlx::Error> {
        PgTransactionManager::commit(&mut self.connection).await?;
        self.is_open = false;
        Ok(())
    }

    pub(crate) async fn rollback(mut self) -> Result<(), sqlx::Error> {
        PgTransactionManager::rollback(&mut self.connection).await?;
        self.is_open = false;
        Ok(())
    }
}

impl Deref for Transaction {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.connection
    }
}

impl DerefMut for Transaction {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.connection
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.is_open {
            PgTransactionManager::start_rollback(&mut self.connection);
        }
    }
}

#[cfg(test)]
mod tests;
