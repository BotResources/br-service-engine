use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgConnectOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::infra::TestDb;

const BEGIN_FRAME: &[u8] = b"Q\0\0\0\x0aBEGIN\0";
const FEWEST_CUTS: usize = 3;
const REACHED_WITHIN: Duration = Duration::from_secs(10);
const CALLER_GONE_SETTLE: Duration = Duration::from_millis(200);
const POLL: Duration = Duration::from_millis(5);

#[derive(Clone)]
struct Gate {
    is_closed: Arc<watch::Sender<bool>>,
    held: Arc<watch::Sender<usize>>,
}

pub struct BeginGate {
    port: u16,
    gate: Gate,
}

impl BeginGate {
    pub async fn before(db: &TestDb) -> Self {
        let server = PgConnectOptions::from_str(&db.url_as(db.app_role()))
            .expect("the url of the fresh database parses");
        let server = (server.get_host().to_string(), server.get_port());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback port for the gate");
        let port = listener.local_addr().expect("the gate is bound").port();
        let gate = Gate {
            is_closed: Arc::new(watch::channel(false).0),
            held: Arc::new(watch::channel(0).0),
        };
        let shared = gate.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(carry(client, server.clone(), shared.clone()));
            }
        });
        Self { port, gate }
    }

    pub fn url(&self, db: &TestDb, application_name: &str) -> String {
        let direct = db.url_as(db.app_role());
        let (credentials, rest) = direct.split_once('@').expect("the url names a role");
        let (_, database) = rest.split_once('/').expect("the url names a database");
        format!(
            "{credentials}@127.0.0.1:{}/{database}?sslmode=disable&application_name={application_name}",
            self.port
        )
    }

    pub async fn cut<F>(&self, count: usize, begins: impl Fn(usize) -> F)
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.gate.held.send_replace(0);
        self.gate.is_closed.send_replace(true);
        let callers: Vec<_> = (0..count)
            .map(|index| tokio::spawn(begins(index)))
            .collect();
        let mut held = self.gate.held.subscribe();
        tokio::time::timeout(REACHED_WITHIN, held.wait_for(|held| *held >= count))
            .await
            .expect("every caller sends its BEGIN while the gate holds the answers")
            .expect("the gate outlives its callers");
        for caller in &callers {
            caller.abort();
        }
        for caller in callers {
            assert!(
                caller.await.is_err_and(|ended| ended.is_cancelled()),
                "a caller is cut while it waits for the answer of its BEGIN"
            );
        }
        tokio::time::sleep(CALLER_GONE_SETTLE).await;
        self.gate.is_closed.send_replace(false);
    }

    pub async fn cut_a_begin_on_every_idle_connection(&self, pool: &PgPool, lent: u32) {
        all_returned(pool, lent).await;
        self.cut(pool.num_idle().max(FEWEST_CUTS), |_| {
            let pool = pool.clone();
            async move { pool.begin().await.map(drop) }
        })
        .await;
        all_returned(pool, lent).await;
    }
}

pub async fn all_returned(pool: &PgPool, lent: u32) {
    let deadline = tokio::time::Instant::now() + REACHED_WITHIN;
    while pool.size() < pool.options().get_min_connections()
        || pool.num_idle() as u32 + lent != pool.size()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} of {} connections are idle, {lent} are lent for good",
            pool.num_idle(),
            pool.size()
        );
        tokio::time::sleep(POLL).await;
    }
}

pub async fn left_open(db: &TestDb, application_name: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE datname = $1 AND application_name = $2 AND state LIKE 'idle in transaction%'",
    )
    .bind(db.database())
    .bind(application_name)
    .fetch_one(db.admin_pool())
    .await
    .expect("read the state of the backends")
}

async fn carry(client: TcpStream, server: (String, u16), gate: Gate) {
    let Ok(server) = TcpStream::connect(server).await else {
        return;
    };
    let _ = (client.set_nodelay(true), server.set_nodelay(true));
    let (from_client, to_client) = client.into_split();
    let (from_server, to_server) = server.into_split();
    let is_held = AtomicBool::new(false);
    tokio::select! {
        () = questions(from_client, to_server, &gate, &is_held) => {}
        () = answers(from_server, to_client, &gate, &is_held) => {}
    }
}

async fn questions(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    gate: &Gate,
    is_held: &AtomicBool,
) {
    let mut is_startup = true;
    while let Ok(frame) = frame(&mut from, is_startup).await {
        is_startup = false;
        if frame == BEGIN_FRAME && *gate.is_closed.borrow() {
            is_held.store(true, Ordering::SeqCst);
            gate.held.send_modify(|held| *held += 1);
        }
        if to.write_all(&frame).await.is_err() {
            return;
        }
    }
}

async fn frame(from: &mut OwnedReadHalf, is_startup: bool) -> std::io::Result<Vec<u8>> {
    let header = if is_startup { 4 } else { 5 };
    let mut frame = vec![0; header];
    from.read_exact(&mut frame).await?;
    let length = frame[header - 4..]
        .iter()
        .fold(0, |length, byte| length << 8 | usize::from(*byte));
    frame.resize(header - 4 + length, 0);
    from.read_exact(&mut frame[header..]).await?;
    Ok(frame)
}

async fn answers(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    gate: &Gate,
    is_held: &AtomicBool,
) {
    let mut buffer = vec![0; 65_536];
    while let Ok(count @ 1..) = from.read(&mut buffer).await {
        if is_held.load(Ordering::SeqCst) {
            let mut is_closed = gate.is_closed.subscribe();
            if is_closed.wait_for(|is_closed| !is_closed).await.is_err() {
                return;
            }
            is_held.store(false, Ordering::SeqCst);
        }
        if to.write_all(&buffer[..count]).await.is_err() {
            return;
        }
    }
}
