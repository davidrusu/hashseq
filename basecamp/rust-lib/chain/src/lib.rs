//! A space's editor list on Logos Blockchain.
//!
//! The space has a channel, and the keys the chain lets write to it are the space's admins: there
//! is no other word on who is one. What they write is SQL (λSQL), which every participant replays
//! into its own SQLite file: the table `members`, whose keys may edit.
//!
//! The node is the one in Basecamp's `blockchain_module`, which every app there shares, and its
//! wallet pays. One reached by HTTP does as well, for tests.
//!
//! A channel id is free for anyone to claim until it is used, and says nothing of whose it is. So
//! it is drawn at random, checked to have gone to us, and handed to others with the space's name.
//!
//! Two admins' writes can cross, and then one is displaced. Every statement here means the same
//! whatever came before it, so a displaced one is just sent again.

mod protocol;
mod service;

pub use protocol::borrow;
pub use service::Service;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use lb_groth16::fr_from_bytes;
use lb_zone_sdk::CommonHttpClient;
use lb_zone_sdk::adapter::{Node, NodeHttpClient};
use lb_zone_sdk::core::mantle::ops::channel::VerifiedChannelKeys;
use lb_zone_sdk::key_management_system_service::keys::{Ed25519Key, Ed25519PublicKey, UnverifiedEd25519PublicKey, ZkPublicKey};
use lb_zone_sdk::node_types::ChannelId;
use lb_zone_sdk::sequencer::{Event, FundingConfig, ZoneSequencer};
use lb_zone_sdk_module_backend::NodeModuleClient;
use logos_blockchain_client::BlockchainModuleClient;
use logos_sql::{LogosSql, LogosSqlConfig, PublicationConfig, TransactionBuilder, WriterConfig};
use reqwest::Url;
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

pub type Key = [u8; 32];

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    NoNode(String),
    #[error("this key is not an admin of the space")]
    NotAdmin,
    #[error("a space needs an admin")]
    NoAdmin,
    #[error("not a key the chain takes")]
    BadKey,
    #[error("there is nothing in the wallet of the Logos node to pay the fee with")]
    NoFunds,
    #[error("someone else claimed the channel first")]
    Taken,
    #[error("the chain took too long to answer: it may still go through")]
    Slow,
    #[error("{}", match .0 { logos_sql::Error::Sequencer(e) => said(e), e => e.to_string() })]
    Sql(#[from] logos_sql::Error),
    #[error("{0}")]
    Read(#[from] rusqlite::Error),
    #[error("{}", said(.0))]
    Chain(#[from] lb_zone_sdk::sequencer::Error),
}

/// The node's own words, but for what its owner can do something about.
fn said(e: &lb_zone_sdk::sequencer::Error) -> String {
    let words = e.to_string();
    if words.contains("not have enough funds") {
        "the wallet cannot pay the fee".into()
    } else {
        words
    }
}

impl Error {
    /// Whether the same again may well work, if only once there is a key to pay with.
    pub fn passing(&self) -> bool {
        use lb_zone_sdk::sequencer::Error as C;
        use logos_sql::Error as S;
        match self {
            Error::NoNode(_) | Error::Slow | Error::NoFunds | Error::Sql(S::SequencerNotReady | S::PublishPending) => {
                true
            }
            Error::Chain(e) | Error::Sql(S::Sequencer(e)) => {
                matches!(e, C::Unavailable { .. } | C::Network(_) | C::ChannelStateChanged(_))
            }
            _ => false,
        }
    }
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Clone)]
pub enum Link {
    /// Basecamp's `blockchain_module`. Needs `borrow`.
    Module,
    Http(Url),
}

/// How to reach the chain, and as whom.
#[derive(Clone)]
pub struct Config {
    pub node: Link,
    /// Where this participant keeps its databases, one directory per channel.
    pub dir: PathBuf,
    /// The seed of this participant's key on the chain (Ed25519).
    pub seed: Key,
    /// The address in the node's wallet that pays fees. Only writing needs it, and the module can
    /// be asked for one.
    pub funds: Option<Key>,
    /// How many slots each admin in turn has the channel for. Long enough for a block to come.
    pub turn: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    /// What they sign their edits with (the hub's).
    pub key: Key,
    /// What they would write to the channel with, were they an admin.
    pub chain: Key,
    pub name: String,
}

/// The list as the chain has it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct View {
    /// The keys (`Member::chain`) that may change the list.
    pub admins: Vec<Key>,
    pub members: Vec<Member>,
    /// Whether some of the list is final: from then on the channel cannot turn out to be another's.
    pub settled: bool,
}

pub fn chain_key(seed: &Key) -> Key {
    Ed25519Key::from_bytes(seed).public_key().to_bytes()
}

/// How long the chain has to show what was sent to it. A block takes half a minute or so.
const PATIENCE: Duration = Duration::from_secs(600);
const LOOK: Duration = Duration::from_millis(500);
/// When a change of admins that has not come through is sent again. Two of the same do no harm:
/// both follow on the same one before, so the chain takes one.
const AGAIN: Duration = Duration::from_secs(120);

impl Config {
    /// Whether there is something to pay with, as far as can be told without asking the node.
    pub fn pays(&self) -> bool {
        self.funds.is_some() || matches!(self.node, Link::Module)
    }

    async fn funding(&self) -> Result<FundingConfig> {
        let key = match (self.funds, &self.node) {
            (Some(key), _) => key,
            (None, Link::Module) => richest().await?,
            (None, Link::Http(_)) => return Err(Error::NoFunds),
        };
        Ok(FundingConfig {
            funding_pk: ZkPublicKey::new(fr_from_bytes(&key).map_err(|_| Error::BadKey)?),
            change_pk: None,
            max_tx_fee: MAX_FEE.into(),
            priority_fee_percent: FundingConfig::DEFAULT_PRIORITY_FEE_PERCENT,
        })
    }

    /// The keys that may write to `channel`; None if nobody has claimed it.
    pub async fn admins(&self, channel: Key) -> Result<Option<Vec<Key>>> {
        let state = match &self.node {
            Link::Module => NodeModuleClient::new()
                .channel_state(channel.into())
                .await
                .map_err(|e| away(&e.to_string()))?,
            Link::Http(at) => http(at)
                .channel_state(channel.into())
                .await
                .map_err(|_| Error::NoNode(format!("no answer from the blockchain node at {at}")))?,
        };
        Ok(state.map(|s| {
            s.accredited_keys
                .iter()
                .map(UnverifiedEd25519PublicKey::to_bytes)
                .collect()
        }))
    }

    /// Claims a channel no one has used, with this participant as its only admin.
    pub async fn claim(&self) -> Result<Key> {
        loop {
            match self.claim_this(rand::random()).await {
                Err(Error::Taken) => (),
                done => return done,
            }
        }
    }

    async fn claim_this(&self, channel: Key) -> Result<Key> {
        if self.admins(channel).await?.is_some() {
            return Err(Error::Taken);
        }
        self.configure(channel, &[chain_key(&self.seed)])
            .await
            .map(|()| channel)
    }

    /// Makes `admins` the only keys that may write to `channel`, and waits to see it on the chain.
    pub async fn configure(&self, channel: Key, admins: &[Key]) -> Result<()> {
        if admins.is_empty() {
            return Err(Error::NoAdmin);
        }
        let mut keys = Vec::new();
        for key in admins {
            let key = UnverifiedEd25519PublicKey::from_bytes(key).map_err(|_| Error::BadKey)?;
            keys.push(key.try_into().map_err(|_| Error::BadKey)?);
        }
        if self.admins(channel).await?.is_some_and(|now| now == admins) {
            return Ok(());
        }
        match &self.node {
            Link::Module => self.configure_through(NodeModuleClient::new(), channel, admins, keys).await,
            Link::Http(at) => self.configure_through(http(at), channel, admins, keys).await,
        }
    }

    async fn configure_through<N>(
        &self,
        node: N,
        channel: Key,
        admins: &[Key],
        keys: Vec<Ed25519PublicKey>,
    ) -> Result<()>
    where
        N: Node + Clone + Send + Sync + 'static,
    {
        let mut sequencer = ZoneSequencer::init(
            ChannelId::from(channel),
            Ed25519Key::from_bytes(&self.seed),
            node,
            self.funding().await?,
            None,
        );
        let client = sequencer.client();
        // The sequencer rebuilds a write that went stale (its fee was paid from a coin since
        // spent, say), but a change of admins it drops, and tells.
        let dropped = Arc::new(Notify::new());
        let tell = Arc::clone(&dropped);
        let driven = Aborted(tokio::spawn(async move {
            loop {
                if let Event::BlocksProcessed { channel_update, .. } = sequencer.next_event().await
                    && !channel_update.orphaned().is_empty()
                {
                    tell.notify_one();
                }
            }
        }));
        let done = timeout(PATIENCE, async {
            let _ = client.subscribe_ready().wait_for(|ready| *ready).await;
            loop {
                // Any one admin may change who the admins are.
                let keys = VerifiedChannelKeys::new_unchecked(keys.clone());
                client.channel_config(keys, self.turn.into(), 0.into(), 1, 1).await?;
                let seen = async {
                    loop {
                        match self.admins(channel).await {
                            Ok(Some(now)) if now == admins => return Ok(()),
                            // The first to claim it was someone else.
                            Ok(Some(now)) if !now.contains(&chain_key(&self.seed)) => return Err(Error::Taken),
                            _ => sleep(LOOK).await,
                        }
                    }
                };
                tokio::select! {
                    done = seen => return done,
                    () = dropped.notified() => (),
                    () = sleep(AGAIN) => (),
                }
            }
        });
        let done = done.await.unwrap_or(Err(Error::Slow));
        drop(driven);
        done
    }
}

fn http(at: &Url) -> NodeHttpClient {
    NodeHttpClient::new(CommonHttpClient::new(None), at.clone())
}

/// Why the module's node gave no answer, for someone who can do something about it.
fn away(e: &str) -> Error {
    Error::NoNode(if e.contains("not running") {
        "the Logos node is not running: start it in Basecamp's Blockchain app".into()
    } else if e.contains("object_unavailable") || e.contains("unavailable") {
        "Basecamp's Blockchain app is not installed".into()
    } else {
        format!("the Logos node gives no answer ({e})")
    })
}

/// The address with the most in it in the wallet of the module's node.
async fn richest() -> Result<Key> {
    let chain = || BlockchainModuleClient::bind("blockchain_module");
    let (tx, rx) = oneshot::channel();
    chain().known_addresses_async(|r| drop(tx.send(r)));
    let known = rx.await.map_err(|_| Error::Slow)?.map_err(|e| away(&e.to_string()))?;
    let mut best = None;
    let mut trouble = None;
    for address in known {
        let (tx, rx) = oneshot::channel();
        chain().balance_async(&address, |r| drop(tx.send(r)));
        let has = match rx.await.map_err(|_| Error::Slow)? {
            Ok(has) => has,
            // An address nothing was ever sent to is unknown to the node.
            Err(e) if e.to_string().contains("Unknown wallet address") => continue,
            Err(e) => {
                trouble = Some(away(&e.to_string()));
                continue;
            }
        };
        if best.as_ref().is_none_or(|(most, _)| has > *most) {
            best = Some((has, address));
        }
    }
    let (_, address) = best.filter(|(has, _)| *has > 0).ok_or(trouble.unwrap_or(Error::NoFunds))?;
    service::key_of(&address).ok_or(Error::BadKey)
}

/// The most one write may cost, in the chain's smallest unit.
const MAX_FEE: u64 = 1_000_000;

struct Aborted(JoinHandle<()>);

impl Drop for Aborted {
    fn drop(&mut self) {
        self.0.abort();
    }
}

const TABLE: &str = "CREATE TABLE IF NOT EXISTS members (
    key BLOB PRIMARY KEY NOT NULL CHECK (typeof(key) = 'blob' AND length(key) = 32),
    chain BLOB NOT NULL CHECK (typeof(chain) = 'blob' AND length(chain) = 32),
    name TEXT NOT NULL CHECK (typeof(name) = 'text' AND length(CAST(name AS BLOB)) <= 64)
)";

/// A channel being followed, and written to by its admins.
pub struct Space {
    config: Config,
    channel: Key,
    sql: Arc<LogosSql>,
    writes: bool,
    _resend: Aborted,
}

impl Space {
    /// Follows `channel`, once what it holds so far is read. An admin's can also write.
    pub async fn open(config: Config, channel: Key) -> Result<Self> {
        let admins = config.admins(channel).await?.unwrap_or_default();
        let writes = admins.contains(&chain_key(&config.seed)) && config.pays();
        let writer = if writes {
            Some(WriterConfig {
                signing_key: Ed25519Key::from_bytes(&config.seed),
                funding: config.funding().await?,
                publication: PublicationConfig::default(),
            })
        } else {
            None
        };
        let dir = config
            .dir
            .join(channel.iter().map(|b| format!("{b:02x}")).collect::<String>());
        std::fs::create_dir_all(&dir).map_err(logos_sql::Error::from)?;
        let sql = LogosSqlConfig {
            channel_id: channel.into(),
            state_dir: dir,
            writer,
        };
        let sql = Arc::new(match &config.node {
            Link::Module => LogosSql::start(sql).await?,
            Link::Http(at) => LogosSql::start_with_node(sql, http(at)).await?,
        });
        let of = Arc::clone(&sql);
        let resend = tokio::spawn(async move {
            loop {
                sleep(Duration::from_secs(2)).await;
                let _ = resend(&of).await;
            }
        });
        Ok(Space {
            config,
            channel,
            sql,
            writes,
            _resend: Aborted(resend),
        })
    }

    pub fn channel(&self) -> Key {
        self.channel
    }

    /// Whether it was opened as an admin's.
    pub fn writes(&self) -> bool {
        self.writes
    }

    pub async fn view(&self) -> Result<View> {
        let admins = self.config.admins(self.channel).await?.unwrap_or_default();
        let members = members_or_none(&self.sql.read_connection()?)?;
        let settled = !members_or_none(&self.sql.finalized_read_connection()?)?.is_empty();
        Ok(View {
            admins,
            members,
            settled,
        })
    }

    /// Puts someone on the list, or changes their name.
    pub async fn put(&self, m: &Member) -> Result<()> {
        self.write(|| TransactionBuilder::new(TABLE)).await?;
        let put = "INSERT INTO members (key, chain, name) VALUES (?1, ?2, ?3)
                   ON CONFLICT (key) DO UPDATE SET chain = excluded.chain, name = excluded.name";
        self.write(|| {
            TransactionBuilder::new(put)
                .bind(m.key.to_vec())
                .bind(m.chain.to_vec())
                .bind(m.name.clone())
        })
        .await
    }

    pub async fn remove(&self, key: &Key) -> Result<()> {
        self.write(|| TransactionBuilder::new("DELETE FROM members WHERE key = ?1").bind(key.to_vec()))
            .await
    }

    /// Makes `admins` the only ones who may change the list.
    pub async fn set_admins(&self, admins: &[Key]) -> Result<()> {
        match self.config.configure(self.channel, admins).await {
            Err(Error::Taken) => Err(Error::NotAdmin),
            done => done,
        }
    }

    async fn write(&self, tx: impl Fn() -> TransactionBuilder) -> Result<()> {
        use logos_sql::Error as E;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            match self.sql.execute(tx()).await {
                Ok(_) => return Ok(()),
                Err(E::ReadOnly) => return Err(Error::NotAdmin),
                Err(E::UnhandledDisplacements) => resend(&self.sql).await?,
                Err(e) => {
                    let e = Error::from(e);
                    if !e.passing() || tokio::time::Instant::now() > deadline {
                        return Err(e);
                    }
                    sleep(LOOK).await;
                }
            }
        }
    }
}

/// Sends what another admin's write displaced once more.
async fn resend(sql: &LogosSql) -> Result<()> {
    for d in sql.unhandled_displacements().await? {
        match sql.retry_displacement(&d).await {
            Ok(_) | Err(logos_sql::Error::StaleDisplacement) => (),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

fn members_or_none(db: &rusqlite::Connection) -> Result<Vec<Member>> {
    let there = db.query_row("SELECT count(*) FROM sqlite_schema WHERE name = 'members'", [], |r| {
        r.get::<_, i64>(0)
    })?;
    if there == 0 { Ok(Vec::new()) } else { members(db) }
}

fn members(db: &rusqlite::Connection) -> Result<Vec<Member>> {
    let mut rows = db.prepare("SELECT key, chain, name FROM members ORDER BY key")?;
    let rows = rows.query_map([], |r| {
        Ok(Member {
            key: r.get(0)?,
            chain: r.get(1)?,
            name: r.get(2)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
