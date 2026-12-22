//! What the hub calls: spaces by name, each followed by a task of its own.
//!
//! Nothing here waits for the chain. A call says what is wanted and returns; `state` tells how far
//! it got. What is wanted and not yet done is the hub's to keep over a restart: the channel id is
//! in `state` before anything is sent, so a claim cut short is taken up again under the same id.
//!
//! JSON over a C interface, for the hub loads this library if it is there and does without if not.

use std::collections::HashMap;
use std::ffi::{CStr, CString, c_char};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde_json::{Value as Json, json};
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::{Config, Error, Key, Link, Member, Space, View, chain_key};

pub struct Service {
    runtime: Runtime,
    config: Config,
    spaces: Mutex<HashMap<String, Followed>>,
}

struct Followed {
    state: Arc<Mutex<State>>,
    jobs: UnboundedSender<Job>,
    task: JoinHandle<()>,
}

impl Drop for Followed {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Default)]
struct State {
    channel: Key,
    view: Option<View>,
    /// Jobs taken and not finished.
    waiting: usize,
    /// What is going wrong, until it goes right.
    problem: Option<String>,
    /// Why the last job was dropped, until there is another.
    refused: Option<String>,
    /// Whether that was for the channel being someone else's.
    taken: bool,
}

enum Job {
    /// Claims the channel, with this member the first on its list.
    Claim(Member),
    Put(Member),
    Remove(Key),
    Admins(Vec<Key>),
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Service {
    fn new(config: Config) -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        Ok(Service {
            runtime,
            config,
            spaces: Mutex::default(),
        })
    }

    fn follow(&self, space: &str, channel: Key) {
        let mut spaces = lock(&self.spaces);
        if spaces.get(space).is_none_or(|f| lock(&f.state).channel != channel) {
            let state = Arc::new(Mutex::new(State {
                channel,
                ..State::default()
            }));
            let (jobs, todo) = unbounded_channel();
            let task = self
                .runtime
                .spawn(run(self.config.clone(), channel, Arc::clone(&state), todo));
            spaces.insert(space.to_string(), Followed { state, jobs, task });
        }
    }

    fn call(&self, q: &Json) -> Result<Json, String> {
        let op = q["op"].as_str().ok_or("no `op`")?;
        if op == "me" {
            return Ok(json!({ "chain": hex(&chain_key(&self.config.seed)), "funded": self.config.pays() }));
        }
        let space = q["space"].as_str().ok_or("no `space`")?;
        let job = match op {
            "follow" => {
                self.follow(space, key(&q["channel"])?);
                return Ok(json!({}));
            }
            "claim" => {
                let first = member(&q["member"])?;
                let channel = if q["channel"].is_null() {
                    rand::random()
                } else {
                    key(&q["channel"])?
                };
                self.follow(space, channel);
                send(
                    lock(&self.spaces).get(space).ok_or("not following that space")?,
                    Job::Claim(first),
                )?;
                return Ok(json!({ "channel": hex(&channel) }));
            }
            "leave" => {
                lock(&self.spaces).remove(space);
                return Ok(json!({}));
            }
            "state" => {
                let spaces = lock(&self.spaces);
                return Ok(spaces.get(space).map_or(Json::Null, |f| tell(&lock(&f.state))));
            }
            "put" => Job::Put(member(&q["member"])?),
            "remove" => Job::Remove(key(&q["key"])?),
            "admins" => {
                let keys = q["admins"].as_array().ok_or("no `admins`")?;
                Job::Admins(keys.iter().map(key).collect::<Result<_, _>>()?)
            }
            _ => return Err(format!("no such op: {op}")),
        };
        send(lock(&self.spaces).get(space).ok_or("not following that space")?, job)?;
        Ok(json!({}))
    }
}

fn send(f: &Followed, job: Job) -> Result<(), String> {
    {
        let mut s = lock(&f.state);
        s.waiting += 1;
        s.refused = None;
    }
    f.jobs.send(job).map_err(|_| "the space's task has ended".to_string())
}

fn tell(s: &State) -> Json {
    let view = s.view.as_ref().map(|v| {
        let members = v.members.iter().map(|m| {
            json!({ "key": hex(&m.key), "chain": hex(&m.chain), "name": m.name, "admin": v.admins.contains(&m.chain) })
        });
        json!({
            "admins": v.admins.iter().map(hex).collect::<Vec<_>>(),
            "members": members.collect::<Vec<_>>(),
            "settled": v.settled,
        })
    });
    json!({ "channel": hex(&s.channel), "view": view, "waiting": s.waiting, "problem": s.problem, "refused": s.refused, "taken": s.taken })
}

/// How often the chain is asked how things stand, and how long after a failure.
const LOOK: Duration = Duration::from_secs(2);
/// Reading what a channel holds so far takes as long as it is long; a node that is not there
/// takes forever.
const OPENING: Duration = Duration::from_secs(300);

/// Follows one channel for as long as it is wanted. A job that fails for want of a node is kept
/// and tried again; one the chain or the list refuses is dropped, and said.
async fn run(config: Config, channel: Key, state: Arc<Mutex<State>>, mut todo: UnboundedReceiver<Job>) {
    let mut space: Option<Space> = None;
    let mut job: Option<Job> = None;
    loop {
        if job.is_none() {
            job = todo.try_recv().ok();
        }
        let done = async {
            if let Some(Job::Claim(first)) = &job {
                // Cut short before, it may be ours already.
                let me = chain_key(&config.seed);
                match config.admins(channel).await? {
                    None => config.configure(channel, &[me]).await?,
                    Some(admins) if admins.contains(&me) => (),
                    Some(_) => return Err(Error::Taken),
                }
                let s = open(&config, channel).await?;
                s.put(first).await?;
                space = Some(s);
                return Ok(());
            }
            if space.is_none() && config.admins(channel).await?.is_some() {
                space = Some(open(&config, channel).await?);
            }
            let Some(s) = &space else {
                return if job.is_some() { Err(Error::NotAdmin) } else { Ok(()) };
            };
            match &job {
                Some(Job::Put(m)) => s.put(m).await,
                Some(Job::Remove(k)) => s.remove(k).await,
                Some(Job::Admins(keys)) => s.set_admins(keys).await,
                Some(Job::Claim(_)) | None => Ok(()),
            }
        };
        let mut done: Result<(), Error> = done.await;
        let view = match &space {
            Some(s) => s.view().await.map(Some),
            None => Ok(None),
        };
        // An admin made since, or no longer one: it writes from here on, or stops.
        let mine = |v: &View| v.admins.contains(&chain_key(&config.seed)) && config.pays();
        if let (Some(s), Ok(Some(v))) = (&space, &view)
            && s.writes() != mine(v)
        {
            space = None;
        }
        {
            let mut st = lock(&state);
            match view {
                Ok(Some(v)) => st.view = Some(v),
                Ok(None) => (),
                Err(e) if done.is_ok() => done = Err(e),
                Err(_) => (),
            }
            let again = matches!(&done, Err(e) if e.passing());
            let taken = matches!(done, Err(Error::Taken));
            st.problem = done.err().map(|e| e.to_string());
            if job.is_some() && !again {
                job = None;
                st.waiting -= 1;
                st.refused = st.problem.take();
                st.taken = taken;
            }
        }
        if job.is_some() || todo.is_empty() {
            sleep(LOOK).await;
        }
    }
}

async fn open(config: &Config, channel: Key) -> Result<Space, Error> {
    timeout(OPENING, Space::open(config.clone(), channel))
        .await
        .unwrap_or(Err(Error::Slow))
}

fn hex(k: &Key) -> String {
    k.iter().map(|b| format!("{b:02x}")).collect()
}

fn key(v: &Json) -> Result<Key, String> {
    let s = v
        .as_str()
        .filter(|s| s.len() == 64 && s.is_ascii())
        .ok_or("not a key")?;
    let mut k = [0; 32];
    for (i, b) in k.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| "not a key")?;
    }
    Ok(k)
}

pub(crate) fn key_of(hex: &str) -> Option<Key> {
    key(&hex.into()).ok()
}

fn member(v: &Json) -> Result<Member, String> {
    let name = v["name"]
        .as_str()
        .filter(|n| n.len() <= 64)
        .ok_or("no name, or one too long")?;
    Ok(Member {
        key: key(&v["key"])?,
        chain: key(&v["chain"])?,
        name: name.into(),
    })
}

fn start(q: &str) -> Result<Service, String> {
    let q: Json = serde_json::from_str(q).map_err(|e| e.to_string())?;
    let config = Config {
        node: match q["node"].as_str().unwrap_or_default() {
            "" => Link::Module,
            at => Link::Http(at.parse().map_err(|_| "not a node's address")?),
        },
        dir: PathBuf::from(q["dir"].as_str().ok_or("no `dir`")?),
        seed: key(&q["seed"])?,
        funds: if q["funds"].is_null() {
            None
        } else {
            Some(key(&q["funds"])?)
        },
        turn: q["turn"].as_u64().and_then(|t| t.try_into().ok()).unwrap_or(120),
    };
    Service::new(config).map_err(|e| e.to_string())
}

/// Text the caller hands back to `nool_chain_free`.
fn give(answer: Result<Json, String>) -> *mut c_char {
    let text = answer.unwrap_or_else(|e| json!({ "error": e })).to_string();
    // JSON text has no NUL in it.
    CString::new(text).map_or(std::ptr::null_mut(), CString::into_raw)
}

/// Starts the service: `{? node, dir, seed, ? funds, ? turn}`, keys in hex; without `node`, on the
/// node in Basecamp (`nool_chain_protocol` comes before). Null if that is not
/// what `config` holds.
///
/// # Safety
/// `config` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nool_chain_start(config: *const c_char) -> *mut Service {
    let Ok(q) = (unsafe { CStr::from_ptr(config) }).to_str() else {
        return std::ptr::null_mut();
    };
    match std::panic::catch_unwind(|| start(q)) {
        Ok(Ok(s)) => Box::into_raw(Box::new(s)),
        Ok(Err(e)) => {
            eprintln!("nool_chain: {e}");
            std::ptr::null_mut()
        }
        Err(_) => std::ptr::null_mut(),
    }
}

/// One call, answered at once. The answer goes back to `nool_chain_free`.
///
/// # Safety
/// `service` is from `nool_chain_start` and not stopped; `call` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nool_chain_call(service: *const Service, call: *const c_char) -> *mut c_char {
    let (service, call) = unsafe { (&*service, CStr::from_ptr(call)) };
    let answer = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let q = call.to_str().map_err(|e| e.to_string())?;
        service.call(&serde_json::from_str(q).map_err(|e| e.to_string())?)
    }));
    give(answer.unwrap_or_else(|_| Err("the chain library failed".into())))
}

/// # Safety
/// `text` is from `nool_chain_call`, and handed back once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nool_chain_free(text: *mut c_char) {
    if !text.is_null() {
        drop(unsafe { CString::from_raw(text) });
    }
}

/// Stops following everything. What was written and not yet sent is on disk, and goes out the
/// next time the space is followed.
///
/// # Safety
/// `service` is from `nool_chain_start`, and stopped once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nool_chain_stop(service: *mut Service) {
    if service.is_null() {
        return;
    }
    let service = unsafe { Box::from_raw(service) };
    lock(&service.spaces).clear();
    service.runtime.shutdown_timeout(Duration::from_secs(1));
}
