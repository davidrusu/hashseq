//! The network: a route to `delivery_module` v1 and the worker thread that owns it.
//!
//! One worker thread (`nool-net`) holds the delivery link and does everything that calls
//! into it: opening (and re-opening) the route, subscribing and unsubscribing topics, sends,
//! hellos. Handlers never call delivery themselves; they queue a [`NetCmd`]. That keeps every
//! synchronous route call off the callers' threads and out of delivery's own event handlers
//! (which may not operate on their route), and keeps a space's frames in the order they were
//! queued: an artifact goes out before the delta that names it.
//!
//! The same thread ticks the debounced persistence and the anti-entropy hellos.
//!
//! Delivery's events arrive on the SDK's threads: inbound messages are merged there
//! ([`Shared::inbound`]), node and connectivity changes update the [`NetView`].

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use logos_sdk::consumer::{RouteSet, Subscription};
use logos_sdk::failure::Failure;
use logos_sdk::runtime_control::logos::runtime_control::ProviderRequirementCardinality;
use logos_sdk::typed::{BoundedBytes, BoundedText};

use crate::generated::delivery_module_client::Client;
use crate::generated::delivery_module_types::delivery as dt;
use crate::generated::delivery_route;
use crate::generated::nool_module_types::nool as t;
use crate::hub::Shared;

/// The topic scheme, in one place: a space's frames, and its presence (ephemeral editor state
/// that must never mix with CRDT frames, so the two suffixes keep the decode paths apart).
///
/// The number goes up when ops change: replicas that read each other's ops differently must not
/// hear each other. 2: a remove names one element.
const TOPIC_PREFIX: &str = "/nool/2/";

pub(crate) fn proto_topic(space: &str) -> String {
    format!("{TOPIC_PREFIX}{space}/proto")
}

pub(crate) fn presence_topic(space: &str) -> String {
    format!("{TOPIC_PREFIX}{space}/presence")
}

pub(crate) enum Topic<'a> {
    Proto(&'a str),
    Presence(&'a str),
}

pub(crate) fn parse_topic(topic: &str) -> Option<Topic<'_>> {
    let rest = topic.strip_prefix(TOPIC_PREFIX)?;
    if let Some(space) = rest.strip_suffix("/proto") {
        Some(Topic::Proto(space))
    } else {
        rest.strip_suffix("/presence").map(Topic::Presence)
    }
}

/// Relay rejects large payloads. Until delivery answers its own `max-message-size`, frames past
/// this stay local (persisted and re-emitted to local peers, not networked).
pub(crate) const DEFAULT_MAX_FRAME: usize = 120 * 1024;

/// Room left under delivery's `max-message-size` for the envelope around our payload.
const ENVELOPE_ROOM: usize = 8 * 1024;

/// delivery v1's payload bound.
const DELIVERY_MAX_PAYLOAD: usize = 1024 * 1024;

/// The same in a space with an editor list, where each flush carries a 17 KB seal.
const SEALED_FLUSH_GAP: Duration = Duration::from_millis(300);
const TICK: Duration = Duration::from_millis(200);
/// The least time between one space's delta sends. Delivery queues ~50 sends and refuses
/// more until they propagate, so a frame per keystroke filled it in about a second of
/// typing and backed off for seconds; one send per gap carries all the keystrokes in it.
const FLUSH_GAP: Duration = Duration::from_millis(100);
/// Debounced persistence, like sync-server's.
const PERSIST_EVERY: Duration = Duration::from_secs(3);
/// How long a send waits for room in delivery's queue, retrying this often.
const QUEUE_WAIT: Duration = Duration::from_secs(30);
const QUEUE_RETRY: Duration = Duration::from_millis(250);
/// How often an unbound hub tries for a delivery route again.
const RELINK_EVERY: Duration = Duration::from_secs(5);
/// How often a node that is not running is asked its state. Its events say too, but one that
/// lands while the link opens finds no node here to change, and there may be no other.
const NODE_POLL: Duration = Duration::from_secs(2);
/// Retry delay after a failed route refresh (the old route lives on until it expires).
const REFRESH_RETRY: Duration = Duration::from_secs(30);

/// What the hub knows of the network.
pub(crate) struct NetView {
    /// The delivery node's state, `None` while there is no route (unbound).
    pub node: Option<Node>,
    /// Muted by `set_offline`.
    pub offline: bool,
    pub detail: Option<String>,
    pub max_frame: usize,
}

pub(crate) struct Node {
    pub status: dt::NodeStatus,
    pub connectivity: Option<dt::ConnectivityStatus>,
}

impl NetView {
    pub(crate) fn new() -> Self {
        NetView { node: None, offline: false, detail: None, max_frame: DEFAULT_MAX_FRAME }
    }

    pub(crate) fn state(&self) -> t::NetworkState {
        if self.offline {
            return t::NetworkState::Offline;
        }
        let Some(node) = &self.node else {
            return t::NetworkState::Unbound;
        };
        match node.status {
            dt::NodeStatus::Starting => t::NetworkState::Starting,
            dt::NodeStatus::Stopping | dt::NodeStatus::Stopped => t::NetworkState::Stopped,
            dt::NodeStatus::Failed => t::NetworkState::Failed,
            dt::NodeStatus::Running => match node.connectivity {
                Some(dt::ConnectivityStatus::Connected) | None => t::NetworkState::Online,
                Some(dt::ConnectivityStatus::PartiallyConnected) => t::NetworkState::Degraded,
                Some(dt::ConnectivityStatus::Disconnected) => t::NetworkState::Disconnected,
            },
        }
    }

    /// Frames flow: a running node, not muted. Connectivity is delivery's to handle.
    pub(crate) fn active(&self) -> bool {
        !self.offline
            && matches!(self.node, Some(Node { status: dt::NodeStatus::Running, .. }))
    }
}

pub(crate) enum NetCmd {
    /// Put a frame on a space's topic. `answer`: the range it is part of an answer for
    /// (`SpaceState::answer_queued`).
    Send { space: String, topic: String, payload: Vec<u8>, answer: Option<crate::sync::Range> },
    /// Send the space's pending authored deltas (`Shared::take_net_frames`), coalesced.
    Flush(String),
    /// Subscribe a space's topics and say hello (when frames flow).
    Join(String),
    /// Send a space's last presence packets and unsubscribe its topics.
    Leave(String, Vec<Vec<u8>>),
    /// Subscribe every joined space and say hello in each: the node came up, or unmuted.
    Resync,
    /// The route to delivery with this generation ended.
    LinkEnded(u64),
    Stop,
}

struct Link {
    client: Client,
    /// Which route this is: a replaced route's end is not the link's.
    generation: u64,
    /// When to replace the route before it expires; `None` when it does not.
    refresh_at: Option<Instant>,
    /// Kept for the link's life; dropped (and so ended) with it.
    _subs: Vec<Subscription>,
}

pub(crate) fn spawn(
    shared: Arc<Shared>,
    set: Arc<RouteSet>,
    rx: Receiver<NetCmd>,
) -> std::io::Result<JoinHandle<()>> {
    thread::Builder::new().name("nool-net".into()).spawn(move || {
        logos_sdk::panic::guard_thread();
        Worker::new(shared, set).run(rx);
    })
}

struct Worker {
    shared: Arc<Shared>,
    set: Arc<RouteSet>,
    link: Option<Link>,
    last_link_error: Option<String>,
    last_persist: Instant,
    last_relink: Option<Instant>,
    last_poll: Instant,
    generation: u64,
    /// Per space: when its deltas last went out, and when a held-back flush is due.
    last_flush: HashMap<String, Instant>,
    flush_due: HashMap<String, Instant>,
}

impl Worker {
    fn new(shared: Arc<Shared>, set: Arc<RouteSet>) -> Self {
        let now = Instant::now();
        Worker {
            shared,
            set,
            link: None,
            last_link_error: None,
            last_persist: now,
            last_relink: None,
            last_poll: now,
            generation: 0,
            last_flush: HashMap::new(),
            flush_due: HashMap::new(),
        }
    }

    fn run(mut self, rx: Receiver<NetCmd>) {
        loop {
            let now = Instant::now();
            let wait = self
                .flush_due
                .values()
                .map(|d| d.saturating_duration_since(now))
                .min();
            match rx.recv_timeout(wait.map_or(TICK, |w| w.min(TICK))) {
                Ok(NetCmd::Stop) | Err(RecvTimeoutError::Disconnected) => break,
                Ok(cmd) => self.handle(cmd),
                Err(RecvTimeoutError::Timeout) => {}
            }
            self.flush_due_spaces();
            self.due();
            self.tick();
        }
        // Held-back deltas go out before the link does.
        let held: Vec<String> = self.flush_due.keys().cloned().collect();
        for space in held {
            self.flush(&space);
        }
        self.presence(self.shared.goodbyes());
        // Drop the link (and its subscriptions) here, before the instance closes the route set.
        self.link = None;
    }

    fn tick(&mut self) {
        if self.last_persist.elapsed() >= PERSIST_EVERY {
            self.last_persist = Instant::now();
            self.shared.persist_dirty();
        }
        self.refresh_if_due();
        if self.link.is_none()
            && self.last_relink.is_none_or(|t| t.elapsed() >= RELINK_EVERY)
        {
            self.last_relink = Some(Instant::now());
            self.relink();
        }
        if let Some(link) = &self.link
            && self.last_poll.elapsed() >= NODE_POLL
            && !self.shared.node_running()
        {
            self.last_poll = Instant::now();
            if let Ok(dt::NodeStateResponse::MapState(s)) = link.client.node_state(&dt::NodeStateRequest {}) {
                self.shared.set_net(|n| {
                    if let Some(node) = &mut n.node {
                        node.status = s.state;
                    }
                    n.detail = s.reason.map(|r| r.as_str().to_string());
                });
            }
        }
    }

    fn handle(&mut self, cmd: NetCmd) {
        match cmd {
            NetCmd::Send { space, topic, payload, answer } => {
                // Sealed as it goes out, off every caller's thread.
                if let Some(payload) = self.shared.sealed(&space, payload) {
                    self.send(&space, &topic, payload, false, true);
                }
                if let Some(range) = answer {
                    self.shared.answer_sent(&space, range);
                }
            }
            NetCmd::Flush(space) => {
                let gap = if self.shared.guarded(&space) { SEALED_FLUSH_GAP } else { FLUSH_GAP };
                let due = self.last_flush.get(&space).map(|t| *t + gap);
                match due {
                    Some(due) if due > Instant::now() => {
                        self.flush_due.insert(space, due);
                    }
                    _ => self.flush(&space),
                }
            }
            NetCmd::Join(space) => {
                if self.shared.net_active() {
                    self.subscribe(&space);
                    self.shared.arrived(&space);
                }
            }
            NetCmd::Leave(space, byes) => {
                self.presence(byes.into_iter().map(|p| (space.clone(), p)).collect());
                self.unsubscribe(&space);
            }
            NetCmd::Resync => {
                if self.shared.net_active() {
                    for space in self.shared.joined() {
                        self.subscribe(&space);
                        self.shared.arrived(&space);
                    }
                }
            }
            NetCmd::LinkEnded(generation) => {
                if self.link.as_ref().is_some_and(|l| l.generation == generation) {
                    self.link = None;
                    eprintln!("nool_module: the route to delivery_module ended");
                    self.shared.set_net(|n| {
                        n.node = None;
                        n.detail = Some("the route to delivery_module ended".into());
                    });
                }
            }
            NetCmd::Stop => {}
        }
    }

    /// Replaces the delivery route halfway to its expiry. A route the Capability Authority
    /// allowed expires with the decision (`decision_validity_ms`, an hour by default), and
    /// `renew_route` extends the record but not a handle already materialized: the handle ends
    /// on time, with its subscriptions. So open a fresh route, subscribe the joined spaces on
    /// it, and only then let the old one go: no gap, and no `LinkEnded` for the old one.
    fn refresh_if_due(&mut self) {
        let due = self.link.as_ref().and_then(|l| l.refresh_at).is_some_and(|t| Instant::now() >= t);
        if !due {
            return;
        }
        self.generation += 1;
        match open_link(&self.shared, &self.set, self.generation) {
            Ok((fresh, _, _)) => {
                let old = self.link.replace(fresh);
                if self.shared.net_active() {
                    for space in self.shared.joined() {
                        self.subscribe(&space);
                    }
                }
                drop(old);
            }
            Err(e) => {
                eprintln!("nool_module: refreshing the route to delivery_module: {e}");
                if let Some(link) = &mut self.link {
                    link.refresh_at = Some(Instant::now() + REFRESH_RETRY);
                }
            }
        }
    }

    /// Opens a route to delivery v1, subscribes its events, and reads the node's state.
    fn relink(&mut self) {
        self.generation += 1;
        match open_link(&self.shared, &self.set, self.generation) {
            Ok((link, node, max_frame)) => {
                self.last_link_error = None;
                self.link = Some(link);
                self.shared.set_net(|n| {
                    n.node = Some(node);
                    n.detail = None;
                    n.max_frame = max_frame;
                });
                // set_net queues a Resync when frames start to flow.
            }
            Err(e) => {
                let msg = format!("no route to delivery_module: {e}");
                if self.last_link_error.as_deref() != Some(msg.as_str()) {
                    eprintln!("nool_module: {msg}; running local-only, retrying");
                    self.shared.set_net(|n| n.detail = Some(msg.clone()));
                    self.last_link_error = Some(msg);
                }
            }
        }
    }

    fn send(&self, space: &str, topic: &str, payload: Vec<u8>, ephemeral: bool, counted: bool) {
        let Some(link) = &self.link else { return };
        let Some(req) = send_request(topic, payload, ephemeral) else { return };
        // Delivery holds 50 sends until the network confirms them, and refuses more meanwhile.
        // A refused frame is lost (found live: 165 of an answer's 740), so wait for room: this
        // thread only sends, and the queue drains within seconds.
        let started = Instant::now();
        let failed = loop {
            let failed = match link.client.send(&req) {
                Ok(dt::SendResponse::MapRequestId(_)) => None,
                Ok(dt::SendResponse::MapFailure(f)) => Some(describe(&f.failure)),
                Err(e) => Some(format!("{e:?}")),
            };
            match failed {
                Some(why) if why.contains("QueueFull") && started.elapsed() < QUEUE_WAIT => {
                    thread::sleep(QUEUE_RETRY);
                }
                _ => break failed,
            }
        };
        if let Some(why) = failed {
            eprintln!("nool_module: send on {topic} failed: {why}");
            if counted {
                self.shared.count_send_failure(space);
            }
        }
    }

    /// Sends a space's pending deltas, coalesced (`Shared::take_net_frames`).
    fn flush(&mut self, space: &str) {
        self.flush_due.remove(space);
        self.last_flush.insert(space.to_string(), Instant::now());
        let topic = proto_topic(space);
        for frame in self.shared.take_net_frames(space) {
            if let Some(frame) = self.shared.sealed(space, frame) {
                self.send(space, &topic, frame, false, true);
            }
        }
    }

    fn flush_due_spaces(&mut self) {
        let now = Instant::now();
        let due: Vec<String> =
            self.flush_due.iter().filter(|(_, d)| **d <= now).map(|(s, _)| s.clone()).collect();
        for space in due {
            self.flush(&space);
        }
    }

    /// What the spaces' sync and presence have due.
    fn due(&self) {
        self.presence(self.shared.tick());
    }

    fn presence(&self, packets: Vec<(String, Vec<u8>)>) {
        for (space, packet) in packets {
            self.send(&space, &presence_topic(&space), packet, true, false);
        }
    }

    fn subscribe(&self, space: &str) {
        let Some(link) = &self.link else { return };
        for topic in [proto_topic(space), presence_topic(space)] {
            let Some(content_topic) = content_topic(&topic) else { continue };
            match link.client.subscribe(&dt::SubscribeRequest { content_topic }) {
                Ok(dt::SubscribeResponse::Map(_)) => {}
                Ok(dt::SubscribeResponse::MapFailure(f)) => {
                    eprintln!("nool_module: subscribe {topic}: {}", describe(&f.failure));
                }
                Err(e) => eprintln!("nool_module: subscribe {topic}: {e:?}"),
            }
        }
    }

    fn unsubscribe(&self, space: &str) {
        let Some(link) = &self.link else { return };
        for topic in [proto_topic(space), presence_topic(space)] {
            let Some(content_topic) = content_topic(&topic) else { continue };
            match link.client.unsubscribe(&dt::UnsubscribeRequest { content_topic }) {
                Ok(dt::UnsubscribeResponse::Map(_)) => {}
                Ok(dt::UnsubscribeResponse::MapFailure(f)) => {
                    eprintln!("nool_module: unsubscribe {topic}: {}", describe(&f.failure));
                }
                Err(e) => eprintln!("nool_module: unsubscribe {topic}: {e:?}"),
            }
        }
    }
}

fn open_link(
    shared: &Arc<Shared>,
    set: &RouteSet,
    generation: u64,
) -> Result<(Link, Node, usize), String> {
    let ended = shared.net_sender();
    let opened = set
        .open_route(
            delivery_route::ROOT,
            &delivery_route::SCHEMA,
            ProviderRequirementCardinality::Single,
            Some(Box::new(move |_code| {
                let _ = ended.send(NetCmd::LinkEnded(generation));
            })),
        )
        .map_err(|e| failure_text(&e))?;
    let (record, route) = opened
        .routes
        .into_iter()
        .find_map(|r| r.handle.ok().map(|h| (r.record, h)))
        .ok_or_else(|| "no delivery_module provider is visible".to_string())?;
    let refresh_at = crate::lease::refresh_at(record.expires_at);
    let client = Client::new(route);

    // Subscribe before reading the state, so no change between the read and the subscription
    // is lost; a change that lands first is overwritten by the read, which is newer.
    let mut subs = Vec::new();
    let s = Arc::clone(shared);
    subs.push(
        client
            .subscribe_message_received_event(move |ev| s.inbound(ev), None)
            .map_err(|e| failure_text(&e))?,
    );
    let s = Arc::clone(shared);
    subs.push(
        client
            .subscribe_node_state_changed_event(
                move |ev: dt::NodeStateChangedEvent| {
                    s.set_net(|n| {
                        if let Some(node) = &mut n.node {
                            node.status = ev.state;
                        }
                        n.detail = ev.reason.map(|r| r.as_str().to_string());
                    });
                },
                None,
            )
            .map_err(|e| failure_text(&e))?,
    );
    let s = Arc::clone(shared);
    subs.push(
        client
            .subscribe_connection_status_changed_event(
                move |ev: dt::ConnectionStatusChangedEvent| {
                    s.set_net(|n| {
                        if let Some(node) = &mut n.node {
                            node.connectivity = Some(ev.status);
                        }
                    });
                },
                None,
            )
            .map_err(|e| failure_text(&e))?,
    );

    let status = match client.node_state(&dt::NodeStateRequest {}) {
        Ok(dt::NodeStateResponse::MapState(s)) => s.state,
        Ok(dt::NodeStateResponse::MapFailure(f)) => return Err(describe(&f.failure)),
        Err(e) => return Err(failure_text(&e)),
    };
    let connectivity = match client.connection_status(&dt::ConnectionStatusRequest {}) {
        Ok(dt::ConnectionStatusResponse::MapStatus(s)) => Some(s.status),
        _ => None, // `not-started` before the node runs
    };
    let max_frame = match client.node_info(&dt::NodeInfoRequest { field: dt::NodeInfoId::MaxMessageSize }) {
        Ok(dt::NodeInfoResponse::MapFieldValue(v)) => parse_size(v.value.as_str())
            .map(|n| n.saturating_sub(ENVELOPE_ROOM + crate::access::SEAL).min(DELIVERY_MAX_PAYLOAD))
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_FRAME),
        _ => DEFAULT_MAX_FRAME,
    };
    Ok((Link { client, generation, refresh_at, _subs: subs }, Node { status, connectivity }, max_frame))
}

/// A size as waku writes one: `150KiB`, `1MiB`, `153600`, case and spaces aside.
fn parse_size(s: &str) -> Option<usize> {
    let s = s.trim().to_ascii_lowercase();
    let digits = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let n: usize = s[..digits].parse().ok()?;
    let unit = match s[digits..].trim() {
        "" | "b" => 1,
        "kib" | "kb" | "k" => 1024,
        "mib" | "mb" | "m" => 1024 * 1024,
        _ => return None,
    };
    n.checked_mul(unit)
}

fn content_topic(topic: &str) -> Option<dt::ContentTopic> {
    BoundedText::new(topic).ok().map(dt::ContentTopic)
}

fn send_request(topic: &str, payload: Vec<u8>, ephemeral: bool) -> Option<dt::SendRequest> {
    Some(dt::SendRequest {
        content_topic: content_topic(topic)?,
        payload: BoundedBytes::new(payload).ok()?,
        correlation: None,
        ephemeral: ephemeral.then_some(true),
    })
}

fn describe(f: &dt::Failure) -> String {
    match &f.detail {
        Some(d) => format!("{:?}: {}", f.code, d.as_str()),
        None => format!("{:?}", f.code),
    }
}

fn failure_text(f: &Failure) -> String {
    match f.message() {
        Some(m) => format!("{:?}: {m}", f.code()),
        None => format!("{:?}", f.code()),
    }
}
