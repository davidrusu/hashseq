//! nool_module: the HashWeb hub replica as a Logos Core module (logos-sdk-rust, shared mode).
//!
//! The hub holds one `HashWeb` per joined space, persists it (debounced) under the instance's
//! state directory, and relays the tagged wire frames of ENCODING_SPEC.md (0xDF delta, 0xAF
//! artifact, untagged snapshot) between local peers (`apply_frame` in, `frame_event` out) and
//! the network, through a route to `delivery_module` v1 (one content topic per space).
//!
//! The contract is `contracts/nool_module.cddl`; everything under `generated/` is rendered
//! from it and from the vendored delivery contract by `tools/generate.sh`.
//!
//! Concurrency: handlers run on their callers' threads (shared mode). All replica state sits
//! behind one mutex ([`hub::Shared`]), held for a merge or an edit and never across a call into
//! the Runtime: events are published, and frames handed to the network worker, after it is
//! released. Convergence never depends on ordering: every frame application is a CRDT union,
//! so replays and races are no-ops.

#![deny(unsafe_code)]

#[allow(unsafe_code)]
#[rustfmt::skip]
mod generated {
    #[path = "../generated/nool_module_types.rs"]
    pub mod nool_module_types;
    #[path = "../generated/nool_module_provider.rs"]
    pub mod nool_module_provider;
    #[path = "../generated/nool_module_module.rs"]
    pub mod nool_module_module;
    #[path = "../generated/delivery_module_types.rs"]
    pub mod delivery_module_types;
    #[path = "../generated/delivery_module_client.rs"]
    pub mod delivery_module_client;
    #[path = "../generated/delivery_route.rs"]
    pub mod delivery_route;

    /// What the exported symbols forward to.
    pub type Hooks =
        logos_sdk::provider::SharedHooks<nool_module_provider::Runtime<crate::hub::Hub>>;
}

mod access;
mod chain;
mod cursor;
mod dag;
mod doc;
mod error;
mod exchange;
mod hub;
pub mod import;
mod kb;
mod kb_edit;
mod lease;
mod md;
mod net;
mod presence;
mod requests;
#[cfg(test)]
mod bench;
mod index;
#[cfg(test)]
mod junk;
mod seen;
mod space;
mod sync;
mod version;
