// delivery_module_types.rs: the Rust types, codec and schema of the delivery_module description,
// rendered by logos-sdk-gen from description format version 1. Do not edit.
#![allow(dead_code, missing_docs, missing_debug_implementations, missing_copy_implementations, non_camel_case_types, non_snake_case, non_upper_case_globals, unreachable_pub, unused_braces, unused_imports, unused_mut, unused_parens, unused_unsafe, unused_qualifications, unused_results, unused_variables, trivial_casts, trivial_numeric_casts, clippy::all, clippy::pedantic, clippy::nursery, clippy::restriction)]

/// The pins the description was described under.
#[rustfmt::skip]
pub static CONTEXT: ::logos_sdk::schema::Context = ::logos_sdk::schema::Context { spec_revision: "6cac8335af8cea0e5d4e2f9ccb2e584c5b27a7c2", commitment_model: "logos.commitment-model.2026-10", hash_profile: "logos.hash-profile.2026-08.choice-index", hash_suite: "logos.hash-suite.blake3-256", common_root: [0xfc, 0x3a, 0x35, 0x58, 0x91, 0x2d, 0x47, 0x4c, 0xdb, 0x37, 0xfb, 0xc4, 0xfe, 0xdd, 0x5b, 0x11, 0xdd, 0x78, 0x5d, 0x69, 0xe9, 0xc0, 0x33, 0xc7, 0xf9, 0xdc, 0x07, 0x7a, 0xc4, 0x90, 0x40, 0xca], c_mapping_revision: 4 };

/// The module delivery_module's exported symbols, by kind, in order (INTERFACE §2.4, §2.6).
#[rustfmt::skip]
pub const EXPORTS: &[(&str, &str)] = &[("name", "logos_delivery_module_MODULE_name"), ("init", "logos_delivery_module_MODULE_init"), ("destroy", "logos_delivery_module_MODULE_destroy"), ("call_surface", "logos_delivery_module_MODULE_call_surface"), ("free", "logos_delivery_module_MODULE_free"), ("dispatch", "logos_delivery_module_MODULE_dispatch"), ("call", "logos_delivery_module_CALL_delivery_Available_node_info_ids"), ("call", "logos_delivery_module_CALL_delivery_Connection_status"), ("call", "logos_delivery_module_CALL_delivery_Node_info"), ("call", "logos_delivery_module_CALL_delivery_Node_state"), ("call", "logos_delivery_module_CALL_delivery_Send"), ("call", "logos_delivery_module_CALL_delivery_Start"), ("call", "logos_delivery_module_CALL_delivery_Stop"), ("call", "logos_delivery_module_CALL_delivery_Subscribe"), ("call", "logos_delivery_module_CALL_delivery_Unsubscribe"), ("call", "logos_delivery_module_CALL_delivery_Version"), ("call", "logos_delivery_module_CALL_lcn_NS_metrics_source_Collect_metrics"), ("call", "logos_delivery_module_CALL_lcn_NS_metrics_source_Collect_open_metrics_text")];

#[rustfmt::skip]
pub mod delivery {
use ::logos_sdk as sdk__;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AvailableNodeInfoIdsRequest {
}
impl sdk__::typed::Encode for AvailableNodeInfoIdsRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for AvailableNodeInfoIdsRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for AvailableNodeInfoIdsRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for AvailableNodeInfoIdsRequest { fn schema() -> &'static sdk__::schema::Node { &S__AvailableNodeInfoIdsRequest } }
pub static S__AvailableNodeInfoIdsRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__1);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AvailableNodeInfoIdsResponse {
    MapIds(AvailableNodeInfoIdsResponse_MapIds),
    MapFailure(AvailableNodeInfoIdsResponse_MapFailure),
}
impl sdk__::typed::Encode for AvailableNodeInfoIdsResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapIds(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for AvailableNodeInfoIdsResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__AvailableNodeInfoIdsResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapIds(<AvailableNodeInfoIdsResponse_MapIds as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<AvailableNodeInfoIdsResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for AvailableNodeInfoIdsResponse { fn wipe(&mut self) { match self { Self::MapIds(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for AvailableNodeInfoIdsResponse { fn schema() -> &'static sdk__::schema::Node { &S__AvailableNodeInfoIdsResponse } }
pub static S__AvailableNodeInfoIdsResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__2, &P__6);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AvailableNodeInfoIdsResponse_MapIds {
    pub ids: ::std::vec::Vec<NodeInfoId>,
}
impl sdk__::typed::Encode for AvailableNodeInfoIdsResponse_MapIds { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "ids"); { let l1__ = &self.ids; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for AvailableNodeInfoIdsResponse_MapIds { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { ids: { let xs1__ = (v__.get("ids")?).as_array()?; let mut o1__: ::std::vec::Vec<NodeInfoId> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<NodeInfoId as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for AvailableNodeInfoIdsResponse_MapIds { fn wipe(&mut self) { { let l1__ = &mut self.ids; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for AvailableNodeInfoIdsResponse_MapIds { fn schema() -> &'static sdk__::schema::Node { &S__AvailableNodeInfoIdsResponse_MapIds } }
static S__AvailableNodeInfoIdsResponse_MapIds: sdk__::schema::Node = sdk__::schema::Node::Map(&F__8);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AvailableNodeInfoIdsResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for AvailableNodeInfoIdsResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for AvailableNodeInfoIdsResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for AvailableNodeInfoIdsResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for AvailableNodeInfoIdsResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__AvailableNodeInfoIdsResponse_MapFailure } }
static S__AvailableNodeInfoIdsResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__9);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionStatusChangedEvent {
    pub status: ConnectivityStatus,
}
impl sdk__::typed::Encode for ConnectionStatusChangedEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "status"); sdk__::typed::Encode::encode(&self.status, s__);  } }
impl sdk__::typed::FromValid for ConnectionStatusChangedEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { status: <ConnectivityStatus as sdk__::typed::FromValid>::from_valid(v__.get("status")?)?, }) } }
impl sdk__::wipe::Wipe for ConnectionStatusChangedEvent { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.status); } }
impl sdk__::typed::Typed for ConnectionStatusChangedEvent { fn schema() -> &'static sdk__::schema::Node { &S__ConnectionStatusChangedEvent } }
impl sdk__::provider::Event for ConnectionStatusChangedEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"delivery.connection_status_changed_event"; }
pub static S__ConnectionStatusChangedEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__10);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionStatusRequest {
}
impl sdk__::typed::Encode for ConnectionStatusRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for ConnectionStatusRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for ConnectionStatusRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for ConnectionStatusRequest { fn schema() -> &'static sdk__::schema::Node { &S__ConnectionStatusRequest } }
pub static S__ConnectionStatusRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__11);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionStatusResponse {
    MapStatus(ConnectionStatusResponse_MapStatus),
    MapFailure(ConnectionStatusResponse_MapFailure),
}
impl sdk__::typed::Encode for ConnectionStatusResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapStatus(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for ConnectionStatusResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ConnectionStatusResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapStatus(<ConnectionStatusResponse_MapStatus as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<ConnectionStatusResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ConnectionStatusResponse { fn wipe(&mut self) { match self { Self::MapStatus(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for ConnectionStatusResponse { fn schema() -> &'static sdk__::schema::Node { &S__ConnectionStatusResponse } }
pub static S__ConnectionStatusResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__12, &P__16);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionStatusResponse_MapStatus {
    pub status: ConnectivityStatus,
}
impl sdk__::typed::Encode for ConnectionStatusResponse_MapStatus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "status"); sdk__::typed::Encode::encode(&self.status, s__);  } }
impl sdk__::typed::FromValid for ConnectionStatusResponse_MapStatus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { status: <ConnectivityStatus as sdk__::typed::FromValid>::from_valid(v__.get("status")?)?, }) } }
impl sdk__::wipe::Wipe for ConnectionStatusResponse_MapStatus { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.status); } }
impl sdk__::typed::Typed for ConnectionStatusResponse_MapStatus { fn schema() -> &'static sdk__::schema::Node { &S__ConnectionStatusResponse_MapStatus } }
static S__ConnectionStatusResponse_MapStatus: sdk__::schema::Node = sdk__::schema::Node::Map(&F__17);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionStatusResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for ConnectionStatusResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for ConnectionStatusResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for ConnectionStatusResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for ConnectionStatusResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__ConnectionStatusResponse_MapFailure } }
static S__ConnectionStatusResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__18);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectivityStatus {
    Connected,
    Disconnected,
    PartiallyConnected,
}
impl sdk__::typed::Encode for ConnectivityStatus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Connected => { sdk__::cbor::write_text(s__, "connected"); } Self::Disconnected => { sdk__::cbor::write_text(s__, "disconnected"); } Self::PartiallyConnected => { sdk__::cbor::write_text(s__, "partially-connected"); } } } }
impl sdk__::typed::FromValid for ConnectivityStatus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ConnectivityStatus, v__)? { 0 => ::core::option::Option::Some(Self::Connected), 1 => ::core::option::Option::Some(Self::Disconnected), 2 => ::core::option::Option::Some(Self::PartiallyConnected), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ConnectivityStatus { fn wipe(&mut self) { match self { Self::Connected => {} Self::Disconnected => {} Self::PartiallyConnected => {} }} }
impl sdk__::typed::Typed for ConnectivityStatus { fn schema() -> &'static sdk__::schema::Node { &S__ConnectivityStatus } }
pub static S__ConnectivityStatus: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__22, &P__27);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContentTopic(pub sdk__::typed::BoundedText<1, 512>);
impl sdk__::typed::Encode for ContentTopic { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_text(s__, (&self.0).as_str()); } }
impl sdk__::typed::FromValid for ContentTopic { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self(<sdk__::typed::BoundedText<1, 512>>::new((v__).as_str()?).ok()?)) } }
impl sdk__::wipe::Wipe for ContentTopic { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.0);} }
impl sdk__::typed::Typed for ContentTopic { fn schema() -> &'static sdk__::schema::Node { &S__ContentTopic } }
pub static S__ContentTopic: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 512 });
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Correlation(pub sdk__::typed::BoundedBytes<0, 32>);
impl sdk__::typed::Encode for Correlation { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_bytes(s__, (&self.0).as_bytes()); } }
impl sdk__::typed::FromValid for Correlation { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self(<sdk__::typed::BoundedBytes<0, 32>>::new((v__).as_bytes()?).ok()?)) } }
impl sdk__::wipe::Wipe for Correlation { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.0);} }
impl sdk__::typed::Typed for Correlation { fn schema() -> &'static sdk__::schema::Node { &S__Correlation } }
pub static S__Correlation: sdk__::schema::Node = sdk__::schema::Node::Bytes(sdk__::schema::Size { min: 0, max: 32 });
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub code: FailureCode,
    pub detail: ::core::option::Option<sdk__::typed::BoundedText<1, 512>>,
}
impl sdk__::typed::Encode for Failure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize + usize::from(self.detail.is_some())); sdk__::cbor::write_text(s__, "code"); sdk__::typed::Encode::encode(&self.code, s__); if let ::core::option::Option::Some(x1__) = &self.detail { sdk__::cbor::write_text(s__, "detail"); sdk__::cbor::write_text(s__, (x1__).as_str()); }  } }
impl sdk__::typed::FromValid for Failure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { code: <FailureCode as sdk__::typed::FromValid>::from_valid(v__.get("code")?)?, detail: match v__.get("detail") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<1, 512>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for Failure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.code); if let ::core::option::Option::Some(x1__) = &mut self.detail { sdk__::wipe::Wipe::wipe(x1__); } self.detail = ::core::option::Option::None; } }
impl sdk__::typed::Typed for Failure { fn schema() -> &'static sdk__::schema::Node { &S__Failure } }
pub static S__Failure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__29);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FailureCode {
    Failed,
    Stopping,
    QueueFull,
    NotStarted,
    Unavailable,
    AlreadyRunning,
    InvalidArgument,
}
impl sdk__::typed::Encode for FailureCode { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Failed => { sdk__::cbor::write_text(s__, "failed"); } Self::Stopping => { sdk__::cbor::write_text(s__, "stopping"); } Self::QueueFull => { sdk__::cbor::write_text(s__, "queue-full"); } Self::NotStarted => { sdk__::cbor::write_text(s__, "not-started"); } Self::Unavailable => { sdk__::cbor::write_text(s__, "unavailable"); } Self::AlreadyRunning => { sdk__::cbor::write_text(s__, "already-running"); } Self::InvalidArgument => { sdk__::cbor::write_text(s__, "invalid-argument"); } } } }
impl sdk__::typed::FromValid for FailureCode { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__FailureCode, v__)? { 0 => ::core::option::Option::Some(Self::Failed), 1 => ::core::option::Option::Some(Self::Stopping), 2 => ::core::option::Option::Some(Self::QueueFull), 3 => ::core::option::Option::Some(Self::NotStarted), 4 => ::core::option::Option::Some(Self::Unavailable), 5 => ::core::option::Option::Some(Self::AlreadyRunning), 6 => ::core::option::Option::Some(Self::InvalidArgument), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for FailureCode { fn wipe(&mut self) { match self { Self::Failed => {} Self::Stopping => {} Self::QueueFull => {} Self::NotStarted => {} Self::Unavailable => {} Self::AlreadyRunning => {} Self::InvalidArgument => {} }} }
impl sdk__::typed::Typed for FailureCode { fn schema() -> &'static sdk__::schema::Node { &S__FailureCode } }
pub static S__FailureCode: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__37, &P__46);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageErrorEvent {
    pub correlation: Correlation,
    pub detail: ::core::option::Option<sdk__::typed::BoundedText<1, 512>>,
    pub message_hash: MessageHash,
    pub reason: MessageErrorReason,
    pub request_id: RequestId,
    pub retryable: bool,
}
impl sdk__::typed::Encode for MessageErrorEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize + usize::from(self.detail.is_some())); if let ::core::option::Option::Some(x1__) = &self.detail { sdk__::cbor::write_text(s__, "detail"); sdk__::cbor::write_text(s__, (x1__).as_str()); } sdk__::cbor::write_text(s__, "reason"); sdk__::typed::Encode::encode(&self.reason, s__); sdk__::cbor::write_text(s__, "retryable"); sdk__::cbor::write_bool(s__, *(&self.retryable)); sdk__::cbor::write_text(s__, "request_id"); sdk__::typed::Encode::encode(&self.request_id, s__); sdk__::cbor::write_text(s__, "correlation"); sdk__::typed::Encode::encode(&self.correlation, s__); sdk__::cbor::write_text(s__, "message_hash"); sdk__::typed::Encode::encode(&self.message_hash, s__);  } }
impl sdk__::typed::FromValid for MessageErrorEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { correlation: <Correlation as sdk__::typed::FromValid>::from_valid(v__.get("correlation")?)?, detail: match v__.get("detail") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<1, 512>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, message_hash: <MessageHash as sdk__::typed::FromValid>::from_valid(v__.get("message_hash")?)?, reason: <MessageErrorReason as sdk__::typed::FromValid>::from_valid(v__.get("reason")?)?, request_id: <RequestId as sdk__::typed::FromValid>::from_valid(v__.get("request_id")?)?, retryable: (v__.get("retryable")?).as_bool()?, }) } }
impl sdk__::wipe::Wipe for MessageErrorEvent { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.correlation); if let ::core::option::Option::Some(x1__) = &mut self.detail { sdk__::wipe::Wipe::wipe(x1__); } self.detail = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.message_hash); sdk__::wipe::Wipe::wipe(&mut self.reason); sdk__::wipe::Wipe::wipe(&mut self.request_id); sdk__::wipe::Wipe::wipe(&mut self.retryable); } }
impl sdk__::typed::Typed for MessageErrorEvent { fn schema() -> &'static sdk__::schema::Node { &S__MessageErrorEvent } }
impl sdk__::provider::Event for MessageErrorEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"delivery.message_error_event"; }
pub static S__MessageErrorEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__48);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageErrorReason {
    Failed,
    Expired,
    NoPeers,
    QueueFull,
    RlnNotReady,
    RlnProofFailed,
    RlnBudgetExhausted,
    RlnValidationFailed,
}
impl sdk__::typed::Encode for MessageErrorReason { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Failed => { sdk__::cbor::write_text(s__, "failed"); } Self::Expired => { sdk__::cbor::write_text(s__, "expired"); } Self::NoPeers => { sdk__::cbor::write_text(s__, "no-peers"); } Self::QueueFull => { sdk__::cbor::write_text(s__, "queue-full"); } Self::RlnNotReady => { sdk__::cbor::write_text(s__, "rln-not-ready"); } Self::RlnProofFailed => { sdk__::cbor::write_text(s__, "rln-proof-failed"); } Self::RlnBudgetExhausted => { sdk__::cbor::write_text(s__, "rln-budget-exhausted"); } Self::RlnValidationFailed => { sdk__::cbor::write_text(s__, "rln-validation-failed"); } } } }
impl sdk__::typed::FromValid for MessageErrorReason { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__MessageErrorReason, v__)? { 0 => ::core::option::Option::Some(Self::Failed), 1 => ::core::option::Option::Some(Self::Expired), 2 => ::core::option::Option::Some(Self::NoPeers), 3 => ::core::option::Option::Some(Self::QueueFull), 4 => ::core::option::Option::Some(Self::RlnNotReady), 5 => ::core::option::Option::Some(Self::RlnProofFailed), 6 => ::core::option::Option::Some(Self::RlnBudgetExhausted), 7 => ::core::option::Option::Some(Self::RlnValidationFailed), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for MessageErrorReason { fn wipe(&mut self) { match self { Self::Failed => {} Self::Expired => {} Self::NoPeers => {} Self::QueueFull => {} Self::RlnNotReady => {} Self::RlnProofFailed => {} Self::RlnBudgetExhausted => {} Self::RlnValidationFailed => {} }} }
impl sdk__::typed::Typed for MessageErrorReason { fn schema() -> &'static sdk__::schema::Node { &S__MessageErrorReason } }
pub static S__MessageErrorReason: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__57, &P__67);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageHash(pub sdk__::typed::BoundedText<0, 130>);
impl sdk__::typed::Encode for MessageHash { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_text(s__, (&self.0).as_str()); } }
impl sdk__::typed::FromValid for MessageHash { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self(<sdk__::typed::BoundedText<0, 130>>::new((v__).as_str()?).ok()?)) } }
impl sdk__::wipe::Wipe for MessageHash { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.0);} }
impl sdk__::typed::Typed for MessageHash { fn schema() -> &'static sdk__::schema::Node { &S__MessageHash } }
pub static S__MessageHash: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 130 });
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessagePropagatedEvent {
    pub correlation: Correlation,
    pub message_hash: MessageHash,
    pub request_id: RequestId,
}
impl sdk__::typed::Encode for MessagePropagatedEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "request_id"); sdk__::typed::Encode::encode(&self.request_id, s__); sdk__::cbor::write_text(s__, "correlation"); sdk__::typed::Encode::encode(&self.correlation, s__); sdk__::cbor::write_text(s__, "message_hash"); sdk__::typed::Encode::encode(&self.message_hash, s__);  } }
impl sdk__::typed::FromValid for MessagePropagatedEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { correlation: <Correlation as sdk__::typed::FromValid>::from_valid(v__.get("correlation")?)?, message_hash: <MessageHash as sdk__::typed::FromValid>::from_valid(v__.get("message_hash")?)?, request_id: <RequestId as sdk__::typed::FromValid>::from_valid(v__.get("request_id")?)?, }) } }
impl sdk__::wipe::Wipe for MessagePropagatedEvent { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.correlation); sdk__::wipe::Wipe::wipe(&mut self.message_hash); sdk__::wipe::Wipe::wipe(&mut self.request_id); } }
impl sdk__::typed::Typed for MessagePropagatedEvent { fn schema() -> &'static sdk__::schema::Node { &S__MessagePropagatedEvent } }
impl sdk__::provider::Event for MessagePropagatedEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"delivery.message_propagated_event"; }
pub static S__MessagePropagatedEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__68);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageQueuedEvent {
    pub correlation: Correlation,
    pub message_hash: MessageHash,
    pub request_id: RequestId,
}
impl sdk__::typed::Encode for MessageQueuedEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "request_id"); sdk__::typed::Encode::encode(&self.request_id, s__); sdk__::cbor::write_text(s__, "correlation"); sdk__::typed::Encode::encode(&self.correlation, s__); sdk__::cbor::write_text(s__, "message_hash"); sdk__::typed::Encode::encode(&self.message_hash, s__);  } }
impl sdk__::typed::FromValid for MessageQueuedEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { correlation: <Correlation as sdk__::typed::FromValid>::from_valid(v__.get("correlation")?)?, message_hash: <MessageHash as sdk__::typed::FromValid>::from_valid(v__.get("message_hash")?)?, request_id: <RequestId as sdk__::typed::FromValid>::from_valid(v__.get("request_id")?)?, }) } }
impl sdk__::wipe::Wipe for MessageQueuedEvent { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.correlation); sdk__::wipe::Wipe::wipe(&mut self.message_hash); sdk__::wipe::Wipe::wipe(&mut self.request_id); } }
impl sdk__::typed::Typed for MessageQueuedEvent { fn schema() -> &'static sdk__::schema::Node { &S__MessageQueuedEvent } }
impl sdk__::provider::Event for MessageQueuedEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"delivery.message_queued_event"; }
pub static S__MessageQueuedEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__69);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageReceivedEvent {
    pub content_topic: ContentTopic,
    pub message_hash: MessageHash,
    pub payload: sdk__::typed::BoundedBytes<0, 1048576>,
    pub source: MessageSource,
    pub timestamp_ns: i64,
}
impl sdk__::typed::Encode for MessageReceivedEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize); sdk__::cbor::write_text(s__, "source"); sdk__::typed::Encode::encode(&self.source, s__); sdk__::cbor::write_text(s__, "payload"); sdk__::cbor::write_bytes(s__, (&self.payload).as_bytes()); sdk__::cbor::write_text(s__, "message_hash"); sdk__::typed::Encode::encode(&self.message_hash, s__); sdk__::cbor::write_text(s__, "timestamp_ns"); sdk__::cbor::write_int(s__, *(&self.timestamp_ns)); sdk__::cbor::write_text(s__, "content_topic"); sdk__::typed::Encode::encode(&self.content_topic, s__);  } }
impl sdk__::typed::FromValid for MessageReceivedEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { content_topic: <ContentTopic as sdk__::typed::FromValid>::from_valid(v__.get("content_topic")?)?, message_hash: <MessageHash as sdk__::typed::FromValid>::from_valid(v__.get("message_hash")?)?, payload: <sdk__::typed::BoundedBytes<0, 1048576>>::new((v__.get("payload")?).as_bytes()?).ok()?, source: <MessageSource as sdk__::typed::FromValid>::from_valid(v__.get("source")?)?, timestamp_ns: (v__.get("timestamp_ns")?).as_i64()?, }) } }
impl sdk__::wipe::Wipe for MessageReceivedEvent { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.content_topic); sdk__::wipe::Wipe::wipe(&mut self.message_hash); sdk__::wipe::Wipe::wipe(&mut self.payload); sdk__::wipe::Wipe::wipe(&mut self.source); sdk__::wipe::Wipe::wipe(&mut self.timestamp_ns); } }
impl sdk__::typed::Typed for MessageReceivedEvent { fn schema() -> &'static sdk__::schema::Node { &S__MessageReceivedEvent } }
impl sdk__::provider::Event for MessageReceivedEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"delivery.message_received_event"; }
pub static S__MessageReceivedEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__71);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageSentEvent {
    pub correlation: Correlation,
    pub message_hash: MessageHash,
    pub request_id: RequestId,
}
impl sdk__::typed::Encode for MessageSentEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "request_id"); sdk__::typed::Encode::encode(&self.request_id, s__); sdk__::cbor::write_text(s__, "correlation"); sdk__::typed::Encode::encode(&self.correlation, s__); sdk__::cbor::write_text(s__, "message_hash"); sdk__::typed::Encode::encode(&self.message_hash, s__);  } }
impl sdk__::typed::FromValid for MessageSentEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { correlation: <Correlation as sdk__::typed::FromValid>::from_valid(v__.get("correlation")?)?, message_hash: <MessageHash as sdk__::typed::FromValid>::from_valid(v__.get("message_hash")?)?, request_id: <RequestId as sdk__::typed::FromValid>::from_valid(v__.get("request_id")?)?, }) } }
impl sdk__::wipe::Wipe for MessageSentEvent { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.correlation); sdk__::wipe::Wipe::wipe(&mut self.message_hash); sdk__::wipe::Wipe::wipe(&mut self.request_id); } }
impl sdk__::typed::Typed for MessageSentEvent { fn schema() -> &'static sdk__::schema::Node { &S__MessageSentEvent } }
impl sdk__::provider::Event for MessageSentEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"delivery.message_sent_event"; }
pub static S__MessageSentEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__72);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageSource {
    Live,
    History,
}
impl sdk__::typed::Encode for MessageSource { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Live => { sdk__::cbor::write_text(s__, "live"); } Self::History => { sdk__::cbor::write_text(s__, "history"); } } } }
impl sdk__::typed::FromValid for MessageSource { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__MessageSource, v__)? { 0 => ::core::option::Option::Some(Self::Live), 1 => ::core::option::Option::Some(Self::History), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for MessageSource { fn wipe(&mut self) { match self { Self::Live => {} Self::History => {} }} }
impl sdk__::typed::Typed for MessageSource { fn schema() -> &'static sdk__::schema::Node { &S__MessageSource } }
pub static S__MessageSource: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__75, &P__79);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeInfoId {
    Enr,
    PeerId,
    Version,
    IsRunning,
    Multiaddrs,
    BoundPorts,
    MixPubKey,
    RlnMounted,
    StoreNodes,
    ModuleVersion,
    MixRlnMounted,
    MaxMessageSize,
    RlnRefusedCalls,
}
impl sdk__::typed::Encode for NodeInfoId { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Enr => { sdk__::cbor::write_text(s__, "enr"); } Self::PeerId => { sdk__::cbor::write_text(s__, "peer-id"); } Self::Version => { sdk__::cbor::write_text(s__, "version"); } Self::IsRunning => { sdk__::cbor::write_text(s__, "is-running"); } Self::Multiaddrs => { sdk__::cbor::write_text(s__, "multiaddrs"); } Self::BoundPorts => { sdk__::cbor::write_text(s__, "bound-ports"); } Self::MixPubKey => { sdk__::cbor::write_text(s__, "mix-pub-key"); } Self::RlnMounted => { sdk__::cbor::write_text(s__, "rln-mounted"); } Self::StoreNodes => { sdk__::cbor::write_text(s__, "store-nodes"); } Self::ModuleVersion => { sdk__::cbor::write_text(s__, "module-version"); } Self::MixRlnMounted => { sdk__::cbor::write_text(s__, "mix-rln-mounted"); } Self::MaxMessageSize => { sdk__::cbor::write_text(s__, "max-message-size"); } Self::RlnRefusedCalls => { sdk__::cbor::write_text(s__, "rln-refused-calls"); } } } }
impl sdk__::typed::FromValid for NodeInfoId { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__NodeInfoId, v__)? { 0 => ::core::option::Option::Some(Self::Enr), 1 => ::core::option::Option::Some(Self::PeerId), 2 => ::core::option::Option::Some(Self::Version), 3 => ::core::option::Option::Some(Self::IsRunning), 4 => ::core::option::Option::Some(Self::Multiaddrs), 5 => ::core::option::Option::Some(Self::BoundPorts), 6 => ::core::option::Option::Some(Self::MixPubKey), 7 => ::core::option::Option::Some(Self::RlnMounted), 8 => ::core::option::Option::Some(Self::StoreNodes), 9 => ::core::option::Option::Some(Self::ModuleVersion), 10 => ::core::option::Option::Some(Self::MixRlnMounted), 11 => ::core::option::Option::Some(Self::MaxMessageSize), 12 => ::core::option::Option::Some(Self::RlnRefusedCalls), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for NodeInfoId { fn wipe(&mut self) { match self { Self::Enr => {} Self::PeerId => {} Self::Version => {} Self::IsRunning => {} Self::Multiaddrs => {} Self::BoundPorts => {} Self::MixPubKey => {} Self::RlnMounted => {} Self::StoreNodes => {} Self::ModuleVersion => {} Self::MixRlnMounted => {} Self::MaxMessageSize => {} Self::RlnRefusedCalls => {} }} }
impl sdk__::typed::Typed for NodeInfoId { fn schema() -> &'static sdk__::schema::Node { &S__NodeInfoId } }
pub static S__NodeInfoId: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__93, &P__108);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeInfoRequest {
    pub field: NodeInfoId,
}
impl sdk__::typed::Encode for NodeInfoRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "field"); sdk__::typed::Encode::encode(&self.field, s__);  } }
impl sdk__::typed::FromValid for NodeInfoRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { field: <NodeInfoId as sdk__::typed::FromValid>::from_valid(v__.get("field")?)?, }) } }
impl sdk__::wipe::Wipe for NodeInfoRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.field); } }
impl sdk__::typed::Typed for NodeInfoRequest { fn schema() -> &'static sdk__::schema::Node { &S__NodeInfoRequest } }
pub static S__NodeInfoRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__109);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeInfoResponse {
    MapFailure(NodeInfoResponse_MapFailure),
    MapFieldValue(NodeInfoResponse_MapFieldValue),
}
impl sdk__::typed::Encode for NodeInfoResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFieldValue(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for NodeInfoResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__NodeInfoResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<NodeInfoResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFieldValue(<NodeInfoResponse_MapFieldValue as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for NodeInfoResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFieldValue(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for NodeInfoResponse { fn schema() -> &'static sdk__::schema::Node { &S__NodeInfoResponse } }
pub static S__NodeInfoResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__110, &P__114);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeInfoResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for NodeInfoResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for NodeInfoResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for NodeInfoResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for NodeInfoResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__NodeInfoResponse_MapFailure } }
static S__NodeInfoResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__115);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeInfoResponse_MapFieldValue {
    pub field: NodeInfoId,
    pub value: sdk__::typed::BoundedText<0, 65536>,
}
impl sdk__::typed::Encode for NodeInfoResponse_MapFieldValue { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "field"); sdk__::typed::Encode::encode(&self.field, s__); sdk__::cbor::write_text(s__, "value"); sdk__::cbor::write_text(s__, (&self.value).as_str());  } }
impl sdk__::typed::FromValid for NodeInfoResponse_MapFieldValue { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { field: <NodeInfoId as sdk__::typed::FromValid>::from_valid(v__.get("field")?)?, value: <sdk__::typed::BoundedText<0, 65536>>::new((v__.get("value")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for NodeInfoResponse_MapFieldValue { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.field); sdk__::wipe::Wipe::wipe(&mut self.value); } }
impl sdk__::typed::Typed for NodeInfoResponse_MapFieldValue { fn schema() -> &'static sdk__::schema::Node { &S__NodeInfoResponse_MapFieldValue } }
static S__NodeInfoResponse_MapFieldValue: sdk__::schema::Node = sdk__::schema::Node::Map(&F__117);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeStateChangedEvent {
    pub reason: ::core::option::Option<sdk__::typed::BoundedText<1, 512>>,
    pub state: NodeStatus,
}
impl sdk__::typed::Encode for NodeStateChangedEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize + usize::from(self.reason.is_some())); sdk__::cbor::write_text(s__, "state"); sdk__::typed::Encode::encode(&self.state, s__); if let ::core::option::Option::Some(x1__) = &self.reason { sdk__::cbor::write_text(s__, "reason"); sdk__::cbor::write_text(s__, (x1__).as_str()); }  } }
impl sdk__::typed::FromValid for NodeStateChangedEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { reason: match v__.get("reason") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<1, 512>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, state: <NodeStatus as sdk__::typed::FromValid>::from_valid(v__.get("state")?)?, }) } }
impl sdk__::wipe::Wipe for NodeStateChangedEvent { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.reason { sdk__::wipe::Wipe::wipe(x1__); } self.reason = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.state); } }
impl sdk__::typed::Typed for NodeStateChangedEvent { fn schema() -> &'static sdk__::schema::Node { &S__NodeStateChangedEvent } }
impl sdk__::provider::Event for NodeStateChangedEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"delivery.node_state_changed_event"; }
pub static S__NodeStateChangedEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__119);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeStateRequest {
}
impl sdk__::typed::Encode for NodeStateRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for NodeStateRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for NodeStateRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for NodeStateRequest { fn schema() -> &'static sdk__::schema::Node { &S__NodeStateRequest } }
pub static S__NodeStateRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__120);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeStateResponse {
    MapFailure(NodeStateResponse_MapFailure),
    MapState(NodeStateResponse_MapState),
}
impl sdk__::typed::Encode for NodeStateResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapState(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for NodeStateResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__NodeStateResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<NodeStateResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapState(<NodeStateResponse_MapState as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for NodeStateResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapState(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for NodeStateResponse { fn schema() -> &'static sdk__::schema::Node { &S__NodeStateResponse } }
pub static S__NodeStateResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__121, &P__125);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeStateResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for NodeStateResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for NodeStateResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for NodeStateResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for NodeStateResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__NodeStateResponse_MapFailure } }
static S__NodeStateResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__126);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeStateResponse_MapState {
    pub reason: ::core::option::Option<sdk__::typed::BoundedText<1, 512>>,
    pub state: NodeStatus,
}
impl sdk__::typed::Encode for NodeStateResponse_MapState { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize + usize::from(self.reason.is_some())); sdk__::cbor::write_text(s__, "state"); sdk__::typed::Encode::encode(&self.state, s__); if let ::core::option::Option::Some(x1__) = &self.reason { sdk__::cbor::write_text(s__, "reason"); sdk__::cbor::write_text(s__, (x1__).as_str()); }  } }
impl sdk__::typed::FromValid for NodeStateResponse_MapState { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { reason: match v__.get("reason") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<1, 512>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, state: <NodeStatus as sdk__::typed::FromValid>::from_valid(v__.get("state")?)?, }) } }
impl sdk__::wipe::Wipe for NodeStateResponse_MapState { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.reason { sdk__::wipe::Wipe::wipe(x1__); } self.reason = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.state); } }
impl sdk__::typed::Typed for NodeStateResponse_MapState { fn schema() -> &'static sdk__::schema::Node { &S__NodeStateResponse_MapState } }
static S__NodeStateResponse_MapState: sdk__::schema::Node = sdk__::schema::Node::Map(&F__128);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeStatus {
    Failed,
    Running,
    Stopped,
    Starting,
    Stopping,
}
impl sdk__::typed::Encode for NodeStatus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Failed => { sdk__::cbor::write_text(s__, "failed"); } Self::Running => { sdk__::cbor::write_text(s__, "running"); } Self::Stopped => { sdk__::cbor::write_text(s__, "stopped"); } Self::Starting => { sdk__::cbor::write_text(s__, "starting"); } Self::Stopping => { sdk__::cbor::write_text(s__, "stopping"); } } } }
impl sdk__::typed::FromValid for NodeStatus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__NodeStatus, v__)? { 0 => ::core::option::Option::Some(Self::Failed), 1 => ::core::option::Option::Some(Self::Running), 2 => ::core::option::Option::Some(Self::Stopped), 3 => ::core::option::Option::Some(Self::Starting), 4 => ::core::option::Option::Some(Self::Stopping), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for NodeStatus { fn wipe(&mut self) { match self { Self::Failed => {} Self::Running => {} Self::Stopped => {} Self::Starting => {} Self::Stopping => {} }} }
impl sdk__::typed::Typed for NodeStatus { fn schema() -> &'static sdk__::schema::Node { &S__NodeStatus } }
pub static S__NodeStatus: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__134, &P__141);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestId(pub sdk__::typed::BoundedText<1, 128>);
impl sdk__::typed::Encode for RequestId { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_text(s__, (&self.0).as_str()); } }
impl sdk__::typed::FromValid for RequestId { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self(<sdk__::typed::BoundedText<1, 128>>::new((v__).as_str()?).ok()?)) } }
impl sdk__::wipe::Wipe for RequestId { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.0);} }
impl sdk__::typed::Typed for RequestId { fn schema() -> &'static sdk__::schema::Node { &S__RequestId } }
pub static S__RequestId: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 128 });
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendRequest {
    pub content_topic: ContentTopic,
    pub correlation: ::core::option::Option<Correlation>,
    pub ephemeral: ::core::option::Option<bool>,
    pub payload: sdk__::typed::BoundedBytes<0, 1048576>,
}
impl sdk__::typed::Encode for SendRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize + usize::from(self.correlation.is_some()) + usize::from(self.ephemeral.is_some())); sdk__::cbor::write_text(s__, "payload"); sdk__::cbor::write_bytes(s__, (&self.payload).as_bytes()); if let ::core::option::Option::Some(x1__) = &self.ephemeral { sdk__::cbor::write_text(s__, "ephemeral"); sdk__::cbor::write_bool(s__, *(x1__)); } if let ::core::option::Option::Some(x1__) = &self.correlation { sdk__::cbor::write_text(s__, "correlation"); sdk__::typed::Encode::encode(x1__, s__); } sdk__::cbor::write_text(s__, "content_topic"); sdk__::typed::Encode::encode(&self.content_topic, s__);  } }
impl sdk__::typed::FromValid for SendRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { content_topic: <ContentTopic as sdk__::typed::FromValid>::from_valid(v__.get("content_topic")?)?, correlation: match v__.get("correlation") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Correlation as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, ephemeral: match v__.get("ephemeral") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some((x1__).as_bool()?), ::core::option::Option::None => ::core::option::Option::None }, payload: <sdk__::typed::BoundedBytes<0, 1048576>>::new((v__.get("payload")?).as_bytes()?).ok()?, }) } }
impl sdk__::wipe::Wipe for SendRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.content_topic); if let ::core::option::Option::Some(x1__) = &mut self.correlation { sdk__::wipe::Wipe::wipe(x1__); } self.correlation = ::core::option::Option::None; if let ::core::option::Option::Some(x1__) = &mut self.ephemeral { sdk__::wipe::Wipe::wipe(x1__); } self.ephemeral = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.payload); } }
impl sdk__::typed::Typed for SendRequest { fn schema() -> &'static sdk__::schema::Node { &S__SendRequest } }
pub static S__SendRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__143);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendResponse {
    MapFailure(SendResponse_MapFailure),
    MapRequestId(SendResponse_MapRequestId),
}
impl sdk__::typed::Encode for SendResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapRequestId(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for SendResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__SendResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<SendResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapRequestId(<SendResponse_MapRequestId as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for SendResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapRequestId(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for SendResponse { fn schema() -> &'static sdk__::schema::Node { &S__SendResponse } }
pub static S__SendResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__144, &P__148);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for SendResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for SendResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for SendResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for SendResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__SendResponse_MapFailure } }
static S__SendResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__149);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendResponse_MapRequestId {
    pub request_id: RequestId,
}
impl sdk__::typed::Encode for SendResponse_MapRequestId { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "request_id"); sdk__::typed::Encode::encode(&self.request_id, s__);  } }
impl sdk__::typed::FromValid for SendResponse_MapRequestId { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { request_id: <RequestId as sdk__::typed::FromValid>::from_valid(v__.get("request_id")?)?, }) } }
impl sdk__::wipe::Wipe for SendResponse_MapRequestId { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.request_id); } }
impl sdk__::typed::Typed for SendResponse_MapRequestId { fn schema() -> &'static sdk__::schema::Node { &S__SendResponse_MapRequestId } }
static S__SendResponse_MapRequestId: sdk__::schema::Node = sdk__::schema::Node::Map(&F__150);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartRequest {
}
impl sdk__::typed::Encode for StartRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for StartRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for StartRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for StartRequest { fn schema() -> &'static sdk__::schema::Node { &S__StartRequest } }
pub static S__StartRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__151);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartResponse {
    MapState(StartResponse_MapState),
    MapFailure(StartResponse_MapFailure),
}
impl sdk__::typed::Encode for StartResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapState(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for StartResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__StartResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapState(<StartResponse_MapState as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<StartResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for StartResponse { fn wipe(&mut self) { match self { Self::MapState(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for StartResponse { fn schema() -> &'static sdk__::schema::Node { &S__StartResponse } }
pub static S__StartResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__152, &P__156);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartResponse_MapState {
    pub state: NodeStatus,
}
impl sdk__::typed::Encode for StartResponse_MapState { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "state"); sdk__::typed::Encode::encode(&self.state, s__);  } }
impl sdk__::typed::FromValid for StartResponse_MapState { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { state: <NodeStatus as sdk__::typed::FromValid>::from_valid(v__.get("state")?)?, }) } }
impl sdk__::wipe::Wipe for StartResponse_MapState { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.state); } }
impl sdk__::typed::Typed for StartResponse_MapState { fn schema() -> &'static sdk__::schema::Node { &S__StartResponse_MapState } }
static S__StartResponse_MapState: sdk__::schema::Node = sdk__::schema::Node::Map(&F__157);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for StartResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for StartResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for StartResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for StartResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__StartResponse_MapFailure } }
static S__StartResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__158);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StopRequest {
}
impl sdk__::typed::Encode for StopRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for StopRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for StopRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for StopRequest { fn schema() -> &'static sdk__::schema::Node { &S__StopRequest } }
pub static S__StopRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__159);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StopResponse {
    MapFailure(StopResponse_MapFailure),
    MapStateWasRunning(StopResponse_MapStateWasRunning),
}
impl sdk__::typed::Encode for StopResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapStateWasRunning(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for StopResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__StopResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<StopResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapStateWasRunning(<StopResponse_MapStateWasRunning as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for StopResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapStateWasRunning(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for StopResponse { fn schema() -> &'static sdk__::schema::Node { &S__StopResponse } }
pub static S__StopResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__160, &P__164);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StopResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for StopResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for StopResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for StopResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for StopResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__StopResponse_MapFailure } }
static S__StopResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__165);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StopResponse_MapStateWasRunning {
    pub state: NodeStatus,
    pub was_running: bool,
}
impl sdk__::typed::Encode for StopResponse_MapStateWasRunning { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "state"); sdk__::typed::Encode::encode(&self.state, s__); sdk__::cbor::write_text(s__, "was_running"); sdk__::cbor::write_bool(s__, *(&self.was_running));  } }
impl sdk__::typed::FromValid for StopResponse_MapStateWasRunning { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { state: <NodeStatus as sdk__::typed::FromValid>::from_valid(v__.get("state")?)?, was_running: (v__.get("was_running")?).as_bool()?, }) } }
impl sdk__::wipe::Wipe for StopResponse_MapStateWasRunning { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.state); sdk__::wipe::Wipe::wipe(&mut self.was_running); } }
impl sdk__::typed::Typed for StopResponse_MapStateWasRunning { fn schema() -> &'static sdk__::schema::Node { &S__StopResponse_MapStateWasRunning } }
static S__StopResponse_MapStateWasRunning: sdk__::schema::Node = sdk__::schema::Node::Map(&F__166);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscribeRequest {
    pub content_topic: ContentTopic,
}
impl sdk__::typed::Encode for SubscribeRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "content_topic"); sdk__::typed::Encode::encode(&self.content_topic, s__);  } }
impl sdk__::typed::FromValid for SubscribeRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { content_topic: <ContentTopic as sdk__::typed::FromValid>::from_valid(v__.get("content_topic")?)?, }) } }
impl sdk__::wipe::Wipe for SubscribeRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.content_topic); } }
impl sdk__::typed::Typed for SubscribeRequest { fn schema() -> &'static sdk__::schema::Node { &S__SubscribeRequest } }
pub static S__SubscribeRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__167);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubscribeResponse {
    Map(SubscribeResponse_Map),
    MapFailure(SubscribeResponse_MapFailure),
}
impl sdk__::typed::Encode for SubscribeResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for SubscribeResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__SubscribeResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<SubscribeResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<SubscribeResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for SubscribeResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for SubscribeResponse { fn schema() -> &'static sdk__::schema::Node { &S__SubscribeResponse } }
pub static S__SubscribeResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__168, &P__172);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscribeResponse_Map {
}
impl sdk__::typed::Encode for SubscribeResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for SubscribeResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for SubscribeResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for SubscribeResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__SubscribeResponse_Map } }
static S__SubscribeResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__173);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscribeResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for SubscribeResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for SubscribeResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for SubscribeResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for SubscribeResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__SubscribeResponse_MapFailure } }
static S__SubscribeResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__174);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsubscribeRequest {
    pub content_topic: ContentTopic,
}
impl sdk__::typed::Encode for UnsubscribeRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "content_topic"); sdk__::typed::Encode::encode(&self.content_topic, s__);  } }
impl sdk__::typed::FromValid for UnsubscribeRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { content_topic: <ContentTopic as sdk__::typed::FromValid>::from_valid(v__.get("content_topic")?)?, }) } }
impl sdk__::wipe::Wipe for UnsubscribeRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.content_topic); } }
impl sdk__::typed::Typed for UnsubscribeRequest { fn schema() -> &'static sdk__::schema::Node { &S__UnsubscribeRequest } }
pub static S__UnsubscribeRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__175);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UnsubscribeResponse {
    Map(UnsubscribeResponse_Map),
    MapFailure(UnsubscribeResponse_MapFailure),
}
impl sdk__::typed::Encode for UnsubscribeResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for UnsubscribeResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__UnsubscribeResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<UnsubscribeResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<UnsubscribeResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for UnsubscribeResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for UnsubscribeResponse { fn schema() -> &'static sdk__::schema::Node { &S__UnsubscribeResponse } }
pub static S__UnsubscribeResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__176, &P__180);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsubscribeResponse_Map {
}
impl sdk__::typed::Encode for UnsubscribeResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for UnsubscribeResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for UnsubscribeResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for UnsubscribeResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__UnsubscribeResponse_Map } }
static S__UnsubscribeResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__181);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsubscribeResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for UnsubscribeResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for UnsubscribeResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for UnsubscribeResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for UnsubscribeResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__UnsubscribeResponse_MapFailure } }
static S__UnsubscribeResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__182);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionRequest {
}
impl sdk__::typed::Encode for VersionRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for VersionRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for VersionRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for VersionRequest { fn schema() -> &'static sdk__::schema::Node { &S__VersionRequest } }
pub static S__VersionRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__183);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersionResponse {
    MapFailure(VersionResponse_MapFailure),
    MapLibraryVersionModuleVersion(VersionResponse_MapLibraryVersionModuleVersion),
}
impl sdk__::typed::Encode for VersionResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapLibraryVersionModuleVersion(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for VersionResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__VersionResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<VersionResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapLibraryVersionModuleVersion(<VersionResponse_MapLibraryVersionModuleVersion as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for VersionResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapLibraryVersionModuleVersion(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for VersionResponse { fn schema() -> &'static sdk__::schema::Node { &S__VersionResponse } }
pub static S__VersionResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__184, &P__188);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for VersionResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for VersionResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for VersionResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for VersionResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__VersionResponse_MapFailure } }
static S__VersionResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__189);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionResponse_MapLibraryVersionModuleVersion {
    pub library_version: sdk__::typed::BoundedText<1, 64>,
    pub module_version: sdk__::typed::BoundedText<1, 64>,
}
impl sdk__::typed::Encode for VersionResponse_MapLibraryVersionModuleVersion { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "module_version"); sdk__::cbor::write_text(s__, (&self.module_version).as_str()); sdk__::cbor::write_text(s__, "library_version"); sdk__::cbor::write_text(s__, (&self.library_version).as_str());  } }
impl sdk__::typed::FromValid for VersionResponse_MapLibraryVersionModuleVersion { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { library_version: <sdk__::typed::BoundedText<1, 64>>::new((v__.get("library_version")?).as_str()?).ok()?, module_version: <sdk__::typed::BoundedText<1, 64>>::new((v__.get("module_version")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for VersionResponse_MapLibraryVersionModuleVersion { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.library_version); sdk__::wipe::Wipe::wipe(&mut self.module_version); } }
impl sdk__::typed::Typed for VersionResponse_MapLibraryVersionModuleVersion { fn schema() -> &'static sdk__::schema::Node { &S__VersionResponse_MapLibraryVersionModuleVersion } }
static S__VersionResponse_MapLibraryVersionModuleVersion: sdk__::schema::Node = sdk__::schema::Node::Map(&F__192);
static F__1: [sdk__::schema::Field; 0] = [];
static I__2: [&sdk__::schema::Node; 2] = [&S__AvailableNodeInfoIdsResponse_MapIds, &S__AvailableNodeInfoIdsResponse_MapFailure];
static P__3: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__4: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__5: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__3) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__4) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__6: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__5);
static N__7: sdk__::schema::Node = sdk__::schema::Node::List(&S__NodeInfoId);
static F__8: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "ids", optional: false, node: &N__7 }];
static F__9: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__10: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "status", optional: false, node: &S__ConnectivityStatus }];
static F__11: [sdk__::schema::Field; 0] = [];
static I__12: [&sdk__::schema::Node; 2] = [&S__ConnectionStatusResponse_MapStatus, &S__ConnectionStatusResponse_MapFailure];
static P__13: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__14: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__15: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__13) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__14) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__16: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__15);
static F__17: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "status", optional: false, node: &S__ConnectivityStatus }];
static F__18: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__19: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("connected"));
static N__20: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("disconnected"));
static N__21: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("partially-connected"));
static I__22: [&sdk__::schema::Node; 3] = [&N__19, &N__20, &N__21];
static P__23: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__24: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__25: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static B__26: [sdk__::schema::Branch; 5] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("connected")), next: ::core::option::Option::Some(&P__23) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("disconnected")), next: ::core::option::Option::Some(&P__24) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("partially-connected")), next: ::core::option::Option::Some(&P__25) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__27: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__26);
static N__28: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 512 });
static F__29: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "code", optional: false, node: &S__FailureCode }, sdk__::schema::Field { name: "detail", optional: true, node: &N__28 }];
static N__30: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("failed"));
static N__31: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("stopping"));
static N__32: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("queue-full"));
static N__33: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("not-started"));
static N__34: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("unavailable"));
static N__35: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("already-running"));
static N__36: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("invalid-argument"));
static I__37: [&sdk__::schema::Node; 7] = [&N__30, &N__31, &N__32, &N__33, &N__34, &N__35, &N__36];
static P__38: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__39: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__40: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__41: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static P__42: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(4);
static P__43: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(5);
static P__44: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(6);
static B__45: [sdk__::schema::Branch; 9] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("failed")), next: ::core::option::Option::Some(&P__38) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("stopping")), next: ::core::option::Option::Some(&P__39) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("queue-full")), next: ::core::option::Option::Some(&P__40) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("not-started")), next: ::core::option::Option::Some(&P__41) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("unavailable")), next: ::core::option::Option::Some(&P__42) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("already-running")), next: ::core::option::Option::Some(&P__43) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("invalid-argument")), next: ::core::option::Option::Some(&P__44) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__46: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__45);
static N__47: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 512 });
static F__48: [sdk__::schema::Field; 6] = [sdk__::schema::Field { name: "correlation", optional: false, node: &S__Correlation }, sdk__::schema::Field { name: "detail", optional: true, node: &N__47 }, sdk__::schema::Field { name: "message_hash", optional: false, node: &S__MessageHash }, sdk__::schema::Field { name: "reason", optional: false, node: &S__MessageErrorReason }, sdk__::schema::Field { name: "request_id", optional: false, node: &S__RequestId }, sdk__::schema::Field { name: "retryable", optional: false, node: &sdk__::schema::BOOL }];
static N__49: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("failed"));
static N__50: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("expired"));
static N__51: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("no-peers"));
static N__52: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("queue-full"));
static N__53: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("rln-not-ready"));
static N__54: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("rln-proof-failed"));
static N__55: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("rln-budget-exhausted"));
static N__56: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("rln-validation-failed"));
static I__57: [&sdk__::schema::Node; 8] = [&N__49, &N__50, &N__51, &N__52, &N__53, &N__54, &N__55, &N__56];
static P__58: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__59: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__60: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__61: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static P__62: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(4);
static P__63: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(5);
static P__64: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(6);
static P__65: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(7);
static B__66: [sdk__::schema::Branch; 10] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("failed")), next: ::core::option::Option::Some(&P__58) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("expired")), next: ::core::option::Option::Some(&P__59) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("no-peers")), next: ::core::option::Option::Some(&P__60) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("queue-full")), next: ::core::option::Option::Some(&P__61) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("rln-not-ready")), next: ::core::option::Option::Some(&P__62) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("rln-proof-failed")), next: ::core::option::Option::Some(&P__63) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("rln-budget-exhausted")), next: ::core::option::Option::Some(&P__64) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("rln-validation-failed")), next: ::core::option::Option::Some(&P__65) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__67: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__66);
static F__68: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "correlation", optional: false, node: &S__Correlation }, sdk__::schema::Field { name: "message_hash", optional: false, node: &S__MessageHash }, sdk__::schema::Field { name: "request_id", optional: false, node: &S__RequestId }];
static F__69: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "correlation", optional: false, node: &S__Correlation }, sdk__::schema::Field { name: "message_hash", optional: false, node: &S__MessageHash }, sdk__::schema::Field { name: "request_id", optional: false, node: &S__RequestId }];
static N__70: sdk__::schema::Node = sdk__::schema::Node::Bytes(sdk__::schema::Size { min: 0, max: 1048576 });
static F__71: [sdk__::schema::Field; 5] = [sdk__::schema::Field { name: "content_topic", optional: false, node: &S__ContentTopic }, sdk__::schema::Field { name: "message_hash", optional: false, node: &S__MessageHash }, sdk__::schema::Field { name: "payload", optional: false, node: &N__70 }, sdk__::schema::Field { name: "source", optional: false, node: &S__MessageSource }, sdk__::schema::Field { name: "timestamp_ns", optional: false, node: &sdk__::schema::INT64 }];
static F__72: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "correlation", optional: false, node: &S__Correlation }, sdk__::schema::Field { name: "message_hash", optional: false, node: &S__MessageHash }, sdk__::schema::Field { name: "request_id", optional: false, node: &S__RequestId }];
static N__73: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("live"));
static N__74: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("history"));
static I__75: [&sdk__::schema::Node; 2] = [&N__73, &N__74];
static P__76: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__77: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__78: [sdk__::schema::Branch; 4] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("live")), next: ::core::option::Option::Some(&P__76) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("history")), next: ::core::option::Option::Some(&P__77) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__79: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__78);
static N__80: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("enr"));
static N__81: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("peer-id"));
static N__82: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("version"));
static N__83: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("is-running"));
static N__84: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("multiaddrs"));
static N__85: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("bound-ports"));
static N__86: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("mix-pub-key"));
static N__87: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("rln-mounted"));
static N__88: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("store-nodes"));
static N__89: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("module-version"));
static N__90: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("mix-rln-mounted"));
static N__91: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("max-message-size"));
static N__92: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("rln-refused-calls"));
static I__93: [&sdk__::schema::Node; 13] = [&N__80, &N__81, &N__82, &N__83, &N__84, &N__85, &N__86, &N__87, &N__88, &N__89, &N__90, &N__91, &N__92];
static P__94: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__95: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__96: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__97: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static P__98: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(4);
static P__99: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(5);
static P__100: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(6);
static P__101: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(7);
static P__102: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(8);
static P__103: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(9);
static P__104: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(10);
static P__105: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(11);
static P__106: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(12);
static B__107: [sdk__::schema::Branch; 15] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("enr")), next: ::core::option::Option::Some(&P__94) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("peer-id")), next: ::core::option::Option::Some(&P__95) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("version")), next: ::core::option::Option::Some(&P__96) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("is-running")), next: ::core::option::Option::Some(&P__97) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("multiaddrs")), next: ::core::option::Option::Some(&P__98) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("bound-ports")), next: ::core::option::Option::Some(&P__99) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("mix-pub-key")), next: ::core::option::Option::Some(&P__100) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("rln-mounted")), next: ::core::option::Option::Some(&P__101) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("store-nodes")), next: ::core::option::Option::Some(&P__102) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("module-version")), next: ::core::option::Option::Some(&P__103) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("mix-rln-mounted")), next: ::core::option::Option::Some(&P__104) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("max-message-size")), next: ::core::option::Option::Some(&P__105) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("rln-refused-calls")), next: ::core::option::Option::Some(&P__106) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__108: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__107);
static F__109: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "field", optional: false, node: &S__NodeInfoId }];
static I__110: [&sdk__::schema::Node; 2] = [&S__NodeInfoResponse_MapFailure, &S__NodeInfoResponse_MapFieldValue];
static P__111: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__112: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__113: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__111) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__112) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__114: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__113);
static F__115: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__116: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 65536 });
static F__117: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "field", optional: false, node: &S__NodeInfoId }, sdk__::schema::Field { name: "value", optional: false, node: &N__116 }];
static N__118: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 512 });
static F__119: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "reason", optional: true, node: &N__118 }, sdk__::schema::Field { name: "state", optional: false, node: &S__NodeStatus }];
static F__120: [sdk__::schema::Field; 0] = [];
static I__121: [&sdk__::schema::Node; 2] = [&S__NodeStateResponse_MapFailure, &S__NodeStateResponse_MapState];
static P__122: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__123: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__124: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__122) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__123) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__125: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__124);
static F__126: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__127: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 512 });
static F__128: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "reason", optional: true, node: &N__127 }, sdk__::schema::Field { name: "state", optional: false, node: &S__NodeStatus }];
static N__129: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("failed"));
static N__130: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("running"));
static N__131: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("stopped"));
static N__132: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("starting"));
static N__133: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("stopping"));
static I__134: [&sdk__::schema::Node; 5] = [&N__129, &N__130, &N__131, &N__132, &N__133];
static P__135: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__136: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__137: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__138: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static P__139: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(4);
static B__140: [sdk__::schema::Branch; 7] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("failed")), next: ::core::option::Option::Some(&P__135) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("running")), next: ::core::option::Option::Some(&P__136) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("stopped")), next: ::core::option::Option::Some(&P__137) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("starting")), next: ::core::option::Option::Some(&P__138) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("stopping")), next: ::core::option::Option::Some(&P__139) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__141: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__140);
static N__142: sdk__::schema::Node = sdk__::schema::Node::Bytes(sdk__::schema::Size { min: 0, max: 1048576 });
static F__143: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "content_topic", optional: false, node: &S__ContentTopic }, sdk__::schema::Field { name: "correlation", optional: true, node: &S__Correlation }, sdk__::schema::Field { name: "ephemeral", optional: true, node: &sdk__::schema::BOOL }, sdk__::schema::Field { name: "payload", optional: false, node: &N__142 }];
static I__144: [&sdk__::schema::Node; 2] = [&S__SendResponse_MapFailure, &S__SendResponse_MapRequestId];
static P__145: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__146: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__147: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__145) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__146) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__148: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__147);
static F__149: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__150: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "request_id", optional: false, node: &S__RequestId }];
static F__151: [sdk__::schema::Field; 0] = [];
static I__152: [&sdk__::schema::Node; 2] = [&S__StartResponse_MapState, &S__StartResponse_MapFailure];
static P__153: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__154: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__155: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__153) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__154) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__156: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__155);
static F__157: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "state", optional: false, node: &S__NodeStatus }];
static F__158: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__159: [sdk__::schema::Field; 0] = [];
static I__160: [&sdk__::schema::Node; 2] = [&S__StopResponse_MapFailure, &S__StopResponse_MapStateWasRunning];
static P__161: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__162: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__163: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__161) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__162) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__164: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__163);
static F__165: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__166: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "state", optional: false, node: &S__NodeStatus }, sdk__::schema::Field { name: "was_running", optional: false, node: &sdk__::schema::BOOL }];
static F__167: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "content_topic", optional: false, node: &S__ContentTopic }];
static I__168: [&sdk__::schema::Node; 2] = [&S__SubscribeResponse_Map, &S__SubscribeResponse_MapFailure];
static P__169: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__170: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__171: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__169) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__170) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__172: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__171);
static F__173: [sdk__::schema::Field; 0] = [];
static F__174: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__175: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "content_topic", optional: false, node: &S__ContentTopic }];
static I__176: [&sdk__::schema::Node; 2] = [&S__UnsubscribeResponse_Map, &S__UnsubscribeResponse_MapFailure];
static P__177: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__178: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__179: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__177) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__178) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__180: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__179);
static F__181: [sdk__::schema::Field; 0] = [];
static F__182: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__183: [sdk__::schema::Field; 0] = [];
static I__184: [&sdk__::schema::Node; 2] = [&S__VersionResponse_MapFailure, &S__VersionResponse_MapLibraryVersionModuleVersion];
static P__185: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__186: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__187: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__185) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__186) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__188: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__187);
static F__189: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__190: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 64 });
static N__191: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 64 });
static F__192: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "library_version", optional: false, node: &N__190 }, sdk__::schema::Field { name: "module_version", optional: false, node: &N__191 }];
}
#[rustfmt::skip]
pub mod lcn {
#[rustfmt::skip]
pub mod metrics_source {
use ::logos_sdk as sdk__;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectMetricsRequest {
}
impl sdk__::typed::Encode for CollectMetricsRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for CollectMetricsRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for CollectMetricsRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for CollectMetricsRequest { fn schema() -> &'static sdk__::schema::Node { &S__CollectMetricsRequest } }
pub static S__CollectMetricsRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__1);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectMetricsResponse {
    MapFailure(CollectMetricsResponse_MapFailure),
    MapMetrics(CollectMetricsResponse_MapMetrics),
}
impl sdk__::typed::Encode for CollectMetricsResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapMetrics(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for CollectMetricsResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__CollectMetricsResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<CollectMetricsResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapMetrics(<CollectMetricsResponse_MapMetrics as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for CollectMetricsResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapMetrics(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for CollectMetricsResponse { fn schema() -> &'static sdk__::schema::Node { &S__CollectMetricsResponse } }
pub static S__CollectMetricsResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__2, &P__6);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectMetricsResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for CollectMetricsResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for CollectMetricsResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for CollectMetricsResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for CollectMetricsResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__CollectMetricsResponse_MapFailure } }
static S__CollectMetricsResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__7);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectMetricsResponse_MapMetrics {
    pub metrics: ::std::vec::Vec<Metric>,
}
impl sdk__::typed::Encode for CollectMetricsResponse_MapMetrics { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "metrics"); { let l1__ = &self.metrics; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for CollectMetricsResponse_MapMetrics { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { metrics: { let xs1__ = (v__.get("metrics")?).as_array()?; let mut o1__: ::std::vec::Vec<Metric> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Metric as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for CollectMetricsResponse_MapMetrics { fn wipe(&mut self) { { let l1__ = &mut self.metrics; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for CollectMetricsResponse_MapMetrics { fn schema() -> &'static sdk__::schema::Node { &S__CollectMetricsResponse_MapMetrics } }
static S__CollectMetricsResponse_MapMetrics: sdk__::schema::Node = sdk__::schema::Node::Map(&F__9);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectOpenMetricsTextRequest {
}
impl sdk__::typed::Encode for CollectOpenMetricsTextRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for CollectOpenMetricsTextRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for CollectOpenMetricsTextRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for CollectOpenMetricsTextRequest { fn schema() -> &'static sdk__::schema::Node { &S__CollectOpenMetricsTextRequest } }
pub static S__CollectOpenMetricsTextRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__10);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectOpenMetricsTextResponse {
    MapText(CollectOpenMetricsTextResponse_MapText),
    MapFailure(CollectOpenMetricsTextResponse_MapFailure),
}
impl sdk__::typed::Encode for CollectOpenMetricsTextResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapText(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for CollectOpenMetricsTextResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__CollectOpenMetricsTextResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapText(<CollectOpenMetricsTextResponse_MapText as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<CollectOpenMetricsTextResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for CollectOpenMetricsTextResponse { fn wipe(&mut self) { match self { Self::MapText(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for CollectOpenMetricsTextResponse { fn schema() -> &'static sdk__::schema::Node { &S__CollectOpenMetricsTextResponse } }
pub static S__CollectOpenMetricsTextResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__11, &P__15);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectOpenMetricsTextResponse_MapText {
    pub text: sdk__::typed::BoundedText<0, 1048576>,
}
impl sdk__::typed::Encode for CollectOpenMetricsTextResponse_MapText { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, (&self.text).as_str());  } }
impl sdk__::typed::FromValid for CollectOpenMetricsTextResponse_MapText { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { text: <sdk__::typed::BoundedText<0, 1048576>>::new((v__.get("text")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for CollectOpenMetricsTextResponse_MapText { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for CollectOpenMetricsTextResponse_MapText { fn schema() -> &'static sdk__::schema::Node { &S__CollectOpenMetricsTextResponse_MapText } }
static S__CollectOpenMetricsTextResponse_MapText: sdk__::schema::Node = sdk__::schema::Node::Map(&F__17);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectOpenMetricsTextResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for CollectOpenMetricsTextResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for CollectOpenMetricsTextResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for CollectOpenMetricsTextResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for CollectOpenMetricsTextResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__CollectOpenMetricsTextResponse_MapFailure } }
static S__CollectOpenMetricsTextResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__18);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub code: Failure_Code,
    pub detail: ::core::option::Option<sdk__::typed::BoundedText<1, 256>>,
}
impl sdk__::typed::Encode for Failure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize + usize::from(self.detail.is_some())); sdk__::cbor::write_text(s__, "code"); sdk__::typed::Encode::encode(&self.code, s__); if let ::core::option::Option::Some(x1__) = &self.detail { sdk__::cbor::write_text(s__, "detail"); sdk__::cbor::write_text(s__, (x1__).as_str()); }  } }
impl sdk__::typed::FromValid for Failure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { code: <Failure_Code as sdk__::typed::FromValid>::from_valid(v__.get("code")?)?, detail: match v__.get("detail") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<1, 256>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for Failure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.code); if let ::core::option::Option::Some(x1__) = &mut self.detail { sdk__::wipe::Wipe::wipe(x1__); } self.detail = ::core::option::Option::None; } }
impl sdk__::typed::Typed for Failure { fn schema() -> &'static sdk__::schema::Node { &S__Failure } }
pub static S__Failure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__20);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure_Code {
    Failed,
    TooLarge,
    MetricsOff,
    Unavailable,
}
impl sdk__::typed::Encode for Failure_Code { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Failed => { sdk__::cbor::write_text(s__, "failed"); } Self::TooLarge => { sdk__::cbor::write_text(s__, "too-large"); } Self::MetricsOff => { sdk__::cbor::write_text(s__, "metrics-off"); } Self::Unavailable => { sdk__::cbor::write_text(s__, "unavailable"); } } } }
impl sdk__::typed::FromValid for Failure_Code { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__Failure_Code, v__)? { 0 => ::core::option::Option::Some(Self::Failed), 1 => ::core::option::Option::Some(Self::TooLarge), 2 => ::core::option::Option::Some(Self::MetricsOff), 3 => ::core::option::Option::Some(Self::Unavailable), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for Failure_Code { fn wipe(&mut self) { match self { Self::Failed => {} Self::TooLarge => {} Self::MetricsOff => {} Self::Unavailable => {} }} }
impl sdk__::typed::Typed for Failure_Code { fn schema() -> &'static sdk__::schema::Node { &S__Failure_Code } }
static S__Failure_Code: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__25, &P__31);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Label {
    pub name: sdk__::typed::BoundedText<1, 128>,
    pub value: sdk__::typed::BoundedText<0, 256>,
}
impl sdk__::typed::Encode for Label { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "name"); sdk__::cbor::write_text(s__, (&self.name).as_str()); sdk__::cbor::write_text(s__, "value"); sdk__::cbor::write_text(s__, (&self.value).as_str());  } }
impl sdk__::typed::FromValid for Label { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { name: <sdk__::typed::BoundedText<1, 128>>::new((v__.get("name")?).as_str()?).ok()?, value: <sdk__::typed::BoundedText<0, 256>>::new((v__.get("value")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for Label { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.name); sdk__::wipe::Wipe::wipe(&mut self.value); } }
impl sdk__::typed::Typed for Label { fn schema() -> &'static sdk__::schema::Node { &S__Label } }
pub static S__Label: sdk__::schema::Node = sdk__::schema::Node::Map(&F__34);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metric {
    pub help: sdk__::typed::BoundedText<0, 512>,
    pub kind: MetricKind,
    pub labels: ::std::vec::Vec<Label>,
    pub name: sdk__::typed::BoundedText<1, 128>,
    pub value: sdk__::typed::BoundedText<1, 64>,
}
impl sdk__::typed::Encode for Metric { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize); sdk__::cbor::write_text(s__, "help"); sdk__::cbor::write_text(s__, (&self.help).as_str()); sdk__::cbor::write_text(s__, "kind"); sdk__::typed::Encode::encode(&self.kind, s__); sdk__::cbor::write_text(s__, "name"); sdk__::cbor::write_text(s__, (&self.name).as_str()); sdk__::cbor::write_text(s__, "value"); sdk__::cbor::write_text(s__, (&self.value).as_str()); sdk__::cbor::write_text(s__, "labels"); { let l1__ = &self.labels; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for Metric { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { help: <sdk__::typed::BoundedText<0, 512>>::new((v__.get("help")?).as_str()?).ok()?, kind: <MetricKind as sdk__::typed::FromValid>::from_valid(v__.get("kind")?)?, labels: { let xs1__ = (v__.get("labels")?).as_array()?; let mut o1__: ::std::vec::Vec<Label> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Label as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, name: <sdk__::typed::BoundedText<1, 128>>::new((v__.get("name")?).as_str()?).ok()?, value: <sdk__::typed::BoundedText<1, 64>>::new((v__.get("value")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for Metric { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.help); sdk__::wipe::Wipe::wipe(&mut self.kind); { let l1__ = &mut self.labels; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.name); sdk__::wipe::Wipe::wipe(&mut self.value); } }
impl sdk__::typed::Typed for Metric { fn schema() -> &'static sdk__::schema::Node { &S__Metric } }
pub static S__Metric: sdk__::schema::Node = sdk__::schema::Node::Map(&F__39);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetricKind {
    Info,
    Gauge,
    Counter,
    Summary,
    Unknown,
    Stateset,
    Histogram,
    Gaugehistogram,
}
impl sdk__::typed::Encode for MetricKind { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Info => { sdk__::cbor::write_text(s__, "info"); } Self::Gauge => { sdk__::cbor::write_text(s__, "gauge"); } Self::Counter => { sdk__::cbor::write_text(s__, "counter"); } Self::Summary => { sdk__::cbor::write_text(s__, "summary"); } Self::Unknown => { sdk__::cbor::write_text(s__, "unknown"); } Self::Stateset => { sdk__::cbor::write_text(s__, "stateset"); } Self::Histogram => { sdk__::cbor::write_text(s__, "histogram"); } Self::Gaugehistogram => { sdk__::cbor::write_text(s__, "gaugehistogram"); } } } }
impl sdk__::typed::FromValid for MetricKind { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__MetricKind, v__)? { 0 => ::core::option::Option::Some(Self::Info), 1 => ::core::option::Option::Some(Self::Gauge), 2 => ::core::option::Option::Some(Self::Counter), 3 => ::core::option::Option::Some(Self::Summary), 4 => ::core::option::Option::Some(Self::Unknown), 5 => ::core::option::Option::Some(Self::Stateset), 6 => ::core::option::Option::Some(Self::Histogram), 7 => ::core::option::Option::Some(Self::Gaugehistogram), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for MetricKind { fn wipe(&mut self) { match self { Self::Info => {} Self::Gauge => {} Self::Counter => {} Self::Summary => {} Self::Unknown => {} Self::Stateset => {} Self::Histogram => {} Self::Gaugehistogram => {} }} }
impl sdk__::typed::Typed for MetricKind { fn schema() -> &'static sdk__::schema::Node { &S__MetricKind } }
pub static S__MetricKind: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__48, &P__58);
static F__1: [sdk__::schema::Field; 0] = [];
static I__2: [&sdk__::schema::Node; 2] = [&S__CollectMetricsResponse_MapFailure, &S__CollectMetricsResponse_MapMetrics];
static P__3: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__4: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__5: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__3) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__4) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__6: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__5);
static F__7: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__8: sdk__::schema::Node = sdk__::schema::Node::List(&S__Metric);
static F__9: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "metrics", optional: false, node: &N__8 }];
static F__10: [sdk__::schema::Field; 0] = [];
static I__11: [&sdk__::schema::Node; 2] = [&S__CollectOpenMetricsTextResponse_MapText, &S__CollectOpenMetricsTextResponse_MapFailure];
static P__12: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__13: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__14: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__12) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__13) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__15: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__14);
static N__16: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 1048576 });
static F__17: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "text", optional: false, node: &N__16 }];
static F__18: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__19: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 256 });
static F__20: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "code", optional: false, node: &S__Failure_Code }, sdk__::schema::Field { name: "detail", optional: true, node: &N__19 }];
static N__21: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("failed"));
static N__22: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("too-large"));
static N__23: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("metrics-off"));
static N__24: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("unavailable"));
static I__25: [&sdk__::schema::Node; 4] = [&N__21, &N__22, &N__23, &N__24];
static P__26: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__27: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__28: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__29: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static B__30: [sdk__::schema::Branch; 6] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("failed")), next: ::core::option::Option::Some(&P__26) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("too-large")), next: ::core::option::Option::Some(&P__27) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("metrics-off")), next: ::core::option::Option::Some(&P__28) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("unavailable")), next: ::core::option::Option::Some(&P__29) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__31: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__30);
static N__32: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 128 });
static N__33: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 256 });
static F__34: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "name", optional: false, node: &N__32 }, sdk__::schema::Field { name: "value", optional: false, node: &N__33 }];
static N__35: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 512 });
static N__36: sdk__::schema::Node = sdk__::schema::Node::List(&S__Label);
static N__37: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 128 });
static N__38: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 64 });
static F__39: [sdk__::schema::Field; 5] = [sdk__::schema::Field { name: "help", optional: false, node: &N__35 }, sdk__::schema::Field { name: "kind", optional: false, node: &S__MetricKind }, sdk__::schema::Field { name: "labels", optional: false, node: &N__36 }, sdk__::schema::Field { name: "name", optional: false, node: &N__37 }, sdk__::schema::Field { name: "value", optional: false, node: &N__38 }];
static N__40: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("info"));
static N__41: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("gauge"));
static N__42: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("counter"));
static N__43: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("summary"));
static N__44: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("unknown"));
static N__45: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("stateset"));
static N__46: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("histogram"));
static N__47: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("gaugehistogram"));
static I__48: [&sdk__::schema::Node; 8] = [&N__40, &N__41, &N__42, &N__43, &N__44, &N__45, &N__46, &N__47];
static P__49: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__50: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__51: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__52: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static P__53: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(4);
static P__54: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(5);
static P__55: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(6);
static P__56: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(7);
static B__57: [sdk__::schema::Branch; 10] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("info")), next: ::core::option::Option::Some(&P__49) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("gauge")), next: ::core::option::Option::Some(&P__50) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("counter")), next: ::core::option::Option::Some(&P__51) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("summary")), next: ::core::option::Option::Some(&P__52) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("unknown")), next: ::core::option::Option::Some(&P__53) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("stateset")), next: ::core::option::Option::Some(&P__54) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("histogram")), next: ::core::option::Option::Some(&P__55) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("gaugehistogram")), next: ::core::option::Option::Some(&P__56) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__58: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__57);
}
}
/// The C mirror of delivery_module_types.h: its declarations, laid out as the C compiler lays them out.
#[rustfmt::skip]
pub mod C {
use ::logos_sdk as sdk__;
pub type logos_bstr_size_0_1048576_t = *const u8;
pub type logos_bstr_size_0_32_t = *const u8;
pub type logos_tstr_size_0_1048576_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_130_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_256_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_512_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_65536_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_128_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_256_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_512_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_64_t = *const ::std::ffi::c_char;
pub type logos_delivery_Connectivity_status_KIND_t = u32;
pub const LOGOS_ARM_delivery_Connectivity_status_CASE_Connected: logos_delivery_Connectivity_status_KIND_t = 0;
pub const LOGOS_ARM_delivery_Connectivity_status_CASE_Disconnected: logos_delivery_Connectivity_status_KIND_t = 1;
pub const LOGOS_ARM_delivery_Connectivity_status_CASE_Partially_connected: logos_delivery_Connectivity_status_KIND_t = 2;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Connectivity_status_t {
    pub kind: logos_delivery_Connectivity_status_KIND_t,
}
pub type logos_delivery_Content_topic_t = logos_tstr_size_1_512_t;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Correlation_t {
    pub data: logos_bstr_size_0_32_t,
    pub len: usize,
}
pub type logos_delivery_Failure_code_KIND_t = u32;
pub const LOGOS_ARM_delivery_Failure_code_CASE_Already_running: logos_delivery_Failure_code_KIND_t = 0;
pub const LOGOS_ARM_delivery_Failure_code_CASE_Failed: logos_delivery_Failure_code_KIND_t = 1;
pub const LOGOS_ARM_delivery_Failure_code_CASE_Invalid_argument: logos_delivery_Failure_code_KIND_t = 2;
pub const LOGOS_ARM_delivery_Failure_code_CASE_Not_started: logos_delivery_Failure_code_KIND_t = 3;
pub const LOGOS_ARM_delivery_Failure_code_CASE_Queue_full: logos_delivery_Failure_code_KIND_t = 4;
pub const LOGOS_ARM_delivery_Failure_code_CASE_Stopping: logos_delivery_Failure_code_KIND_t = 5;
pub const LOGOS_ARM_delivery_Failure_code_CASE_Unavailable: logos_delivery_Failure_code_KIND_t = 6;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Failure_code_t {
    pub kind: logos_delivery_Failure_code_KIND_t,
}
pub type logos_delivery_Message_error_reason_KIND_t = u32;
pub const LOGOS_ARM_delivery_Message_error_reason_CASE_Expired: logos_delivery_Message_error_reason_KIND_t = 0;
pub const LOGOS_ARM_delivery_Message_error_reason_CASE_Failed: logos_delivery_Message_error_reason_KIND_t = 1;
pub const LOGOS_ARM_delivery_Message_error_reason_CASE_No_peers: logos_delivery_Message_error_reason_KIND_t = 2;
pub const LOGOS_ARM_delivery_Message_error_reason_CASE_Queue_full: logos_delivery_Message_error_reason_KIND_t = 3;
pub const LOGOS_ARM_delivery_Message_error_reason_CASE_Rln_budget_exhausted: logos_delivery_Message_error_reason_KIND_t = 4;
pub const LOGOS_ARM_delivery_Message_error_reason_CASE_Rln_not_ready: logos_delivery_Message_error_reason_KIND_t = 5;
pub const LOGOS_ARM_delivery_Message_error_reason_CASE_Rln_proof_failed: logos_delivery_Message_error_reason_KIND_t = 6;
pub const LOGOS_ARM_delivery_Message_error_reason_CASE_Rln_validation_failed: logos_delivery_Message_error_reason_KIND_t = 7;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Message_error_reason_t {
    pub kind: logos_delivery_Message_error_reason_KIND_t,
}
pub type logos_delivery_Message_hash_t = logos_tstr_size_0_130_t;
pub type logos_delivery_Message_source_KIND_t = u32;
pub const LOGOS_ARM_delivery_Message_source_CASE_History: logos_delivery_Message_source_KIND_t = 0;
pub const LOGOS_ARM_delivery_Message_source_CASE_Live: logos_delivery_Message_source_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Message_source_t {
    pub kind: logos_delivery_Message_source_KIND_t,
}
pub type logos_delivery_Node_info_id_KIND_t = u32;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Bound_ports: logos_delivery_Node_info_id_KIND_t = 0;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Enr: logos_delivery_Node_info_id_KIND_t = 1;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Is_running: logos_delivery_Node_info_id_KIND_t = 2;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Max_message_size: logos_delivery_Node_info_id_KIND_t = 3;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Mix_pub_key: logos_delivery_Node_info_id_KIND_t = 4;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Mix_rln_mounted: logos_delivery_Node_info_id_KIND_t = 5;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Module_version: logos_delivery_Node_info_id_KIND_t = 6;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Multiaddrs: logos_delivery_Node_info_id_KIND_t = 7;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Peer_id: logos_delivery_Node_info_id_KIND_t = 8;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Rln_mounted: logos_delivery_Node_info_id_KIND_t = 9;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Rln_refused_calls: logos_delivery_Node_info_id_KIND_t = 10;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Store_nodes: logos_delivery_Node_info_id_KIND_t = 11;
pub const LOGOS_ARM_delivery_Node_info_id_CASE_Version: logos_delivery_Node_info_id_KIND_t = 12;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_info_id_t {
    pub kind: logos_delivery_Node_info_id_KIND_t,
}
pub type logos_delivery_Node_status_KIND_t = u32;
pub const LOGOS_ARM_delivery_Node_status_CASE_Failed: logos_delivery_Node_status_KIND_t = 0;
pub const LOGOS_ARM_delivery_Node_status_CASE_Running: logos_delivery_Node_status_KIND_t = 1;
pub const LOGOS_ARM_delivery_Node_status_CASE_Starting: logos_delivery_Node_status_KIND_t = 2;
pub const LOGOS_ARM_delivery_Node_status_CASE_Stopped: logos_delivery_Node_status_KIND_t = 3;
pub const LOGOS_ARM_delivery_Node_status_CASE_Stopping: logos_delivery_Node_status_KIND_t = 4;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_status_t {
    pub kind: logos_delivery_Node_status_KIND_t,
}
pub type logos_delivery_Request_id_t = logos_tstr_size_1_128_t;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Subscribe_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Unsubscribe_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Version_response_AR_Map_library_version_module_version_t {
    pub library_version: logos_tstr_size_1_64_t,
    pub module_version: logos_tstr_size_1_64_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_AR_Map_text_t {
    pub text: logos_tstr_size_0_1048576_t,
}
pub type logos_lcn_NS_metrics_source_Failure_Code_KIND_t = u32;
pub const LOGOS_ARM_lcn_NS_metrics_source_Failure_Code_CASE_Failed: logos_lcn_NS_metrics_source_Failure_Code_KIND_t = 0;
pub const LOGOS_ARM_lcn_NS_metrics_source_Failure_Code_CASE_Metrics_off: logos_lcn_NS_metrics_source_Failure_Code_KIND_t = 1;
pub const LOGOS_ARM_lcn_NS_metrics_source_Failure_Code_CASE_Too_large: logos_lcn_NS_metrics_source_Failure_Code_KIND_t = 2;
pub const LOGOS_ARM_lcn_NS_metrics_source_Failure_Code_CASE_Unavailable: logos_lcn_NS_metrics_source_Failure_Code_KIND_t = 3;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Failure_Code_t {
    pub kind: logos_lcn_NS_metrics_source_Failure_Code_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Label_t {
    pub name: logos_tstr_size_1_128_t,
    pub value: logos_tstr_size_0_256_t,
}
pub type logos_lcn_NS_metrics_source_Metric_kind_KIND_t = u32;
pub const LOGOS_ARM_lcn_NS_metrics_source_Metric_kind_CASE_Counter: logos_lcn_NS_metrics_source_Metric_kind_KIND_t = 0;
pub const LOGOS_ARM_lcn_NS_metrics_source_Metric_kind_CASE_Gauge: logos_lcn_NS_metrics_source_Metric_kind_KIND_t = 1;
pub const LOGOS_ARM_lcn_NS_metrics_source_Metric_kind_CASE_Gaugehistogram: logos_lcn_NS_metrics_source_Metric_kind_KIND_t = 2;
pub const LOGOS_ARM_lcn_NS_metrics_source_Metric_kind_CASE_Histogram: logos_lcn_NS_metrics_source_Metric_kind_KIND_t = 3;
pub const LOGOS_ARM_lcn_NS_metrics_source_Metric_kind_CASE_Info: logos_lcn_NS_metrics_source_Metric_kind_KIND_t = 4;
pub const LOGOS_ARM_lcn_NS_metrics_source_Metric_kind_CASE_Stateset: logos_lcn_NS_metrics_source_Metric_kind_KIND_t = 5;
pub const LOGOS_ARM_lcn_NS_metrics_source_Metric_kind_CASE_Summary: logos_lcn_NS_metrics_source_Metric_kind_KIND_t = 6;
pub const LOGOS_ARM_lcn_NS_metrics_source_Metric_kind_CASE_Unknown: logos_lcn_NS_metrics_source_Metric_kind_KIND_t = 7;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Metric_kind_t {
    pub kind: logos_lcn_NS_metrics_source_Metric_kind_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Available_node_info_ids_response_AR_Map_ids_t {
    pub ids: *const logos_delivery_Node_info_id_t,
    pub ids_count: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Connection_status_changed_event_t {
    pub status: logos_delivery_Connectivity_status_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Connection_status_response_AR_Map_status_t {
    pub status: logos_delivery_Connectivity_status_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Failure_t {
    pub code: logos_delivery_Failure_code_t,
    pub has_detail: bool,
    pub detail: logos_tstr_size_1_512_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Message_error_event_t {
    pub correlation: logos_delivery_Correlation_t,
    pub has_detail: bool,
    pub detail: logos_tstr_size_1_512_t,
    pub message_hash: logos_delivery_Message_hash_t,
    pub reason: logos_delivery_Message_error_reason_t,
    pub request_id: logos_delivery_Request_id_t,
    pub retryable: bool,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Message_propagated_event_t {
    pub correlation: logos_delivery_Correlation_t,
    pub message_hash: logos_delivery_Message_hash_t,
    pub request_id: logos_delivery_Request_id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Message_queued_event_t {
    pub correlation: logos_delivery_Correlation_t,
    pub message_hash: logos_delivery_Message_hash_t,
    pub request_id: logos_delivery_Request_id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Message_received_event_t {
    pub content_topic: logos_delivery_Content_topic_t,
    pub message_hash: logos_delivery_Message_hash_t,
    pub payload: logos_bstr_size_0_1048576_t,
    pub payload_len: usize,
    pub source: logos_delivery_Message_source_t,
    pub timestamp_ns: i64,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Message_sent_event_t {
    pub correlation: logos_delivery_Correlation_t,
    pub message_hash: logos_delivery_Message_hash_t,
    pub request_id: logos_delivery_Request_id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_info_response_AR_Map_field_value_t {
    pub field: logos_delivery_Node_info_id_t,
    pub value: logos_tstr_size_0_65536_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_state_changed_event_t {
    pub has_reason: bool,
    pub reason: logos_tstr_size_1_512_t,
    pub state: logos_delivery_Node_status_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_state_response_AR_Map_state_t {
    pub has_reason: bool,
    pub reason: logos_tstr_size_1_512_t,
    pub state: logos_delivery_Node_status_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Send_response_AR_Map_request_id_t {
    pub request_id: logos_delivery_Request_id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Start_response_AR_Map_state_t {
    pub state: logos_delivery_Node_status_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Stop_response_AR_Map_state_was_running_t {
    pub state: logos_delivery_Node_status_t,
    pub was_running: bool,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Failure_t {
    pub code: logos_lcn_NS_metrics_source_Failure_Code_t,
    pub has_detail: bool,
    pub detail: logos_tstr_size_1_256_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Metric_t {
    pub help: logos_tstr_size_0_512_t,
    pub kind: logos_lcn_NS_metrics_source_Metric_kind_t,
    pub labels: *const logos_lcn_NS_metrics_source_Label_t,
    pub labels_count: usize,
    pub name: logos_tstr_size_1_128_t,
    pub value: logos_tstr_size_1_64_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Available_node_info_ids_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Connection_status_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_info_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_state_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Send_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Start_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Stop_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Subscribe_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Unsubscribe_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Version_response_AR_Map_failure_t {
    pub failure: logos_delivery_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Collect_metrics_response_AR_Map_failure_t {
    pub failure: logos_lcn_NS_metrics_source_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Collect_metrics_response_AR_Map_metrics_t {
    pub metrics: *const logos_lcn_NS_metrics_source_Metric_t,
    pub metrics_count: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_AR_Map_failure_t {
    pub failure: logos_lcn_NS_metrics_source_Failure_t,
}
pub type logos_delivery_Available_node_info_ids_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Available_node_info_ids_response_CASE_Map_failure: logos_delivery_Available_node_info_ids_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Available_node_info_ids_response_CASE_Map_ids: logos_delivery_Available_node_info_ids_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Available_node_info_ids_response_t_value {
    pub arm_Map_failure: logos_delivery_Available_node_info_ids_response_AR_Map_failure_t,
    pub arm_Map_ids: logos_delivery_Available_node_info_ids_response_AR_Map_ids_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Available_node_info_ids_response_t {
    pub kind: logos_delivery_Available_node_info_ids_response_KIND_t,
    pub value: logos_delivery_Available_node_info_ids_response_t_value,
}
pub type logos_delivery_Connection_status_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Connection_status_response_CASE_Map_failure: logos_delivery_Connection_status_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Connection_status_response_CASE_Map_status: logos_delivery_Connection_status_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Connection_status_response_t_value {
    pub arm_Map_failure: logos_delivery_Connection_status_response_AR_Map_failure_t,
    pub arm_Map_status: logos_delivery_Connection_status_response_AR_Map_status_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Connection_status_response_t {
    pub kind: logos_delivery_Connection_status_response_KIND_t,
    pub value: logos_delivery_Connection_status_response_t_value,
}
pub type logos_delivery_Node_info_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Node_info_response_CASE_Map_failure: logos_delivery_Node_info_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Node_info_response_CASE_Map_field_value: logos_delivery_Node_info_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Node_info_response_t_value {
    pub arm_Map_failure: logos_delivery_Node_info_response_AR_Map_failure_t,
    pub arm_Map_field_value: logos_delivery_Node_info_response_AR_Map_field_value_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_info_response_t {
    pub kind: logos_delivery_Node_info_response_KIND_t,
    pub value: logos_delivery_Node_info_response_t_value,
}
pub type logos_delivery_Node_state_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Node_state_response_CASE_Map_failure: logos_delivery_Node_state_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Node_state_response_CASE_Map_state: logos_delivery_Node_state_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Node_state_response_t_value {
    pub arm_Map_failure: logos_delivery_Node_state_response_AR_Map_failure_t,
    pub arm_Map_state: logos_delivery_Node_state_response_AR_Map_state_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Node_state_response_t {
    pub kind: logos_delivery_Node_state_response_KIND_t,
    pub value: logos_delivery_Node_state_response_t_value,
}
pub type logos_delivery_Send_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Send_response_CASE_Map_failure: logos_delivery_Send_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Send_response_CASE_Map_request_id: logos_delivery_Send_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Send_response_t_value {
    pub arm_Map_failure: logos_delivery_Send_response_AR_Map_failure_t,
    pub arm_Map_request_id: logos_delivery_Send_response_AR_Map_request_id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Send_response_t {
    pub kind: logos_delivery_Send_response_KIND_t,
    pub value: logos_delivery_Send_response_t_value,
}
pub type logos_delivery_Start_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Start_response_CASE_Map_failure: logos_delivery_Start_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Start_response_CASE_Map_state: logos_delivery_Start_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Start_response_t_value {
    pub arm_Map_failure: logos_delivery_Start_response_AR_Map_failure_t,
    pub arm_Map_state: logos_delivery_Start_response_AR_Map_state_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Start_response_t {
    pub kind: logos_delivery_Start_response_KIND_t,
    pub value: logos_delivery_Start_response_t_value,
}
pub type logos_delivery_Stop_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Stop_response_CASE_Map_failure: logos_delivery_Stop_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Stop_response_CASE_Map_state_was_running: logos_delivery_Stop_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Stop_response_t_value {
    pub arm_Map_failure: logos_delivery_Stop_response_AR_Map_failure_t,
    pub arm_Map_state_was_running: logos_delivery_Stop_response_AR_Map_state_was_running_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Stop_response_t {
    pub kind: logos_delivery_Stop_response_KIND_t,
    pub value: logos_delivery_Stop_response_t_value,
}
pub type logos_delivery_Subscribe_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Subscribe_response_CASE_Map: logos_delivery_Subscribe_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Subscribe_response_CASE_Map_failure: logos_delivery_Subscribe_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Subscribe_response_t_value {
    pub arm_Map: logos_delivery_Subscribe_response_AR_Map_t,
    pub arm_Map_failure: logos_delivery_Subscribe_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Subscribe_response_t {
    pub kind: logos_delivery_Subscribe_response_KIND_t,
    pub value: logos_delivery_Subscribe_response_t_value,
}
pub type logos_delivery_Unsubscribe_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Unsubscribe_response_CASE_Map: logos_delivery_Unsubscribe_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Unsubscribe_response_CASE_Map_failure: logos_delivery_Unsubscribe_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Unsubscribe_response_t_value {
    pub arm_Map: logos_delivery_Unsubscribe_response_AR_Map_t,
    pub arm_Map_failure: logos_delivery_Unsubscribe_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Unsubscribe_response_t {
    pub kind: logos_delivery_Unsubscribe_response_KIND_t,
    pub value: logos_delivery_Unsubscribe_response_t_value,
}
pub type logos_delivery_Version_response_KIND_t = u32;
pub const LOGOS_ARM_delivery_Version_response_CASE_Map_failure: logos_delivery_Version_response_KIND_t = 0;
pub const LOGOS_ARM_delivery_Version_response_CASE_Map_library_version_module_version: logos_delivery_Version_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_delivery_Version_response_t_value {
    pub arm_Map_failure: logos_delivery_Version_response_AR_Map_failure_t,
    pub arm_Map_library_version_module_version: logos_delivery_Version_response_AR_Map_library_version_module_version_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_delivery_Version_response_t {
    pub kind: logos_delivery_Version_response_KIND_t,
    pub value: logos_delivery_Version_response_t_value,
}
pub type logos_lcn_NS_metrics_source_Collect_metrics_response_KIND_t = u32;
pub const LOGOS_ARM_lcn_NS_metrics_source_Collect_metrics_response_CASE_Map_failure: logos_lcn_NS_metrics_source_Collect_metrics_response_KIND_t = 0;
pub const LOGOS_ARM_lcn_NS_metrics_source_Collect_metrics_response_CASE_Map_metrics: logos_lcn_NS_metrics_source_Collect_metrics_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_lcn_NS_metrics_source_Collect_metrics_response_t_value {
    pub arm_Map_failure: logos_lcn_NS_metrics_source_Collect_metrics_response_AR_Map_failure_t,
    pub arm_Map_metrics: logos_lcn_NS_metrics_source_Collect_metrics_response_AR_Map_metrics_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Collect_metrics_response_t {
    pub kind: logos_lcn_NS_metrics_source_Collect_metrics_response_KIND_t,
    pub value: logos_lcn_NS_metrics_source_Collect_metrics_response_t_value,
}
pub type logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_KIND_t = u32;
pub const LOGOS_ARM_lcn_NS_metrics_source_Collect_open_metrics_text_response_CASE_Map_failure: logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_KIND_t = 0;
pub const LOGOS_ARM_lcn_NS_metrics_source_Collect_open_metrics_text_response_CASE_Map_text: logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_t_value {
    pub arm_Map_failure: logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_AR_Map_failure_t,
    pub arm_Map_text: logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_AR_Map_text_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_t {
    pub kind: logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_KIND_t,
    pub value: logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_t_value,
}
pub type logos_delivery_Available_node_info_ids_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_delivery_Available_node_info_ids_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Connection_status_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_delivery_Connection_status_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Node_info_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_delivery_Node_info_id_t, *mut logos_delivery_Node_info_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Node_state_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_delivery_Node_state_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Send_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_delivery_Content_topic_t, bool, *const logos_delivery_Correlation_t, bool, bool, logos_bstr_size_0_1048576_t, usize, *mut logos_delivery_Send_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Start_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_delivery_Start_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Stop_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_delivery_Stop_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Subscribe_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_delivery_Content_topic_t, *mut logos_delivery_Subscribe_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Unsubscribe_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_delivery_Content_topic_t, *mut logos_delivery_Unsubscribe_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_delivery_Version_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_delivery_Version_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_lcn_NS_metrics_source_Collect_metrics_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_lcn_NS_metrics_source_Collect_metrics_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_lcn_NS_metrics_source_Collect_open_metrics_text_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_lcn_NS_metrics_source_Collect_open_metrics_text_response_t) -> sdk__::abi::c::logos_result_t;
}
