// delivery_module_client.rs: typed consumer client for module delivery_module, rendered by logos-sdk-gen
// from description format version 1. A sibling of delivery_module_types. Do not edit.
#![allow(dead_code, missing_docs, missing_debug_implementations, missing_copy_implementations, non_camel_case_types, non_snake_case, non_upper_case_globals, unreachable_pub, unused_braces, unused_imports, unused_mut, unused_parens, unused_unsafe, unused_qualifications, unused_results, unused_variables, trivial_casts, trivial_numeric_casts, clippy::all, clippy::pedantic, clippy::nursery, clippy::restriction)]

use super::delivery_module_types as t__;
use ::logos_sdk as sdk__;

/// Typed consumer client over a materialized [`sdk__::consumer::Route`].
#[derive(Clone, Debug)]
pub struct Client {
    route: sdk__::consumer::Route,
}

#[rustfmt::skip]
impl Client {
    /// Wraps a materialized route.
    pub fn new(route: sdk__::consumer::Route) -> Self { Self { route } }

    /// Borrows the underlying route handle.
    pub fn route(&self) -> &sdk__::consumer::Route { &self.route }

    /// Blocking call to `available_node_info_ids` (`delivery.available_node_info_ids`).
    pub fn available_node_info_ids(&self, request: &t__::delivery::AvailableNodeInfoIdsRequest) -> ::core::result::Result<t__::delivery::AvailableNodeInfoIdsResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::AvailableNodeInfoIdsRequest, t__::delivery::AvailableNodeInfoIdsResponse>("available_node_info_ids", request, false, false)
    }

    /// Asynchronous future call to `available_node_info_ids` (`delivery.available_node_info_ids`).
    pub fn available_node_info_ids_async(&self, request: &t__::delivery::AvailableNodeInfoIdsRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::AvailableNodeInfoIdsResponse> {
        self.route.call_async_typed::<t__::delivery::AvailableNodeInfoIdsRequest, t__::delivery::AvailableNodeInfoIdsResponse>("available_node_info_ids", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `available_node_info_ids` (`delivery.available_node_info_ids`).
    pub fn prepare_available_node_info_ids(&self, request: &t__::delivery::AvailableNodeInfoIdsRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::AvailableNodeInfoIdsResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::AvailableNodeInfoIdsRequest, t__::delivery::AvailableNodeInfoIdsResponse>("available_node_info_ids", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `collect_metrics` (`lcn.metrics_source.collect_metrics`).
    pub fn collect_metrics(&self, request: &t__::lcn::metrics_source::CollectMetricsRequest) -> ::core::result::Result<t__::lcn::metrics_source::CollectMetricsResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::lcn::metrics_source::CollectMetricsRequest, t__::lcn::metrics_source::CollectMetricsResponse>("collect_metrics", request, false, false)
    }

    /// Asynchronous future call to `collect_metrics` (`lcn.metrics_source.collect_metrics`).
    pub fn collect_metrics_async(&self, request: &t__::lcn::metrics_source::CollectMetricsRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::lcn::metrics_source::CollectMetricsResponse> {
        self.route.call_async_typed::<t__::lcn::metrics_source::CollectMetricsRequest, t__::lcn::metrics_source::CollectMetricsResponse>("collect_metrics", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `collect_metrics` (`lcn.metrics_source.collect_metrics`).
    pub fn prepare_collect_metrics(&self, request: &t__::lcn::metrics_source::CollectMetricsRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::lcn::metrics_source::CollectMetricsResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::lcn::metrics_source::CollectMetricsRequest, t__::lcn::metrics_source::CollectMetricsResponse>("collect_metrics", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `collect_open_metrics_text` (`lcn.metrics_source.collect_open_metrics_text`).
    pub fn collect_open_metrics_text(&self, request: &t__::lcn::metrics_source::CollectOpenMetricsTextRequest) -> ::core::result::Result<t__::lcn::metrics_source::CollectOpenMetricsTextResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::lcn::metrics_source::CollectOpenMetricsTextRequest, t__::lcn::metrics_source::CollectOpenMetricsTextResponse>("collect_open_metrics_text", request, false, false)
    }

    /// Asynchronous future call to `collect_open_metrics_text` (`lcn.metrics_source.collect_open_metrics_text`).
    pub fn collect_open_metrics_text_async(&self, request: &t__::lcn::metrics_source::CollectOpenMetricsTextRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::lcn::metrics_source::CollectOpenMetricsTextResponse> {
        self.route.call_async_typed::<t__::lcn::metrics_source::CollectOpenMetricsTextRequest, t__::lcn::metrics_source::CollectOpenMetricsTextResponse>("collect_open_metrics_text", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `collect_open_metrics_text` (`lcn.metrics_source.collect_open_metrics_text`).
    pub fn prepare_collect_open_metrics_text(&self, request: &t__::lcn::metrics_source::CollectOpenMetricsTextRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::lcn::metrics_source::CollectOpenMetricsTextResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::lcn::metrics_source::CollectOpenMetricsTextRequest, t__::lcn::metrics_source::CollectOpenMetricsTextResponse>("collect_open_metrics_text", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `connection_status` (`delivery.connection_status`).
    pub fn connection_status(&self, request: &t__::delivery::ConnectionStatusRequest) -> ::core::result::Result<t__::delivery::ConnectionStatusResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::ConnectionStatusRequest, t__::delivery::ConnectionStatusResponse>("connection_status", request, false, false)
    }

    /// Asynchronous future call to `connection_status` (`delivery.connection_status`).
    pub fn connection_status_async(&self, request: &t__::delivery::ConnectionStatusRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::ConnectionStatusResponse> {
        self.route.call_async_typed::<t__::delivery::ConnectionStatusRequest, t__::delivery::ConnectionStatusResponse>("connection_status", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `connection_status` (`delivery.connection_status`).
    pub fn prepare_connection_status(&self, request: &t__::delivery::ConnectionStatusRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::ConnectionStatusResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::ConnectionStatusRequest, t__::delivery::ConnectionStatusResponse>("connection_status", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `node_info` (`delivery.node_info`).
    pub fn node_info(&self, request: &t__::delivery::NodeInfoRequest) -> ::core::result::Result<t__::delivery::NodeInfoResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::NodeInfoRequest, t__::delivery::NodeInfoResponse>("node_info", request, false, false)
    }

    /// Asynchronous future call to `node_info` (`delivery.node_info`).
    pub fn node_info_async(&self, request: &t__::delivery::NodeInfoRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::NodeInfoResponse> {
        self.route.call_async_typed::<t__::delivery::NodeInfoRequest, t__::delivery::NodeInfoResponse>("node_info", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `node_info` (`delivery.node_info`).
    pub fn prepare_node_info(&self, request: &t__::delivery::NodeInfoRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::NodeInfoResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::NodeInfoRequest, t__::delivery::NodeInfoResponse>("node_info", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `node_state` (`delivery.node_state`).
    pub fn node_state(&self, request: &t__::delivery::NodeStateRequest) -> ::core::result::Result<t__::delivery::NodeStateResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::NodeStateRequest, t__::delivery::NodeStateResponse>("node_state", request, false, false)
    }

    /// Asynchronous future call to `node_state` (`delivery.node_state`).
    pub fn node_state_async(&self, request: &t__::delivery::NodeStateRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::NodeStateResponse> {
        self.route.call_async_typed::<t__::delivery::NodeStateRequest, t__::delivery::NodeStateResponse>("node_state", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `node_state` (`delivery.node_state`).
    pub fn prepare_node_state(&self, request: &t__::delivery::NodeStateRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::NodeStateResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::NodeStateRequest, t__::delivery::NodeStateResponse>("node_state", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `send` (`delivery.send`).
    pub fn send(&self, request: &t__::delivery::SendRequest) -> ::core::result::Result<t__::delivery::SendResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::SendRequest, t__::delivery::SendResponse>("send", request, false, false)
    }

    /// Asynchronous future call to `send` (`delivery.send`).
    pub fn send_async(&self, request: &t__::delivery::SendRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::SendResponse> {
        self.route.call_async_typed::<t__::delivery::SendRequest, t__::delivery::SendResponse>("send", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `send` (`delivery.send`).
    pub fn prepare_send(&self, request: &t__::delivery::SendRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::SendResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::SendRequest, t__::delivery::SendResponse>("send", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `start` (`delivery.start`).
    pub fn start(&self, request: &t__::delivery::StartRequest) -> ::core::result::Result<t__::delivery::StartResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::StartRequest, t__::delivery::StartResponse>("start", request, false, false)
    }

    /// Asynchronous future call to `start` (`delivery.start`).
    pub fn start_async(&self, request: &t__::delivery::StartRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::StartResponse> {
        self.route.call_async_typed::<t__::delivery::StartRequest, t__::delivery::StartResponse>("start", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `start` (`delivery.start`).
    pub fn prepare_start(&self, request: &t__::delivery::StartRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::StartResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::StartRequest, t__::delivery::StartResponse>("start", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `stop` (`delivery.stop`).
    pub fn stop(&self, request: &t__::delivery::StopRequest) -> ::core::result::Result<t__::delivery::StopResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::StopRequest, t__::delivery::StopResponse>("stop", request, false, false)
    }

    /// Asynchronous future call to `stop` (`delivery.stop`).
    pub fn stop_async(&self, request: &t__::delivery::StopRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::StopResponse> {
        self.route.call_async_typed::<t__::delivery::StopRequest, t__::delivery::StopResponse>("stop", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `stop` (`delivery.stop`).
    pub fn prepare_stop(&self, request: &t__::delivery::StopRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::StopResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::StopRequest, t__::delivery::StopResponse>("stop", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `subscribe` (`delivery.subscribe`).
    pub fn subscribe(&self, request: &t__::delivery::SubscribeRequest) -> ::core::result::Result<t__::delivery::SubscribeResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::SubscribeRequest, t__::delivery::SubscribeResponse>("subscribe", request, false, false)
    }

    /// Asynchronous future call to `subscribe` (`delivery.subscribe`).
    pub fn subscribe_async(&self, request: &t__::delivery::SubscribeRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::SubscribeResponse> {
        self.route.call_async_typed::<t__::delivery::SubscribeRequest, t__::delivery::SubscribeResponse>("subscribe", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `subscribe` (`delivery.subscribe`).
    pub fn prepare_subscribe(&self, request: &t__::delivery::SubscribeRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::SubscribeResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::SubscribeRequest, t__::delivery::SubscribeResponse>("subscribe", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `unsubscribe` (`delivery.unsubscribe`).
    pub fn unsubscribe(&self, request: &t__::delivery::UnsubscribeRequest) -> ::core::result::Result<t__::delivery::UnsubscribeResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::UnsubscribeRequest, t__::delivery::UnsubscribeResponse>("unsubscribe", request, false, false)
    }

    /// Asynchronous future call to `unsubscribe` (`delivery.unsubscribe`).
    pub fn unsubscribe_async(&self, request: &t__::delivery::UnsubscribeRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::UnsubscribeResponse> {
        self.route.call_async_typed::<t__::delivery::UnsubscribeRequest, t__::delivery::UnsubscribeResponse>("unsubscribe", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `unsubscribe` (`delivery.unsubscribe`).
    pub fn prepare_unsubscribe(&self, request: &t__::delivery::UnsubscribeRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::UnsubscribeResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::UnsubscribeRequest, t__::delivery::UnsubscribeResponse>("unsubscribe", request, timeout_ms, false, false, on_done)
    }

    /// Blocking call to `version` (`delivery.version`).
    pub fn version(&self, request: &t__::delivery::VersionRequest) -> ::core::result::Result<t__::delivery::VersionResponse, sdk__::failure::Failure> {
        self.route.call_typed::<t__::delivery::VersionRequest, t__::delivery::VersionResponse>("version", request, false, false)
    }

    /// Asynchronous future call to `version` (`delivery.version`).
    pub fn version_async(&self, request: &t__::delivery::VersionRequest, timeout_ms: ::core::option::Option<u64>) -> sdk__::consumer::AsyncCall<t__::delivery::VersionResponse> {
        self.route.call_async_typed::<t__::delivery::VersionRequest, t__::delivery::VersionResponse>("version", request, timeout_ms, false, false)
    }

    /// Prepares an asynchronous callback call to `version` (`delivery.version`).
    pub fn prepare_version(&self, request: &t__::delivery::VersionRequest, timeout_ms: ::core::option::Option<u64>, on_done: impl ::core::ops::FnOnce(::core::result::Result<t__::delivery::VersionResponse, sdk__::failure::Failure>) + Send + 'static) -> ::core::result::Result<sdk__::consumer::PreparedCall, sdk__::failure::Failure> {
        self.route.prepare_typed::<t__::delivery::VersionRequest, t__::delivery::VersionResponse>("version", request, timeout_ms, false, false, on_done)
    }

    /// Subscribes to event `delivery.connection_status_changed_event` (G339 1024 delivery bound).
    pub fn subscribe_connection_status_changed_event(&self, on_event: impl ::core::ops::Fn(t__::delivery::ConnectionStatusChangedEvent) + Send + Sync + 'static, on_end: ::core::option::Option<sdk__::consumer::SubscriptionEndCallback>) -> ::core::result::Result<sdk__::consumer::Subscription, sdk__::failure::Failure> {
        self.route.subscribe::<t__::delivery::ConnectionStatusChangedEvent>(on_event, on_end)
    }

    /// Subscribes to event `delivery.message_error_event` (G339 1024 delivery bound).
    pub fn subscribe_message_error_event(&self, on_event: impl ::core::ops::Fn(t__::delivery::MessageErrorEvent) + Send + Sync + 'static, on_end: ::core::option::Option<sdk__::consumer::SubscriptionEndCallback>) -> ::core::result::Result<sdk__::consumer::Subscription, sdk__::failure::Failure> {
        self.route.subscribe::<t__::delivery::MessageErrorEvent>(on_event, on_end)
    }

    /// Subscribes to event `delivery.message_propagated_event` (G339 1024 delivery bound).
    pub fn subscribe_message_propagated_event(&self, on_event: impl ::core::ops::Fn(t__::delivery::MessagePropagatedEvent) + Send + Sync + 'static, on_end: ::core::option::Option<sdk__::consumer::SubscriptionEndCallback>) -> ::core::result::Result<sdk__::consumer::Subscription, sdk__::failure::Failure> {
        self.route.subscribe::<t__::delivery::MessagePropagatedEvent>(on_event, on_end)
    }

    /// Subscribes to event `delivery.message_queued_event` (G339 1024 delivery bound).
    pub fn subscribe_message_queued_event(&self, on_event: impl ::core::ops::Fn(t__::delivery::MessageQueuedEvent) + Send + Sync + 'static, on_end: ::core::option::Option<sdk__::consumer::SubscriptionEndCallback>) -> ::core::result::Result<sdk__::consumer::Subscription, sdk__::failure::Failure> {
        self.route.subscribe::<t__::delivery::MessageQueuedEvent>(on_event, on_end)
    }

    /// Subscribes to event `delivery.message_received_event` (G339 1024 delivery bound).
    pub fn subscribe_message_received_event(&self, on_event: impl ::core::ops::Fn(t__::delivery::MessageReceivedEvent) + Send + Sync + 'static, on_end: ::core::option::Option<sdk__::consumer::SubscriptionEndCallback>) -> ::core::result::Result<sdk__::consumer::Subscription, sdk__::failure::Failure> {
        self.route.subscribe::<t__::delivery::MessageReceivedEvent>(on_event, on_end)
    }

    /// Subscribes to event `delivery.message_sent_event` (G339 1024 delivery bound).
    pub fn subscribe_message_sent_event(&self, on_event: impl ::core::ops::Fn(t__::delivery::MessageSentEvent) + Send + Sync + 'static, on_end: ::core::option::Option<sdk__::consumer::SubscriptionEndCallback>) -> ::core::result::Result<sdk__::consumer::Subscription, sdk__::failure::Failure> {
        self.route.subscribe::<t__::delivery::MessageSentEvent>(on_event, on_end)
    }

    /// Subscribes to event `delivery.node_state_changed_event` (G339 1024 delivery bound).
    pub fn subscribe_node_state_changed_event(&self, on_event: impl ::core::ops::Fn(t__::delivery::NodeStateChangedEvent) + Send + Sync + 'static, on_end: ::core::option::Option<sdk__::consumer::SubscriptionEndCallback>) -> ::core::result::Result<sdk__::consumer::Subscription, sdk__::failure::Failure> {
        self.route.subscribe::<t__::delivery::NodeStateChangedEvent>(on_event, on_end)
    }

}
