// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

pub use glide_core::client::{GlideRt, get_or_init_runtime};

/// Mirrors glide_core::client::NodeAddress (internal type, not protobuf).
pub struct NodeAddress {
    pub host: String,
    pub port: u16,
    pub unix_socket_path: Option<std::path::PathBuf>,
}

/// Mirrors glide_core::client::TlsMode (internal type).
#[derive(Clone, Copy, PartialEq)]
pub enum TlsMode {
    NoTls,
    SecureTls,
    InsecureTls,
}

use crate::ConnectionRequest;
use redis::{
    ClusterScanArgs, Cmd, Pipeline, PipelineRetryStrategy, PushInfo, RedisResult, RoutingInfo,
    ScanStateRC, Value,
};

pub struct ConnectionError;

impl ConnectionError {
    pub fn is_configuration(&self) -> bool {
        false
    }
}

/// Mock inflight tracker for Miri tests — no-op Drop.
pub struct MockInflightTracker;

use std::fmt;
impl fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "error")
    }
}

/// Mirrors glide_core::client::RequestKind.
pub enum RequestKind<'a> {
    Command(&'a Cmd),
    Batch(&'a Pipeline),
    Script,
}

/// Stands for redis::RequestMark, which the mock engine does not have.
pub struct RequestMark;

/// Stands for glide_core::client::RequestEntry, the place of a request among the in-flight
/// requests of the client. The mock client takes no in-flight slot, so it makes none.
pub struct RequestEntry;

#[derive(Clone)]
pub struct Client {
    _push_sender: Option<tokio::sync::mpsc::UnboundedSender<PushInfo>>,
}

impl Client {
    pub async fn new(
        _request: ConnectionRequest,
        push_sender: Option<tokio::sync::mpsc::UnboundedSender<PushInfo>>,
    ) -> Result<Self, ConnectionError> {
        Ok(Client {
            _push_sender: push_sender,
        })
    }

    pub fn send_pipeline<'a>(
        &'a mut self,
        _pipeline: &'a Pipeline,
        _routing: Option<RoutingInfo>,
        _raise_on_error: bool,
        _pipeline_timeout: Option<u32>,
        _pipeline_retry_strategy: PipelineRetryStrategy,
    ) -> redis::RedisFuture<'a, Value> {
        todo!()
    }

    pub fn send_transaction<'a>(
        &'a mut self,
        _pipeline: &'a Pipeline,
        _routing: Option<RoutingInfo>,
        _transaction_timeout: Option<u32>,
        _raise_on_error: bool,
    ) -> redis::RedisFuture<'a, Value> {
        todo!()
    }

    pub async fn invoke_script<'a>(
        &'a mut self,
        _hash: &'a str,
        _keys: &Vec<&[u8]>,
        _args: &Vec<&[u8]>,
        _routing: Option<RoutingInfo>,
    ) -> redis::RedisResult<Value> {
        todo!()
    }

    pub async fn update_connection_password(
        &mut self,
        _password: Option<String>,
        _immediate_auth: bool,
    ) -> redis::RedisResult<Value> {
        todo!()
    }

    pub fn send_command<'a>(
        &'a mut self,
        _cmd: &'a Cmd,
        _routing: Option<RoutingInfo>,
    ) -> redis::RedisFuture<'a, redis::Value> {
        todo!()
    }

    /// Mock of the entry of a request: no request takes an in-flight slot here, so none
    /// enters and every command goes through `send_command`, as before.
    pub fn enter_request(&self, _cmd: &Cmd) -> RedisResult<Option<RequestEntry>> {
        Ok(None)
    }

    /// Mock of the sending of a request that entered: none enters, so it is never called.
    pub fn send_command_entered<'a>(
        &'a mut self,
        _entry: RequestEntry,
        _cmd: &'a mut Cmd,
        _routing: Option<RoutingInfo>,
    ) -> redis::RedisFuture<'a, redis::Value> {
        todo!()
    }

    pub async fn cluster_scan<'a>(
        &'a mut self,
        _scan_state_cursor: &'a ScanStateRC,
        _cluster_scan_args: ClusterScanArgs,
    ) -> RedisResult<Value> {
        todo!()
    }

    pub async fn refresh_iam_token(&mut self) -> RedisResult<()> {
        todo!()
    }

    pub fn is_lazy(&self) -> bool {
        false
    }

    /// Mock of the notice of a caller that gives a request up: no request runs under a
    /// mark, so there is nothing to give up or to forget.
    pub fn request_mark(&self, _id: u64, _kind: RequestKind<'_>) -> Option<RequestMark> {
        None
    }

    pub fn as_request<F: std::future::Future>(_mark: Option<RequestMark>, request: F) -> F {
        request
    }

    pub fn abandon_request(&self, _id: u64) {}

    pub fn abandon_every_request(&self) {}

    pub fn forget_request(&self, _id: u64) {}

    /// Mock compression_manager method for Miri tests
    pub fn compression_manager(
        &self,
    ) -> Option<std::sync::Arc<crate::compression::CompressionManager>> {
        None
    }

    /// Mock reserve_inflight_request method for Miri tests
    pub fn reserve_inflight_request(&self) -> Option<MockInflightTracker> {
        Some(MockInflightTracker) // Always allow in mock
    }

    /// Mock cache_hit_rate method for Miri tests
    pub fn cache_hit_rate(&self) -> RedisResult<Value> {
        todo!()
    }

    /// Mock cache_miss_rate method for Miri tests
    pub fn cache_miss_rate(&self) -> RedisResult<Value> {
        todo!()
    }

    /// Mock cache_entry_count method for Miri tests
    pub fn cache_entry_count(&self) -> RedisResult<Value> {
        todo!()
    }

    /// Mock cache_evictions method for Miri tests
    pub fn cache_evictions(&self) -> RedisResult<Value> {
        todo!()
    }

    /// Mock cache_expirations method for Miri tests
    pub fn cache_expirations(&self) -> RedisResult<Value> {
        todo!()
    }

    /// Mock cache_total_lookups method for Miri tests
    pub fn cache_total_lookups(&self) -> RedisResult<Value> {
        todo!()
    }
}

// ─── MonitorClient stubs for miri-tests ──────────────────────────────────────

pub struct MonitorLine {
    pub timestamp: f64,
    pub db: i64,
    pub client_addr: String,
    pub command: String,
    pub args: Vec<String>,
}

pub type MonitorLineCallback = std::sync::Arc<dyn Fn(MonitorLine) + Send + Sync>;

pub struct MonitorClient;

impl MonitorClient {
    pub fn validate(
        _address: &NodeAddress,
        _redis_connection_info: &redis::RedisConnectionInfo,
        _tls_mode: TlsMode,
    ) -> redis::RedisResult<()> {
        Ok(())
    }

    pub async fn new(
        _address: &NodeAddress,
        _redis_connection_info: redis::RedisConnectionInfo,
        _tls_mode: TlsMode,
        _on_line: MonitorLineCallback,
    ) -> redis::RedisResult<Self> {
        Ok(MonitorClient)
    }

    pub async fn stop_async(self) {}

    pub fn stop(&mut self) {}
}
