//! Official Suyori Simkl library synchronization plugin.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod config;
pub mod service;
pub mod simkl;

use std::sync::Arc;

use suyori_contracts::connectrpc::Router;
use suyori_contracts::suyori::plugin::v1::LibraryPluginServiceExt;
use suyori_plugin_sdk::PluginServer;

pub use config::{SimklConfig, SimklConfigError};
pub use service::{PLUGIN_ID, PLUGIN_LICENSE_SPDX, PLUGIN_NAME, SimklLibraryPlugin};

/// Assemble a ConnectRPC [`Router`] exposing `PluginService` and `LibraryPluginService`.
///
/// Suitable for mounting in-process inside `plugin-runner` or testing in memory.
pub fn build_router(config: SimklConfig) -> Router {
    let plugin = SimklLibraryPlugin::new(config);
    PluginServer::with_lifecycle(plugin.clone())
        .register(|router| Arc::new(plugin).register(router))
        .into_router()
}
