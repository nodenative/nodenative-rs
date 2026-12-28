//! The [`HttpServer`] node: HTTP/1.1, HTTP/2 and HTTP/3, with plugins that the config mounts at paths ([`HttpPlugin`]), their
//! [`Routes`], and the [`UriTemplate`]s of both. See `doc/http.md`.
//!
//! A program gets the node type with [`add_nodes`], or with `Registry::collect` if it names this crate
//! (`use nodenative_http as _;`). The plugin types are nodenative's own ([`StaticFile`], [`MsgPublisher`],
//! [`MsgSubscriber`], [`Lvc`], [`Symbols`], [`TablePlugin`], the authentications) and those of
//! [`register_http_plugin!`], or those of [`add_server`].

mod auth;
mod certificate;
mod gssapi;
mod json;
mod jwt;
mod kerberos;
mod messages;
mod oauth;
mod plugin;
mod quic;
mod request;
mod routes;
mod server;
mod static_file;
mod subscriber;
mod symbols;
mod table;
mod tls;
mod uri_template;
mod websocket;

use std::sync::Arc;

use nodenative_engine::Registry;

pub use auth::{
    BasicAuth, PASSWORD_ITERATIONS, SslAuth, TokenAuth, User, Users, hash_password, new_token, split_roles,
    token_hash, verify_password,
};
pub use certificate::{CertificateError, PeerCertificate};
/// The types of the `http` crate that routes use, so that a plugin needs no version of its own
pub use http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, Version, header};
pub use kerberos::KerberosAuth;
pub use messages::{Lvc, MsgPublisher};
pub use oauth::OAuth;
pub use plugin::{HttpPlugin, HttpPlugins, HttpRegistryError, PluginContext};
pub use request::{
    Body, BoxError, IntoOutcome, Outcome, Principal, Request, Response, body, empty, json, text,
};
pub use routes::Routes;
pub use server::HttpServer;
pub use static_file::StaticFile;
pub use subscriber::MsgSubscriber;
pub use symbols::Symbols;
pub use table::TablePlugin;
pub use uri_template::{End, UriFormats, UriTemplate, UriTemplateError, UriValue};
pub use websocket::{WebSocket, WebSocketClosed, WebSocketMessage, WebSocketOptions};

/// For the macros
#[doc(hidden)]
pub mod __private {
    pub use crate::plugin::PluginRegistration;
    pub use inventory;
}

nodenative_engine::register_node!(HttpServer);

/// Adds the node type `HttpServer` to a registry, with the plugin types of [`HttpPlugins::collect`]
pub fn add_nodes(registry: &mut Registry) -> Result<&mut Registry, HttpRegistryError> {
    Ok(registry.add_node::<HttpServer>("HttpServer")?)
}

/// Adds the node type `HttpServer` to a registry, with the plugin types and formats of `plugins`
pub fn add_server(registry: &mut Registry, plugins: HttpPlugins) -> Result<&mut Registry, HttpRegistryError> {
    let plugins = Arc::new(plugins);
    Ok(registry.add_node_with("HttpServer", move |ctx| HttpServer::with_plugins(ctx, &plugins))?)
}
