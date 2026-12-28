//! Plugins of the HttpServer node: the trait, what a plugin gets when it is created, and the types a node can create

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use nodenative_config::{Kind, Value};
use nodenative_engine::{NodeContext, NodeResult};
use serde::de::DeserializeOwned;

use crate::auth::{BasicAuth, SslAuth, TokenAuth};
use crate::kerberos::KerberosAuth;
use crate::messages::{Lvc, MsgPublisher};
use crate::oauth::OAuth;
use crate::routes::Routes;
use crate::server::HttpServer;
use crate::static_file::StaticFile;
use crate::subscriber::MsgSubscriber;
use crate::symbols::Symbols;
use crate::table::TablePlugin;
use crate::uri_template::{UriFormats, UriTemplateError};

/// A plugin of an [`HttpServer`], created from an entry of its `plugins` by the type the entry names. It adds its
/// routes once, and they run on every thread of the server: what they share must be read only, or thread safe.
///
/// ```
/// use std::sync::Arc;
///
/// use nodenative::NodeResult;
/// use nodenative_http::{HttpPlugin, PluginContext, Routes, StatusCode, text};
/// use serde::Deserialize;
///
/// struct Hello {
///     greeting: String,
/// }
///
/// #[derive(Deserialize)]
/// #[serde(deny_unknown_fields)]
/// struct HelloParams {
///     greeting: Option<String>,
/// }
///
/// impl HttpPlugin for Hello {
///     fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
///         let params: HelloParams = ctx.params()?;
///         Ok(Self { greeting: params.greeting.unwrap_or_else(|| "hello".into()) })
///     }
///
///     fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
///         routes.get("/hello/:name", move |request| {
///             let hello = self.clone();
///             async move {
///                 let name = request.values().str("name").unwrap_or_default();
///                 text(StatusCode::OK, format!("{} {name}", hello.greeting))
///             }
///         })?;
///         Ok(())
///     }
/// }
///
/// nodenative_http::register_http_plugin!(Hello);
/// ```
pub trait HttpPlugin: Send + Sync + 'static {
    /// Creates the plugin from its entry, in the node's `new`: before the engine starts. An error fails the
    /// configuration; [`Value::error`] gives it the place in the config.
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self>
    where
        Self: Sized;

    /// Adds the plugin's routes, which the node mounts at the plugin's path, right after [`new`](Self::new)
    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult;

    /// A plugin that authenticates: its challenge for the `WWW-Authenticate` of a 401, e.g. `Basic realm="web"`. The
    /// node answers 401 with the challenges of its plugins when a plugin with `roles` gets a request without a user.
    fn challenge(&self) -> Option<String> {
        None
    }

    /// Called when the server starts to listen, in its runtime: the plugin may start tasks there (`tokio::spawn`),
    /// e.g. to read what its requests need. They are dropped when the server stops. Nothing by default.
    fn start(self: Arc<Self>) {}
}

/// A function a plugin runs on the node's thread, and when it has work next if the plugin knows
pub(crate) struct Poller {
    pub poll: Box<dyn Fn() -> bool>,
    /// `None`: the thread calls `poll` every `interval` while it sleeps
    pub due: Option<Box<dyn Fn() -> Option<Instant>>>,
}

/// What a plugin gets when it is created: its entry, and the node's context
pub struct PluginContext<'a, 'b> {
    node: &'a mut NodeContext<'b, HttpServer>,
    pollers: &'a mut Vec<Poller>,
    entry: &'a Value,
    /// The entry without `type`, `path` and `roles`
    params: Value,
    formats: &'a Arc<UriFormats>,
    /// The plugin read its keys: else, a key is an error
    read: bool,
    /// A listener of the node asks the clients for a certificate
    client_certificates: bool,
}

/// The keys of an entry that the node reads
pub(crate) const NODE_KEYS: [&str; 3] = ["type", "path", "roles"];

impl<'a, 'b> PluginContext<'a, 'b> {
    pub(crate) fn new(
        node: &'a mut NodeContext<'b, HttpServer>,
        pollers: &'a mut Vec<Poller>,
        entry: &'a Value,
        formats: &'a Arc<UriFormats>,
        client_certificates: bool,
    ) -> Self {
        let mut params = Value::new(Kind::Map(Vec::new()), entry.location.clone());
        if let (Kind::Map(entries), Kind::Map(own)) = (&entry.kind, &mut params.kind) {
            own.extend(entries.iter().filter(|e| !NODE_KEYS.contains(&e.key.as_str())).cloned());
        }
        Self { node, pollers, entry, params, formats, read: false, client_certificates }
    }

    /// The keys of the entry besides `type`, `path` and `roles`. Errors have the place of the wrong value; add
    /// `#[serde(deny_unknown_fields)]` to refuse unknown keys. A plugin that reads neither these nor
    /// [`entry`](Self::entry) gets no keys: one is an error.
    pub fn params<P: DeserializeOwned>(&mut self) -> NodeResult<P> {
        self.read = true;
        Ok(self.params.to()?)
    }

    /// The whole entry of the config: the plugin checks its keys
    pub fn entry(&mut self) -> &Value {
        self.read = true;
        self.entry
    }

    /// A listener of the node asks the clients for a certificate: it has `clientCa`
    pub fn asks_client_certificates(&self) -> bool {
        self.client_certificates
    }

    /// The formats of the node's URI templates, for templates of the plugin's own
    pub fn formats(&self) -> &Arc<UriFormats> {
        self.formats
    }

    /// The context of the node: its name, publishers, subscribers, tables
    pub fn node(&mut self) -> &mut NodeContext<'b, HttpServer> {
        self.node
    }

    /// Calls `poll` again and again on the node's thread, from the end of the start until the server closed, also
    /// while it waits for the requests that run: for what only that thread may do, e.g. publish what the requests
    /// bring. The routes run on the threads of the server, and send it the work. It returns whether it did something,
    /// and must not block. While the thread sleeps, it calls `poll` every `interval`: [`poll_due`](Self::poll_due)
    /// for a plugin that knows when it has work.
    pub fn poll(&mut self, poll: impl Fn() -> bool + 'static) {
        self.pollers.push(Poller { poll: Box::new(poll), due: None });
    }

    /// The same, for a plugin that knows when it has work, as
    /// [`NodeContext::poll_due`](nodenative_engine::NodeContext::poll_due): when the routes wake the thread with the
    /// node's [`waker`](nodenative_engine::NodeContext::waker) after they sent the work, when the node's ring gets a
    /// message, and at the time that `due` gives (`None`: no timer). A thread that sleeps calls `poll` then, and not
    /// every `interval`.
    pub fn poll_due(
        &mut self,
        poll: impl Fn() -> bool + 'static,
        due: impl Fn() -> Option<Instant> + 'static,
    ) {
        self.pollers.push(Poller { poll: Box::new(poll), due: Some(Box::new(due)) });
    }

    /// A key the plugin didn't read, if any
    pub(crate) fn unread(&self) -> Option<&nodenative_config::Entry> {
        let Kind::Map(entries) = &self.params.kind else { return None };
        entries.first().filter(|_| !self.read)
    }
}

impl fmt::Debug for PluginContext<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PluginContext").field("node", &self.node).field("params", &self.params).finish()
    }
}

/// Creates a plugin of a type
type Factory = Arc<dyn Fn(&mut PluginContext<'_, '_>) -> NodeResult<Arc<dyn HttpPlugin>> + Send + Sync>;

/// Registrations that don't fit together: a plugin type or a format twice, or a format that can't be used
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HttpRegistryError {
    #[error("HTTP plugin {0} is registered twice")]
    PluginTwice(String),
    #[error(transparent)]
    Format(#[from] UriTemplateError),
    #[error("the HTTP plugins have conflicts:\n  {}", .0.join("\n  "))]
    Conflicts(Vec<String>),
    #[error(transparent)]
    Registry(#[from] nodenative_engine::RegistryError),
}

/// One `register_http_plugin!` of the program, run by [`HttpPlugins::collect`]
#[doc(hidden)]
#[derive(Debug)]
pub struct PluginRegistration(pub fn(&mut HttpPlugins) -> Result<(), HttpRegistryError>);

inventory::collect!(PluginRegistration);

/// The plugin types an [`HttpServer`] can create, by the name the config gives them, and the formats of its URI
/// templates
#[derive(Clone)]
pub struct HttpPlugins {
    types: BTreeMap<String, Factory>,
    formats: Arc<UriFormats>,
}

impl fmt::Debug for HttpPlugins {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpPlugins")
            .field("types", &self.types.keys())
            .field("formats", &self.formats)
            .finish()
    }
}

impl Default for HttpPlugins {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpPlugins {
    /// With the plugin types of nodenative: [`StaticFile`], [`MsgPublisher`], [`MsgSubscriber`], [`Lvc`],
    /// [`Symbols`], [`TablePlugin`] (`Table`), [`BasicAuth`], [`TokenAuth`], [`SslAuth`], [`OAuth`], [`KerberosAuth`]
    pub fn new() -> Self {
        let mut plugins = Self { types: BTreeMap::new(), formats: Arc::default() };
        plugins
            .add_plugin::<StaticFile>("StaticFile")
            .and_then(|plugins| plugins.add_plugin::<MsgPublisher>("MsgPublisher"))
            .and_then(|plugins| plugins.add_plugin::<MsgSubscriber>("MsgSubscriber"))
            .and_then(|plugins| plugins.add_plugin::<Lvc>("Lvc"))
            .and_then(|plugins| plugins.add_plugin::<Symbols>("Symbols"))
            .and_then(|plugins| plugins.add_plugin::<TablePlugin>("Table"))
            .and_then(|plugins| plugins.add_plugin::<BasicAuth>("BasicAuth"))
            .and_then(|plugins| plugins.add_plugin::<TokenAuth>("TokenAuth"))
            .and_then(|plugins| plugins.add_plugin::<SslAuth>("SslAuth"))
            .and_then(|plugins| plugins.add_plugin::<OAuth>("OAuth"))
            .and_then(|plugins| plugins.add_plugin::<KerberosAuth>("KerberosAuth"))
            .expect("names of their own");
        plugins
    }

    /// Those of nodenative, and the plugin types registered with [`register_http_plugin!`](crate::register_http_plugin)
    /// in the crates that are linked. Lists every conflict.
    pub fn collect() -> Result<Self, HttpRegistryError> {
        let mut plugins = Self::new();
        let mut errors = Vec::new();
        for registration in inventory::iter::<PluginRegistration> {
            if let Err(error) = (registration.0)(&mut plugins) {
                errors.push(error.to_string());
            }
        }
        if errors.is_empty() {
            return Ok(plugins);
        }
        errors.sort(); // the order of the registrations is the linker's
        Err(HttpRegistryError::Conflicts(errors))
    }

    /// A plugin type, under the name the config uses
    pub fn add_plugin<P: HttpPlugin>(&mut self, name: &str) -> Result<&mut Self, HttpRegistryError> {
        self.add_plugin_with(name, P::new)
    }

    /// A plugin type created by a function instead of [`HttpPlugin::new`], e.g. with more than the config has
    pub fn add_plugin_with<P: HttpPlugin>(
        &mut self,
        name: &str,
        new: impl Fn(&mut PluginContext<'_, '_>) -> NodeResult<P> + Send + Sync + 'static,
    ) -> Result<&mut Self, HttpRegistryError> {
        if self.types.contains_key(name) {
            return Err(HttpRegistryError::PluginTwice(name.into()));
        }
        let factory: Factory = Arc::new(move |ctx| Ok(Arc::new(new(ctx)?) as Arc<dyn HttpPlugin>));
        self.types.insert(name.into(), factory);
        Ok(self)
    }

    /// A format of the URI templates of the plugins' paths and routes: `{leg:Leg}`. Its template may use the formats
    /// added before.
    pub fn add_format(&mut self, name: &str, template: &str) -> Result<&mut Self, HttpRegistryError> {
        Arc::make_mut(&mut self.formats).add(name, template)?;
        Ok(self)
    }

    pub fn formats(&self) -> &Arc<UriFormats> {
        &self.formats
    }

    /// The names of the plugin types, sorted
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.types.keys().map(String::as_str)
    }

    pub(crate) fn create(
        &self,
        name: &str,
        ctx: &mut PluginContext<'_, '_>,
    ) -> Option<NodeResult<Arc<dyn HttpPlugin>>> {
        self.types.get(name).map(|factory| factory(ctx))
    }
}

/// Registers plugin types of the [`HttpServer`], under the names of the Rust types, for [`HttpPlugins::collect`]:
/// `register_http_plugin!(Hello);`
///
/// The linker drops a library crate that the program never names, and its registrations with it: write
/// `use my_plugins as _;` in the program.
#[macro_export]
macro_rules! register_http_plugin {
    ($($plugin:ident),+ $(,)?) => {$(
        $crate::__private::inventory::submit! {
            $crate::__private::PluginRegistration(|plugins| plugins.add_plugin::<$plugin>(stringify!($plugin)).map(drop))
        }
    )+};
}
