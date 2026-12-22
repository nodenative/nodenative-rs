//! The routes of a plugin: handlers by method and URI template

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use http::Method;

use crate::request::{BoxError, IntoOutcome, Outcome, Request};
use crate::uri_template::{End, UriFormats, UriTemplate, UriTemplateError};

type BoxFuture = Pin<Box<dyn Future<Output = Result<Outcome, BoxError>> + Send>>;

/// A handler, shared by the threads of the server
type Handler = Arc<dyn Fn(Request) -> BoxFuture + Send + Sync>;

struct Route {
    template: UriTemplate,
    /// `None`: every method
    method: Option<Method>,
    /// Whole for a method, Segments for every method: the paths under the template too
    end: End,
    handler: Handler,
}

/// The routes of a plugin, under its path: a plugin at `/api` serves `/api/users` with `routes.get("/users", ...)`.
///
/// A route of a method ([`get`](Self::get), [`route`](Self::route)...) matches the whole path; one of every method
/// ([`any`](Self::any)) also the paths under it: `/files` gets `/files/a/b`. The routes that match a request run from
/// the one that matches the shortest part of the path, those of every method first at the same length, then in the
/// order they were added. Each one answers, or gives the request back for the next: [`Outcome`]. The values of the
/// template's parameters are in [`Request::values`], and what follows the matched part in [`Request::path`].
///
/// ```
/// use nodenative_http::{Routes, StatusCode, text};
///
/// let mut routes = Routes::default();
/// routes.get("/hello/:name", |request| async move {
///     let name = request.values().str("name").unwrap_or_default();
///     text(StatusCode::OK, format!("hello {name}"))
/// })?;
/// # Ok::<(), nodenative_http::UriTemplateError>(())
/// ```
#[derive(Default)]
pub struct Routes {
    formats: Arc<UriFormats>,
    routes: Vec<Route>,
}

impl fmt::Debug for Routes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let routes = self.routes.iter().map(|route| (&route.method, route.template.text()));
        f.debug_list().entries(routes).finish()
    }
}

impl Routes {
    /// Routes whose templates may use the formats: `{leg:Leg}`
    pub fn with_formats(formats: Arc<UriFormats>) -> Self {
        Self { formats, routes: Vec::new() }
    }

    /// A route of a method
    pub fn route<F, Fut>(
        &mut self,
        method: Method,
        path: &str,
        handler: F,
    ) -> Result<&mut Self, UriTemplateError>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.add(Some(method), path, handler)
    }

    /// A route of every method, for the path and the paths under it
    pub fn any<F, Fut>(&mut self, path: &str, handler: F) -> Result<&mut Self, UriTemplateError>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.add(None, path, handler)
    }

    pub fn get<F, Fut>(&mut self, path: &str, handler: F) -> Result<&mut Self, UriTemplateError>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.route(Method::GET, path, handler)
    }

    pub fn post<F, Fut>(&mut self, path: &str, handler: F) -> Result<&mut Self, UriTemplateError>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.route(Method::POST, path, handler)
    }

    pub fn put<F, Fut>(&mut self, path: &str, handler: F) -> Result<&mut Self, UriTemplateError>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.route(Method::PUT, path, handler)
    }

    pub fn delete<F, Fut>(&mut self, path: &str, handler: F) -> Result<&mut Self, UriTemplateError>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.route(Method::DELETE, path, handler)
    }

    pub fn patch<F, Fut>(&mut self, path: &str, handler: F) -> Result<&mut Self, UriTemplateError>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.route(Method::PATCH, path, handler)
    }

    fn add<F, Fut>(
        &mut self,
        method: Option<Method>,
        path: &str,
        handler: F,
    ) -> Result<&mut Self, UriTemplateError>
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        let path = if path.is_empty() { "/" } else { path };
        let template = UriTemplate::with_formats(path, &self.formats)?;
        let handler: Handler = Arc::new(move |request| {
            let future = handler(request);
            Box::pin(async move { future.await.into_outcome() })
        });
        let end = if method.is_some() { End::Whole } else { End::Segments };
        self.routes.push(Route { template, method, end, handler });
        Ok(self)
    }

    /// How many routes
    pub fn len(&self) -> usize {
        self.routes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    /// Runs the routes that match the request's [`path`](Request::path), until one answers. The request comes back
    /// when none did, with the path it had.
    pub async fn handle(&self, mut request: Request) -> Result<Outcome, BoxError> {
        // Length, of a method, index: on the stack for up to 16 routes
        let mut fixed = [(0, false, 0); 16];
        let mut more = Vec::new();
        let all = if self.routes.len() <= fixed.len() {
            &mut fixed[..self.routes.len()]
        } else {
            more.resize(self.routes.len(), (0, false, 0));
            &mut more[..]
        };
        let mut count = 0;
        for (index, route) in self.routes.iter().enumerate() {
            if route.method.as_ref().is_some_and(|method| method != request.method()) {
                continue;
            }
            if let Some(length) = route.template.matches(request.path(), route.end) {
                all[count] = (length, route.method.is_some(), index);
                count += 1;
            }
        }
        let matches = &mut all[..count];
        matches.sort_unstable(); // the index keeps the order of the routes at the same length
        let start = request.path_start();
        for &mut (_, _, index) in matches {
            let route = &self.routes[index];
            request.set_path_start(start);
            if !request.enter(&route.template, route.end) {
                continue;
            }
            match (route.handler)(request).await? {
                Outcome::Respond(response) => return Ok(Outcome::Respond(response)),
                Outcome::Next(next) => request = next,
            }
        }
        request.set_path_start(start);
        Ok(Outcome::Next(request))
    }
}
