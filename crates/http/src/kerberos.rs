//! The HTTP plugin of the users of Kerberos: KerberosAuth, SPNEGO (RFC 4559) with the GSSAPI of MIT Kerberos

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http::{HeaderValue, header};
use nodenative_config::Value;
use nodenative_engine::NodeResult;

use crate::auth::{BASE64, credentials_of, unauthorized, users_of};
use crate::gssapi::Credential;
use crate::json::entry;
use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::{BoxError, Outcome, Principal, Request};
use crate::routes::Routes;

/// The users of a Kerberos realm or an Active Directory domain, without a password: `Authorization: Negotiate` with
/// the ticket of the client for the service (SPNEGO, RFC 4559). It needs the feature `gssapi`, the GSSAPI of MIT
/// Kerberos. See `doc/http.md`.
///
/// A ticket is checked on tokio's blocking threads: the keytab and the replay cache are files. A wrong ticket gets 401;
/// a request without one, or of a user that the realm or the table doesn't have, goes on to the next plugins.
#[derive(Debug)]
pub struct KerberosAuth {
    credential: Arc<Credential>,
    /// Only its users, named without it
    realm: Option<String>,
    /// With `users`: those of the table, by name, with their roles
    users: Option<HashMap<String, Principal>>,
    /// An HTTP/1.1 connection keeps its user for its next requests
    keep_connection: bool,
}

impl HttpPlugin for KerberosAuth {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let entry = entry(ctx, "KerberosAuth", &["keytab", "principal", "realm", "users", "keepConnection"])?;
        let keytab = entry.get("keytab").map(Value::path).transpose()?;
        let principal = entry.get("principal").map(Value::to::<String>).transpose()?;
        let realm = entry.get("realm").map(Value::to::<String>).transpose()?;
        let users = match entry.get("users") {
            Some(value) => Some(
                users_of(ctx, Some(value), &entry)?
                    .users()
                    .iter()
                    .map(|user| (user.name.clone(), principal_of(&user.name, user.roles.clone())))
                    .collect(),
            ),
            None => None,
        };
        let keep_connection = entry.get("keepConnection").map(Value::to::<bool>).transpose()?.unwrap_or(true);
        let credential = Credential::new(keytab.as_deref(), principal.as_deref())
            .map_err(|error| entry.error(format!("KerberosAuth: {error}")))?;
        Ok(Self { credential: Arc::new(credential), realm, users, keep_connection })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.any("/", move |request| self.clone().authenticate(request))?;
        Ok(())
    }

    fn challenge(&self) -> Option<String> {
        Some("Negotiate".into())
    }
}

impl KerberosAuth {
    /// A request with a ticket gets its user, or 401; the others go on, with the user that their connection keeps
    async fn authenticate(self: Arc<Self>, mut request: Request) -> Result<Outcome, BoxError> {
        let token =
            request.header(header::AUTHORIZATION).and_then(|value| credentials_of(value, "Negotiate"));
        let Some(token) = token else {
            // Without keepConnection, this plugin keeps none
            if let Some(principal) = request.kept_principal() {
                request.set_principal(principal);
            }
            return Ok(Outcome::Next(request));
        };
        let input = match BASE64.decode(token) {
            Ok(input) if !input.is_empty() => input,
            _ => return Ok(unauthorized(&HeaderValue::from_static("Negotiate"))),
        };
        let credential = self.credential.clone();
        let accepted = tokio::task::spawn_blocking(move || credential.accept(&input)).await?;
        let reply = match accepted.token.is_empty() {
            true => HeaderValue::from_static("Negotiate"),
            false => HeaderValue::try_from(format!("Negotiate {}", STANDARD.encode(&accepted.token)))?,
        };
        let name = match accepted.name {
            Ok(name) => name,
            Err(error) => {
                tracing::info!("a Negotiate ticket is refused: {error}");
                request.keep_principal(None);
                return Ok(unauthorized(&reply));
            }
        };
        let Some(principal) = user_of(&name, self.realm.as_deref(), self.users.as_ref()) else {
            // Kerberos knows the user, this server doesn't: the plugins with roles answer
            tracing::info!("{name} is not a user here");
            request.keep_principal(None);
            return Ok(Outcome::Next(request));
        };
        if !accepted.token.is_empty() {
            request.add_response_header(header::WWW_AUTHENTICATE, reply); // the client authenticates the server
        }
        if self.keep_connection {
            request.keep_principal(Some(principal.clone()));
        }
        request.set_principal(principal);
        Ok(Outcome::Next(request))
    }
}

/// The user of a principal of Kerberos, `None` if it is not one here: of the realm, which its name doesn't have, and
/// of the table
fn user_of(
    principal: &str,
    realm: Option<&str>,
    users: Option<&HashMap<String, Principal>>,
) -> Option<Principal> {
    let name = match realm {
        Some(realm) => principal.rsplit_once('@').filter(|&(_, own)| own == realm)?.0,
        None => principal,
    };
    match users {
        Some(users) => users.get(name).cloned(),
        None => Some(principal_of(name, Vec::new())),
    }
}

fn principal_of(name: &str, roles: Vec<String>) -> Principal {
    Principal { name: name.into(), roles, scheme: "Negotiate".into() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn users_of_a_realm() {
        let user = |principal: &str, realm: Option<&str>, users: Option<&HashMap<String, Principal>>| {
            user_of(principal, realm, users).map(|user| format!("{} {}", user.name, user.roles.join(",")))
        };
        assert_eq!(user("alice@EXAMPLE.COM", None, None).as_deref(), Some("alice@EXAMPLE.COM "));
        let realm = Some("EXAMPLE.COM");
        assert_eq!(user("alice@EXAMPLE.COM", realm, None).as_deref(), Some("alice "));
        assert_eq!(user("alice@OTHER.COM", realm, None), None);
        assert_eq!(user("alice", realm, None), None);
        // The last @: a name may have one
        assert_eq!(user("a@b@EXAMPLE.COM", realm, None).as_deref(), Some("a@b "));
        let users = HashMap::from([("alice".to_owned(), principal_of("alice", vec!["admin".into()]))]);
        assert_eq!(user("alice@EXAMPLE.COM", realm, Some(&users)).as_deref(), Some("alice admin"));
        assert_eq!(user("bob@EXAMPLE.COM", realm, Some(&users)), None);
        assert_eq!(user("alice@EXAMPLE.COM", None, Some(&users)), None);
    }
}
