//! KerberosAuth: tickets of a realm of MIT Kerberos, from a KDC that the test starts, over HTTP/1.1, HTTP/2 and
//! HTTP/3. The cases of `HttpServer_test.cpp` of the C++ nodenative. Without the feature `gssapi`, the configuration
//! fails.

use std::sync::Arc;

use http::StatusCode;
use nodenative::config::parse_yaml;
use nodenative::http::{HttpPlugin, PluginContext, Routes, add_nodes, text};
use nodenative::{Engine, NodeResult, Registry};

mod common;

/// Answers with the user: `name roles by scheme`, or `nobody`
struct WhoAmI;

impl HttpPlugin for WhoAmI {
    fn new(_: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        Ok(Self)
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/who", |request| async move {
            let who = match request.principal() {
                Some(user) => format!("{} {} by {}", user.name, user.roles.join(","), user.scheme),
                None => "nobody".into(),
            };
            text(StatusCode::OK, who)
        })?;
        Ok(())
    }
}

nodenative::http::register_http_plugin!(WhoAmI);

fn new_engine() -> Engine {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    Engine::new(registry)
}

#[cfg(not(feature = "gssapi"))]
#[test]
fn kerberos_needs_the_feature_gssapi() {
    let config = "nodes:\n  - { type: HttpServer, name: web, params: { listeners: [{ http: '127.0.0.1:0' }], \
                  plugins: [{ type: KerberosAuth }] } }\n";
    let error = new_engine().configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap_err().to_string();
    let column = config.find("{ type: KerberosAuth").unwrap() - config.find("\n").unwrap();
    assert_eq!(
        error,
        format!(
            "node web, new: a.yaml:2:{column}: KerberosAuth: nodenative-http is built without the feature gssapi, the \
             GSSAPI of MIT Kerberos"
        )
    );
}

#[cfg(feature = "gssapi")]
mod realm {
    //! A realm of Kerberos for the test, and the client's side of SPNEGO

    use std::ffi::{CString, c_char, c_int, c_void};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::ptr;
    use std::time::{Duration, Instant};

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;

    pub const NAME: &str = "NN.TEST";

    /// A realm of Kerberos: a KDC of MIT on a free port, its database in a folder of its own, a keytab for the service
    /// HTTP/localhost and one for each user. The library of this process finds it through `KRB5_CONFIG`.
    pub struct Realm {
        pub folder: PathBuf,
        kdc: Child,
    }

    impl Realm {
        /// `None` without MIT's KDC
        pub fn new(users: &[&str]) -> Option<Self> {
            let sbin = Path::new(env!("NNATIVE_KRB5_SBIN"));
            if !sbin.join("krb5kdc").is_file() || !sbin.join("kadmin.local").is_file() {
                eprintln!("skipped: no KDC of MIT Kerberos in {}", sbin.display());
                return None;
            }
            let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
            let folder = std::env::temp_dir().join(format!("nn-kdc-{}-{port}", std::process::id()));
            std::fs::create_dir_all(&folder).unwrap();
            let config = folder.join("krb5.conf");
            std::fs::write(
                &config,
                format!(
                    "[libdefaults]\n default_realm = {NAME}\n dns_lookup_kdc = false\n dns_lookup_realm = false\n \
                     dns_canonicalize_hostname = false\n qualify_shortname = \"\"\n rdns = false\n \
                     udp_preference_limit = 1\n[realms]\n {NAME} = {{\n  kdc = 127.0.0.1:{port}\n }}\n\
                     [domain_realm]\n localhost = {NAME}\n"
                ),
            )
            .unwrap();
            let profile = folder.join("kdc.conf");
            std::fs::write(
                &profile,
                format!(
                    "[realms]\n {NAME} = {{\n  database_name = {}\n  key_stash_file = {}\n  kdc_listen = \
                     127.0.0.1:{port}\n  kdc_tcp_listen = 127.0.0.1:{port}\n }}\n[logging]\n kdc = FILE:{}\n",
                    folder.join("principal").display(),
                    folder.join("stash").display(),
                    folder.join("kdc.log").display()
                ),
            )
            .unwrap();
            // SAFETY: the only test of this program, before it starts a thread: no other thread reads the environment
            unsafe {
                std::env::set_var("KRB5_CONFIG", &config);
                std::env::set_var("KRB5RCACHEDIR", &folder);
            }
            let command = |program: &str| {
                let mut command = Command::new(sbin.join(program));
                command.env("KRB5_CONFIG", &config).env("KRB5_KDC_PROFILE", &profile);
                command
            };
            let run = |program: &str, arguments: &[&str]| {
                let output = command(program).args(arguments).output().unwrap();
                assert!(
                    output.status.success(),
                    "{program} {arguments:?}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            };
            run("kdb5_util", &["-r", NAME, "create", "-s", "-P", "master-of-the-test"]);
            for principal in std::iter::once("HTTP/localhost").chain(users.iter().copied()) {
                run("kadmin.local", &["-r", NAME, "-q", &format!("addprinc -randkey {principal}")]);
                let keytab = keytab_of(&folder, principal);
                run(
                    "kadmin.local",
                    &["-r", NAME, "-q", &format!("ktadd -k {} {principal}", keytab.display())],
                );
            }
            let kdc = command("krb5kdc").arg("-n").stderr(Stdio::null()).spawn().unwrap();
            let address = SocketAddr::from(([127, 0, 0, 1], port));
            let since = Instant::now();
            while TcpStream::connect(address).is_err() {
                assert!(since.elapsed() < Duration::from_secs(5), "the KDC doesn't start");
                std::thread::sleep(Duration::from_millis(20));
            }
            Some(Self { folder, kdc })
        }

        /// The keytab of a principal: `HTTP/localhost`, `alice`
        pub fn keytab(&self, principal: &str) -> PathBuf {
            keytab_of(&self.folder, principal)
        }
    }

    fn keytab_of(folder: &Path, principal: &str) -> PathBuf {
        folder.join(format!("{}.keytab", principal.replace('/', "-")))
    }

    impl Drop for Realm {
        fn drop(&mut self) {
            let _ = self.kdc.kill();
            let _ = self.kdc.wait();
            let _ = std::fs::remove_dir_all(&self.folder);
        }
    }

    /// `gss_buffer_desc`
    #[repr(C)]
    struct Buffer {
        length: usize,
        value: *mut c_void,
    }

    /// `gss_OID_desc`: in the `#pragma pack(2)` of MIT's gssapi.h on macOS x86-64
    #[cfg_attr(all(target_os = "macos", target_arch = "x86_64"), repr(C, packed(2)))]
    #[cfg_attr(not(all(target_os = "macos", target_arch = "x86_64")), repr(C))]
    struct Oid {
        length: u32,
        elements: *const c_void,
    }

    /// `gss_key_value_element_desc` and `gss_key_value_set_desc`
    #[repr(C)]
    struct KeyValue {
        key: *const c_char,
        value: *const c_char,
    }

    #[repr(C)]
    struct KeyValueSet {
        count: u32,
        elements: *const KeyValue,
    }

    type Handle = *mut c_void;

    const GSS_C_INITIATE: c_int = 1;
    const GSS_C_MUTUAL_FLAG: u32 = 2;
    pub const GSS_S_COMPLETE: u32 = 0;
    pub const GSS_S_CONTINUE_NEEDED: u32 = 1;

    unsafe extern "C" {
        static GSS_KRB5_NT_PRINCIPAL_NAME: Handle;
        static GSS_C_NT_HOSTBASED_SERVICE: Handle;

        fn gss_import_name(minor: *mut u32, text: *const Buffer, name_type: Handle, name: *mut Handle)
        -> u32;
        fn gss_acquire_cred_from(
            minor: *mut u32,
            name: Handle,
            time: u32,
            mechanisms: Handle,
            usage: c_int,
            store: *const KeyValueSet,
            credential: *mut Handle,
            actual_mechanisms: *mut Handle,
            actual_time: *mut u32,
        ) -> u32;
        fn gss_init_sec_context(
            minor: *mut u32,
            credential: Handle,
            context: *mut Handle,
            target: Handle,
            mechanism: *const Oid,
            flags: u32,
            time: u32,
            bindings: Handle,
            input: *const Buffer,
            actual_mechanism: *mut Handle,
            output: *mut Buffer,
            actual_flags: *mut u32,
            actual_time: *mut u32,
        ) -> u32;
        fn gss_release_buffer(minor: *mut u32, buffer: *mut Buffer) -> u32;
        fn gss_release_name(minor: *mut u32, name: *mut Handle) -> u32;
        fn gss_release_cred(minor: *mut u32, credential: *mut Handle) -> u32;
        fn gss_delete_sec_context(minor: *mut u32, context: *mut Handle, output: *mut Buffer) -> u32;
    }

    /// The client's side of SPNEGO, as a browser: the token of a user for HTTP@localhost, then the server's answer
    pub struct Initiator {
        credential: Handle,
        target: Handle,
        context: Handle,
        token: Vec<u8>,
    }

    impl Initiator {
        pub fn new(realm: &Realm, user: &str) -> Self {
            let (mut minor, mut name, mut target, mut credential) =
                (0, ptr::null_mut(), ptr::null_mut(), ptr::null_mut());
            let principal = format!("{user}@{NAME}");
            let service = "HTTP@localhost";
            let keytab = CString::new(realm.keytab(user).to_str().unwrap()).unwrap();
            let cache =
                CString::new(format!("FILE:{}", realm.folder.join(format!("{user}.cc")).display())).unwrap();
            let elements = [
                KeyValue { key: c"client_keytab".as_ptr(), value: keytab.as_ptr() },
                KeyValue { key: c"ccache".as_ptr(), value: cache.as_ptr() },
            ];
            let store = KeyValueSet { count: 2, elements: elements.as_ptr() };
            // SAFETY: the texts and the store live for the calls; the name is released at once, the target and the
            // credential when dropped
            let major = unsafe {
                let text = Buffer { length: principal.len(), value: principal.as_ptr().cast_mut().cast() };
                gss_import_name(&mut minor, &text, GSS_KRB5_NT_PRINCIPAL_NAME, &mut name);
                let text = Buffer { length: service.len(), value: service.as_ptr().cast_mut().cast() };
                gss_import_name(&mut minor, &text, GSS_C_NT_HOSTBASED_SERVICE, &mut target);
                let major = gss_acquire_cred_from(
                    &mut minor,
                    name,
                    u32::MAX,
                    ptr::null_mut(),
                    GSS_C_INITIATE,
                    &store,
                    &mut credential,
                    ptr::null_mut(),
                    ptr::null_mut(),
                );
                gss_release_name(&mut minor, &mut name);
                major
            };
            assert_eq!(major, GSS_S_COMPLETE, "the credential of {user}");
            let mut initiator = Self { credential, target, context: ptr::null_mut(), token: Vec::new() };
            assert_eq!(initiator.step(None), GSS_S_CONTINUE_NEEDED, "the first token of {user}");
            initiator
        }

        /// `Authorization: Negotiate TOKEN`
        pub fn header(&self) -> String {
            format!("Negotiate {}", STANDARD.encode(&self.token))
        }

        /// The server's `WWW-Authenticate: Negotiate TOKEN` proves that it has the key of the service
        pub fn server_is_authentic(&mut self, www_authenticate: &str) -> bool {
            let token =
                www_authenticate.strip_prefix("Negotiate ").and_then(|token| STANDARD.decode(token).ok());
            token.is_some_and(|token| self.step(Some(&token)) == GSS_S_COMPLETE)
        }

        fn step(&mut self, input: Option<&[u8]>) -> u32 {
            const SPNEGO: [u8; 6] = [0x2b, 0x06, 0x01, 0x05, 0x05, 0x02];
            let spnego = Oid { length: 6, elements: SPNEGO.as_ptr().cast() };
            let input =
                input.map(|input| Buffer { length: input.len(), value: input.as_ptr().cast_mut().cast() });
            let (mut minor, mut output) = (0, Buffer { length: 0, value: ptr::null_mut() });
            // SAFETY: the handles are this initiator's, the OID and the input live for the call; the output is copied,
            // then released
            unsafe {
                let major = gss_init_sec_context(
                    &mut minor,
                    self.credential,
                    &mut self.context,
                    self.target,
                    &spnego,
                    GSS_C_MUTUAL_FLAG,
                    0,
                    ptr::null_mut(),
                    input.as_ref().map_or(ptr::null(), ptr::from_ref),
                    ptr::null_mut(),
                    &mut output,
                    ptr::null_mut(),
                    ptr::null_mut(),
                );
                if output.length > 0 {
                    self.token =
                        std::slice::from_raw_parts(output.value.cast::<u8>(), output.length).to_vec();
                }
                gss_release_buffer(&mut minor, &mut output);
                major
            }
        }
    }

    impl Drop for Initiator {
        fn drop(&mut self) {
            let mut minor = 0;
            // SAFETY: handles of GSSAPI or null, released once
            unsafe {
                gss_delete_sec_context(&mut minor, &mut self.context, ptr::null_mut());
                gss_release_name(&mut minor, &mut self.target);
                gss_release_cred(&mut minor, &mut self.credential);
            }
        }
    }
}

/// One test: the realm sets the environment of the process
#[cfg(feature = "gssapi")]
#[test]
fn kerberos() {
    use common::{Tls, connect, runtime, send, send_h3, tls_files};
    use realm::{Initiator, NAME, Realm};

    let Some(realm) = Realm::new(&["alice", "bob", "dave"]) else { return };
    let service = realm.keytab("HTTP/localhost");
    let tls = tls_files();
    let config = format!(
        "
tables:
  - name: staff
    rows: [{{ name: alice, roles: admin }}, {{ name: carol, roles: admin }}, {{ name: dave, roles: x }}]
nodes:
  - type: HttpServer
    name: web
    params:
      listeners: [{{ http: '127.0.0.1:0' }}, {{ https: '127.0.0.1:0', {tls} }}, {{ h3: '127.0.0.1:0', {tls} }}]
      plugins:
        - {{ type: KerberosAuth, keytab: '{}', realm: {NAME}, users: staff }}
        - {{ type: WhoAmI, path: /open }}
        - {{ type: WhoAmI, path: /admin, roles: [admin] }}
  - type: HttpServer
    name: forgets
    params:
      listeners: [{{ http: '127.0.0.1:0' }}]
      plugins:
        - {{ type: KerberosAuth, keytab: '{}', keepConnection: false }}
        - {{ type: WhoAmI, roles: '*' }}
",
        service.display(),
        service.display()
    );
    let mut engine = new_engine();
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let address = |engine: &mut Engine, name: &str, index: usize| {
        engine
            .with_node(name, move |server: &nodenative::http::HttpServer| server.addresses()[index])
            .unwrap()
    };
    let (plain, secure, h3) =
        (address(&mut engine, "web", 0), address(&mut engine, "web", 1), address(&mut engine, "web", 2));
    let get = |version: usize, path: &str, authorization: Option<&str>| {
        let headers: Vec<(&str, &str)> =
            authorization.map(|value| ("authorization", value)).into_iter().collect();
        match version {
            0 => send(plain, false, "GET", path, &headers, ""),
            1 => runtime().block_on(async {
                let (mut sender, _) =
                    connect(secure, true, Some(Tls { alpn: b"h2", client: None })).await.unwrap();
                sender.send("GET", path, &headers, "").await.unwrap()
            }),
            _ => send_h3(h3, "GET", path, &headers, ""),
        }
    };
    let www_authenticate = |reply: &common::Reply| {
        reply.headers.get("www-authenticate").map_or("", |value| value.to_str().unwrap()).to_owned()
    };
    for version in 0..3 {
        let reply = get(version, "/admin/who", None);
        assert_eq!(
            (reply.status, www_authenticate(&reply).as_str()),
            (StatusCode::UNAUTHORIZED, "Negotiate")
        );

        // A ticket of alice for HTTP/localhost, and the server proves that it has the key
        let mut alice = Initiator::new(&realm, "alice");
        let reply = get(version, "/admin/who", Some(&alice.header()));
        assert_eq!(
            (reply.status, reply.body.as_str()),
            (StatusCode::OK, "alice admin by Negotiate"),
            "{version}"
        );
        assert!(alice.server_is_authentic(&www_authenticate(&reply)), "{reply:?}");
        // The same token again is a replay
        let replay = get(version, "/admin/who", Some(&alice.header()));
        assert_eq!(replay.status, StatusCode::UNAUTHORIZED, "{version}");

        // Kerberos knows bob, the table of users doesn't
        let bob = Initiator::new(&realm, "bob");
        assert_eq!(get(version, "/admin/who", Some(&bob.header())).status, StatusCode::UNAUTHORIZED);
        let reply = get(version, "/open/who", Some(&Initiator::new(&realm, "bob").header()));
        assert_eq!((reply.status, reply.body.as_str()), (StatusCode::OK, "nobody"));
        // dave has another role: 403, and the server's token
        let mut dave = Initiator::new(&realm, "dave");
        let reply = get(version, "/admin/who", Some(&dave.header()));
        assert_eq!(reply.status, StatusCode::FORBIDDEN);
        assert!(dave.server_is_authentic(&www_authenticate(&reply)), "{reply:?}");

        for wrong in ["Negotiate !!", "Negotiate YWJjZA==", "Negotiate "] {
            let reply = get(version, "/admin/who", Some(wrong));
            assert_eq!(
                (reply.status, www_authenticate(&reply).as_str()),
                (StatusCode::UNAUTHORIZED, "Negotiate")
            );
        }
    }

    // HTTP/1.1: the connection keeps its user, as browsers expect of Negotiate. Not HTTP/2, whose requests share it.
    let alice = Initiator::new(&realm, "alice");
    let forgets = address(&mut engine, "forgets", 0);
    runtime().block_on(async {
        let ticket = alice.header();
        let (mut connection, _) = connect(plain, false, None).await.unwrap();
        let mut ask = async |path: &str, authorization: Option<&str>| {
            let headers: Vec<(&str, &str)> =
                authorization.map(|value| ("authorization", value)).into_iter().collect();
            let reply = connection.send("GET", path, &headers, "").await.unwrap();
            (reply.status, reply.body)
        };
        assert_eq!(
            ask("/admin/who", Some(&ticket)).await,
            (StatusCode::OK, "alice admin by Negotiate".into())
        );
        assert_eq!(ask("/admin/who", None).await, (StatusCode::OK, "alice admin by Negotiate".into()));
        // A ticket of a user that the table doesn't have forgets the user, and so does a wrong ticket
        let bob = Initiator::new(&realm, "bob").header();
        assert_eq!(ask("/open/who", Some(&bob)).await, (StatusCode::OK, "nobody".into()));
        assert_eq!(ask("/admin/who", None).await.0, StatusCode::UNAUTHORIZED);
        let alice = Initiator::new(&realm, "alice").header();
        assert_eq!(ask("/admin/who", Some(&alice)).await.0, StatusCode::OK);
        assert_eq!(ask("/admin/who", Some("Negotiate YWJjZA==")).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(ask("/admin/who", None).await.0, StatusCode::UNAUTHORIZED);
        let (mut other, _) = connect(plain, false, None).await.unwrap();
        assert_eq!(other.send("GET", "/admin/who", &[], "").await.unwrap().status, StatusCode::UNAUTHORIZED);

        let bob = Initiator::new(&realm, "bob").header();
        let (mut http2, _) = connect(secure, true, Some(Tls { alpn: b"h2", client: None })).await.unwrap();
        let reply = http2.send("GET", "/open/who", &[("authorization", &bob)], "").await.unwrap();
        assert_eq!(reply.body, "nobody");
        let alice = Initiator::new(&realm, "alice").header();
        let reply = http2.send("GET", "/admin/who", &[("authorization", &alice)], "").await.unwrap();
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(http2.send("GET", "/admin/who", &[], "").await.unwrap().status, StatusCode::UNAUTHORIZED);

        // keepConnection: false; without a realm, the whole principal
        let carol = Initiator::new(&realm, "alice").header();
        let (mut connection, _) = connect(forgets, false, None).await.unwrap();
        let reply = connection.send("GET", "/who", &[("authorization", &carol)], "").await.unwrap();
        assert_eq!(reply.body, format!("alice@{NAME}  by Negotiate"));
        assert_eq!(connection.send("GET", "/who", &[], "").await.unwrap().status, StatusCode::UNAUTHORIZED);
    });

    // The errors of the config
    let error = |plugin: &str| {
        let config = format!(
            "tables: [{{name: staff, rows: [{{name: alice}}]}}]\nnodes:\n  - type: HttpServer\n    name: web\n    \
             params: {{listeners: [{{http: '127.0.0.1:0'}}], plugins: [{plugin}]}}"
        );
        new_engine()
            .configure(&parse_yaml(&config, "a.yaml").unwrap())
            .map_or_else(|e| e.to_string(), |()| "no error".into())
    };
    let missing = error("{type: KerberosAuth, keytab: /nothing/here.keytab}");
    assert!(missing.contains("KerberosAuth: no key of the service in /nothing/here.keytab: "), "{missing}");
    let other = error(&format!(
        "{{type: KerberosAuth, keytab: '{}', principal: 'HTTP/other@{NAME}'}}",
        service.display()
    ));
    assert!(
        other.contains(&format!("KerberosAuth: no key of the service in {}: ", service.display())),
        "{other}"
    );
    let users = error(&format!("{{type: KerberosAuth, keytab: '{}', users: nope}}", service.display()));
    assert!(users.ends_with("no table nope of users: add it to tables"), "{users}");
    let unknown = error(&format!("{{type: KerberosAuth, keytab: '{}', keep: true}}", service.display()));
    assert!(
        unknown.ends_with(
            "unknown key keep in a plugin KerberosAuth: type, path, roles, keytab, principal, realm, users, \
             keepConnection"
        ),
        "{unknown}"
    );
    let all = format!(
        "{{type: KerberosAuth, keytab: '{}', principal: 'HTTP/localhost@{NAME}', realm: {NAME}, users: staff, \
         keepConnection: false}}",
        service.display()
    );
    assert_eq!(error(&all), "no error");
    engine.stop().unwrap();
}
