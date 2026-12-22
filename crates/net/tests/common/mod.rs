//! What the tests of TLS share: certificates, made when they run

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use rcgen::{
    BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose, date_time_ymd,
};

/// The folder of the test certificates, made once:
///
/// - `ca.pem` signs `cert.pem` (localhost and 127.0.0.1), `expired-cert.pem`, `future-cert.pem`, and `named-cert.pem`
///   (localhost only)
/// - `client-ca.pem` signs `client-cert.pem` and `expired-client-cert.pem`
/// - `untrusted-cert.pem` is signed by an authority that nobody trusts
///
/// Each `x-cert.pem` has its key in `x-key.pem`.
pub fn certificates() -> &'static Path {
    static FOLDER: OnceLock<PathBuf> = OnceLock::new();
    FOLDER.get_or_init(|| {
        let folder = std::env::temp_dir().join(format!("nodenative-tls-{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let write = |name: &str, text: &str| std::fs::write(folder.join(name), text).unwrap();
        let authority = |name: &str, file: &str| {
            let mut params = CertificateParams::new(Vec::new()).unwrap();
            params.distinguished_name.push(DnType::CommonName, name);
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::DigitalSignature];
            let key = KeyPair::generate().unwrap();
            write(file, &params.self_signed(&key).unwrap().pem());
            Issuer::new(params, key)
        };
        let leaf = |names: &[&str], issuer: &Issuer<'_, KeyPair>, prefix: &str, years: (i32, i32)| {
            let mut params =
                CertificateParams::new(names.iter().map(|name| name.to_string()).collect::<Vec<_>>())
                    .unwrap();
            params.distinguished_name.push(DnType::CommonName, names.first().copied().unwrap_or("client"));
            params.not_before = date_time_ymd(years.0, 1, 1);
            params.not_after = date_time_ymd(years.1, 1, 1);
            let key = KeyPair::generate().unwrap();
            write(&format!("{prefix}cert.pem"), &params.signed_by(&key, issuer).unwrap().pem());
            write(&format!("{prefix}key.pem"), &key.serialize_pem());
        };
        let valid = (2020, 2100);
        let server = authority("test servers", "ca.pem");
        leaf(&["localhost", "127.0.0.1"], &server, "", valid);
        leaf(&["localhost", "127.0.0.1"], &server, "expired-", (2020, 2021));
        leaf(&["localhost", "127.0.0.1"], &server, "future-", (2090, 2100));
        leaf(&["localhost"], &server, "named-", valid);
        let clients = authority("test clients", "client-ca.pem");
        leaf(&[], &clients, "client-", valid);
        leaf(&[], &clients, "expired-client-", (2020, 2021));
        let nobody = authority("nobody", "nobody-ca.pem");
        leaf(&[], &nobody, "untrusted-", valid);
        folder
    })
}
