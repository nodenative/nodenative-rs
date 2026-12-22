//! The fields of certificates, against what OpenSSL (`openssl x509 -nameopt RFC2253`) and so the C++ version read in
//! them. The certificates in `data/` were made with `openssl req -x509` and a config.

use nodenative::http::PeerCertificate;
use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, Issuer, KeyPair};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

fn read(name: &str) -> PeerCertificate {
    let path = format!("{}/tests/data/{name}.pem", env!("CARGO_MANIFEST_DIR"));
    PeerCertificate::from_der(&CertificateDer::from_pem_file(path).unwrap()).unwrap()
}

/// `openssl x509 -fingerprint -sha256`, without the colons, in lowercase
fn fingerprint(openssl: &str) -> String {
    openssl.replace(':', "").to_lowercase()
}

/// The same subject in UTF8Strings, T61Strings (Latin-1) and BMPStrings (UCS-2)
const SUBJECT_END: &str = r#"OU=\ lead,OU=\#desk\ ,O=Caf\C3\A9\, \"Ltd\" \<x\>\;y\\z=1,DC=example,DC=com"#;

#[test]
fn utf8_multi_valued_and_unknown_attributes() {
    let certificate = read("tricky");
    // Special characters, a space or `#` first, a space last, `+` in one RDN, and an attribute that OpenSSL doesn't
    // know: the DER of its value
    let subject = format!(
        "serialNumber=42,1.2.3.4=#0C056F74686572,emailAddress=ann@example.com,UID=a1+CN=ann,{SUBJECT_END}"
    );
    assert_eq!(certificate.subject, subject);
    assert_eq!(certificate.issuer, subject, "self-signed");
    assert_eq!(certificate.common_name, "ann");
    assert_eq!(certificate.emails, ["ann@mail.example", "second@example.com"]);
    assert_eq!(certificate.dns_names, ["a.example"]);
    assert_eq!(certificate.serial_number, "0102AB");
    let openssl =
        "CC:E7:A1:FE:C1:5F:1C:83:A9:FF:59:7A:41:6D:24:B6:BA:8E:D6:BE:00:D5:F8:CD:57:8D:72:B8:66:8F:F9:F1";
    assert_eq!(certificate.fingerprint, fingerprint(openssl));
}

#[test]
fn latin1_and_ucs2() {
    let t61 = read("t61");
    assert_eq!(
        t61.subject,
        format!(r"serialNumber=42,emailAddress=ann@example.com,CN=Zo\C3\AB Ann,{SUBJECT_END}")
    );
    assert_eq!(t61.common_name, "Zoë Ann");
    // The DER has a byte 0 first: 02 03 00 80 01
    assert_eq!(t61.serial_number, "8001");
    let openssl =
        "9A:53:65:A6:4E:8A:DA:93:8A:23:3F:07:A4:FA:22:A8:68:84:57:8D:7F:6F:6A:4A:E8:70:F4:DE:5F:16:71:98";
    assert_eq!(t61.fingerprint, fingerprint(openssl));

    let bmp = read("bmp");
    let subject =
        format!(r"serialNumber=42,emailAddress=ann@example.com,CN=Zo\C3\AB Ann \E2\9C\93,{SUBJECT_END}");
    assert_eq!(bmp.subject, subject);
    assert_eq!(bmp.common_name, "Zoë Ann ✓");
    assert_eq!(bmp.serial_number, "0", "BN_bn2hex");
    let openssl =
        "58:84:7F:85:A0:B8:C1:EF:39:E5:65:7C:21:6A:35:B9:99:AA:53:C2:56:91:EB:C6:6C:A2:7F:34:CC:AF:F2:BD";
    assert_eq!(bmp.fingerprint, fingerprint(openssl));
}

#[test]
fn short_names_of_openssl() {
    let certificate = read("names");
    assert_eq!(
        certificate.subject,
        "CN=a2,postalAddress=pa,jurisdictionC=FR,jurisdictionST=zz,jurisdictionL=z,emailAddress=x@y,DC=w,UID=v,\
         organizationIdentifier=u,role=t,pseudonym=s,dnQualifier=r,generationQualifier=q,initials=p,GN=o,name=n,\
         postalCode=m,businessCategory=l,description=k,title=j,OU=i,O=h,street=g,ST=f,L=e,C=DE,serialNumber=c,SN=b,CN=a"
    );
    assert_eq!(certificate.common_name, "a", "the first CN");
    assert_eq!(certificate.serial_number, "6598A9F101C336AC40C8ACDA964407C97ED40EF4");
    assert!(certificate.emails.is_empty() && certificate.dns_names.is_empty());
}

#[test]
fn an_issuer() {
    let mut params = CertificateParams::new(Vec::new()).unwrap();
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, "the authority");
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let issuer = Issuer::new(params, KeyPair::generate().unwrap());
    let mut params = CertificateParams::new(Vec::new()).unwrap();
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, "ann");
    let certificate = params.signed_by(&KeyPair::generate().unwrap(), &issuer).unwrap();
    let certificate = PeerCertificate::from_der(certificate.der()).unwrap();
    assert_eq!((certificate.subject.as_str(), certificate.issuer.as_str()), ("CN=ann", "CN=the authority"));
}

#[test]
fn not_a_certificate() {
    let error = PeerCertificate::from_der(b"\x30\x03\x02\x01\x05").unwrap_err();
    assert!(error.to_string().starts_with("not an X.509 certificate: "), "{error}");
}
