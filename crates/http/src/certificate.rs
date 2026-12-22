//! The certificate of a client: the fields that name its owner, as the C++ version reads them with OpenSSL

use aws_lc_rs::digest;
use x509_parser::asn1_rs::{Any, Class, Tag, ToDer};
use x509_parser::certificate::X509Certificate;
use x509_parser::extensions::GeneralName;
use x509_parser::prelude::FromDer;
use x509_parser::x509::X509Name;

use crate::auth::hex;

/// The fields of a client's certificate that name its owner: [`Request::peer_certificate`](crate::Request)
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerCertificate {
    /// RFC 2253, as OpenSSL writes it: `CN=ann,O=Example`, the last RDN first
    pub subject: String,
    /// The first CN of the subject, empty if none
    pub common_name: String,
    /// The rfc822Names of the subjectAltName
    pub emails: Vec<String>,
    /// The dNSNames of the subjectAltName
    pub dns_names: Vec<String>,
    /// RFC 2253
    pub issuer: String,
    /// In hexadecimal, two digits a byte: `0102AB`
    pub serial_number: String,
    /// The SHA-256 of the certificate (DER), in lowercase hexadecimal
    pub fingerprint: String,
}

/// Bytes that are not an X.509 certificate
#[derive(Debug, thiserror::Error)]
#[error("not an X.509 certificate: {0}")]
pub struct CertificateError(String);

impl PeerCertificate {
    /// Reads a certificate in DER
    pub fn from_der(der: &[u8]) -> Result<Self, CertificateError> {
        let (_, certificate) = X509Certificate::from_der(der).map_err(|e| CertificateError(e.to_string()))?;
        let subject = certificate.subject();
        let common_name = subject.iter_common_name().next().and_then(|cn| text_of(cn.attr_value()));
        let (mut emails, mut dns_names) = (Vec::new(), Vec::new());
        // An extension that doesn't parse has no names, as in OpenSSL
        if let Ok(Some(names)) = certificate.subject_alternative_name() {
            for name in &names.value.general_names {
                match name {
                    GeneralName::RFC822Name(email) => emails.push((*email).to_owned()),
                    GeneralName::DNSName(dns) => dns_names.push((*dns).to_owned()),
                    _ => {}
                }
            }
        }
        let serial = certificate.raw_serial();
        let serial = &serial[serial.iter().take_while(|&&byte| byte == 0).count()..];
        Ok(Self {
            subject: rfc2253(subject),
            common_name: common_name.unwrap_or_default(),
            emails,
            dns_names,
            issuer: rfc2253(certificate.issuer()),
            serial_number: if serial.is_empty() { "0".into() } else { hex(serial).to_uppercase() },
            fingerprint: hex(digest::digest(&digest::SHA256, der).as_ref()),
        })
    }
}

/// The short names of OpenSSL, for the attributes of names
const SHORT_NAMES: [(&str, &str); 28] = [
    ("2.5.4.3", "CN"),
    ("2.5.4.4", "SN"),
    ("2.5.4.5", "serialNumber"),
    ("2.5.4.6", "C"),
    ("2.5.4.7", "L"),
    ("2.5.4.8", "ST"),
    ("2.5.4.9", "street"),
    ("2.5.4.10", "O"),
    ("2.5.4.11", "OU"),
    ("2.5.4.12", "title"),
    ("2.5.4.13", "description"),
    ("2.5.4.15", "businessCategory"),
    ("2.5.4.17", "postalCode"),
    ("2.5.4.41", "name"),
    ("2.5.4.42", "GN"),
    ("2.5.4.43", "initials"),
    ("2.5.4.44", "generationQualifier"),
    ("2.5.4.46", "dnQualifier"),
    ("2.5.4.65", "pseudonym"),
    ("2.5.4.72", "role"),
    ("2.5.4.97", "organizationIdentifier"),
    ("0.9.2342.19200300.100.1.1", "UID"),
    ("0.9.2342.19200300.100.1.25", "DC"),
    ("1.2.840.113549.1.9.1", "emailAddress"),
    ("1.3.6.1.4.1.311.60.2.1.1", "jurisdictionL"),
    ("1.3.6.1.4.1.311.60.2.1.2", "jurisdictionST"),
    ("1.3.6.1.4.1.311.60.2.1.3", "jurisdictionC"),
    ("2.5.4.16", "postalAddress"),
];

/// A name as OpenSSL's `X509_NAME_print_ex` with `XN_FLAG_RFC2253` writes it: the last attribute first, `,` between
/// RDNs and `+` in one, the short names of OpenSSL, special characters and bytes that are not ASCII escaped, and an
/// attribute of another type, or a value that is not a text, as `#` and the hexadecimal of its DER
pub(crate) fn rfc2253(name: &X509Name<'_>) -> String {
    let mut text = String::new();
    let rdns: Vec<_> = name.iter().collect();
    for (r, rdn) in rdns.iter().rev().enumerate() {
        let attributes: Vec<_> = rdn.iter().collect();
        for (a, attribute) in attributes.iter().rev().enumerate() {
            match (r, a) {
                (0, 0) => {}
                (_, 0) => text.push(','),
                _ => text.push('+'),
            }
            let oid = attribute.attr_type().to_id_string();
            let short = SHORT_NAMES.iter().find(|(id, _)| *id == oid).map(|&(_, short)| short);
            text.push_str(short.unwrap_or(&oid));
            text.push('=');
            match (short, bytes_of(attribute.attr_value())) {
                (Some(_), Some(bytes)) => escape(&bytes, &mut text),
                _ => {
                    text.push('#');
                    text.push_str(
                        &hex(&attribute.attr_value().to_der_vec().unwrap_or_default()).to_uppercase(),
                    );
                }
            }
        }
    }
    text
}

/// The UTF-8 of a text, as OpenSSL prints it: the bytes of a UTF8String as they are, the others converted. `None`
/// for a value that is not a text.
fn bytes_of(value: &Any<'_>) -> Option<Vec<u8>> {
    if value.class() != Class::Universal {
        return None;
    }
    let data = value.data;
    let utf8 = |code_points: &mut dyn Iterator<Item = u32>| {
        code_points.map(|c| char::from_u32(c).unwrap_or(char::REPLACEMENT_CHARACTER)).collect::<String>()
    };
    match value.tag() {
        Tag::Utf8String => Some(data.to_vec()),
        // One byte a character: Latin-1
        Tag::NumericString
        | Tag::PrintableString
        | Tag::T61String
        | Tag::Ia5String
        | Tag::UtcTime
        | Tag::GeneralizedTime
        | Tag::VisibleString
        | Tag::GeneralString => Some(utf8(&mut data.iter().map(|&b| u32::from(b))).into_bytes()),
        // UCS-2 and UCS-4, big endian
        Tag::BmpString if data.len().is_multiple_of(2) => {
            let units = data.as_chunks::<2>().0.iter();
            Some(utf8(&mut units.map(|&unit| u32::from(u16::from_be_bytes(unit)))).into_bytes())
        }
        Tag::UniversalString if data.len().is_multiple_of(4) => {
            let units = data.as_chunks::<4>().0.iter();
            Some(utf8(&mut units.map(|&unit| u32::from_be_bytes(unit))).into_bytes())
        }
        _ => None,
    }
}

/// The text of a value, as OpenSSL's `ASN1_STRING_to_UTF8`: `None` for a value that is not a text, or a UTF8String
/// that is not UTF-8
fn text_of(value: &Any<'_>) -> Option<String> {
    String::from_utf8(bytes_of(value)?).ok()
}

/// Escapes as RFC 2253, as OpenSSL: `,+"\<>;` with `\`, `#` first and a space first or last with `\`, control
/// characters and bytes that are not ASCII as `\XX`
fn escape(bytes: &[u8], text: &mut String) {
    for (i, &byte) in bytes.iter().enumerate() {
        let edge = (i == 0 && (byte == b'#' || byte == b' ')) || (i + 1 == bytes.len() && byte == b' ');
        match byte {
            b',' | b'+' | b'"' | b'\\' | b'<' | b'>' | b';' => text.extend(['\\', char::from(byte)]),
            _ if edge => text.extend(['\\', char::from(byte)]),
            0..0x20 | 0x7f.. => text.push_str(&format!("\\{byte:02X}")),
            _ => text.push(char::from(byte)),
        }
    }
}

#[cfg(test)]
mod tests {
    use x509_parser::asn1_rs::Header;

    use super::*;

    fn name(der: &[u8]) -> String {
        rfc2253(&X509Name::from_der(der).unwrap().1)
    }

    #[test]
    fn values_that_are_not_texts() {
        // CN=INTEGER 5: the DER of the value, as OpenSSL
        assert_eq!(name(b"\x30\x0c\x31\x0a\x30\x08\x06\x03\x55\x04\x03\x02\x01\x05"), "CN=#020105");
        // A BMPString of an odd length
        assert_eq!(name(b"\x30\x0c\x31\x0a\x30\x08\x06\x03\x55\x04\x03\x1e\x01\x41"), "CN=#1E0141");
    }

    #[test]
    fn texts() {
        let any = |tag: Tag, data: &'static [u8]| {
            Any::new(Header::new(Class::Universal, false, tag, data.len().into()), data)
        };
        assert_eq!(
            text_of(&any(Tag::UniversalString, b"\0\0\0Z\0\0\0\xeb\0\x01\xf6\x00")).as_deref(),
            Some("Zë😀")
        );
        assert_eq!(text_of(&any(Tag::UniversalString, b"\0\0\0Z\0")), None);
        assert_eq!(text_of(&any(Tag::UniversalString, b"\0\x11\0\0")).as_deref(), Some("\u{fffd}"));
        assert_eq!(text_of(&any(Tag::BmpString, b"\0Z\xd8\x00")).as_deref(), Some("Z\u{fffd}"));
        assert_eq!(text_of(&any(Tag::VisibleString, b"Zo\xeb")).as_deref(), Some("Zoë"));
        assert_eq!(text_of(&any(Tag::Utf8String, b"Zo\xc3\xab")).as_deref(), Some("Zoë"));
        // Not UTF-8: no text, but OpenSSL prints its bytes
        assert_eq!(text_of(&any(Tag::Utf8String, b"Zo\xeb")), None);
        assert_eq!(bytes_of(&any(Tag::Utf8String, b"Zo\xeb")).as_deref(), Some(&b"Zo\xeb"[..]));
        assert_eq!(text_of(&any(Tag::OctetString, b"Zo")), None);
        let context = Any::new(Header::new(Class::ContextSpecific, false, Tag::Utf8String, 2.into()), b"Zo");
        assert_eq!(text_of(&context), None);
    }

    #[test]
    fn escapes() {
        let escaped = |bytes: &[u8]| {
            let mut text = String::new();
            escape(bytes, &mut text);
            text
        };
        assert_eq!(escaped(b" "), r"\ ");
        assert_eq!(escaped(b" a a"), r"\ a a");
        assert_eq!(escaped(b"#a#b "), r"\#a#b\ ");
        assert_eq!(escaped(b"a b=c"), "a b=c");
        assert_eq!(escaped(b"\x01\x1f\x7f\x80\xff"), r"\01\1F\7F\80\FF");
        assert_eq!(escaped(b",+\"\\<>;"), r#"\,\+\"\\\<\>\;"#);
        assert_eq!(escaped(b""), "");
    }
}
