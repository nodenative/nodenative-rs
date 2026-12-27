//! JSON Web Tokens (RFC 7519) signed by the keys of a JSON Web Key Set (RFC 7517), for the plugin OAuth

use aws_lc_rs::signature::{
    self, EcdsaVerificationAlgorithm, ParsedPublicKey, RsaParameters, RsaPublicKeyComponents,
};
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::{Engine, alphabet};
use serde_json::Value as Json;

/// Base64url, with its padding or without, as C++ reads it
const URL64: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// The algorithms of signatures that a token may have: `none` and those of HMAC are refused
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Algorithm {
    Rs256,
    Rs384,
    Rs512,
    Ps256,
    Ps384,
    Ps512,
    Es256,
    Es384,
    Es512,
    EdDsa,
}

const ALGORITHMS: [(&str, Algorithm); 10] = [
    ("RS256", Algorithm::Rs256),
    ("RS384", Algorithm::Rs384),
    ("RS512", Algorithm::Rs512),
    ("PS256", Algorithm::Ps256),
    ("PS384", Algorithm::Ps384),
    ("PS512", Algorithm::Ps512),
    ("ES256", Algorithm::Es256),
    ("ES384", Algorithm::Es384),
    ("ES512", Algorithm::Es512),
    ("EdDSA", Algorithm::EdDsa),
];

impl Algorithm {
    fn of(name: &str) -> Option<Self> {
        ALGORITHMS.iter().find(|(known, _)| *known == name).map(|&(_, algorithm)| algorithm)
    }

    fn name(self) -> &'static str {
        ALGORITHMS.iter().find(|(_, known)| *known == self).map_or("", |(name, _)| name)
    }

    /// The parameters of aws-lc-rs for an algorithm of RSA
    fn rsa(self) -> Option<&'static RsaParameters> {
        Some(match self {
            Self::Rs256 => &signature::RSA_PKCS1_2048_8192_SHA256,
            Self::Rs384 => &signature::RSA_PKCS1_2048_8192_SHA384,
            Self::Rs512 => &signature::RSA_PKCS1_2048_8192_SHA512,
            Self::Ps256 => &signature::RSA_PSS_2048_8192_SHA256,
            Self::Ps384 => &signature::RSA_PSS_2048_8192_SHA384,
            Self::Ps512 => &signature::RSA_PSS_2048_8192_SHA512,
            Self::Es256 | Self::Es384 | Self::Es512 | Self::EdDsa => return None,
        })
    }
}

/// The curves of EC keys: the `crv` of a JWK, the bytes of a coordinate, the algorithm of its signatures, and its
/// verification of signatures of fixed size (r, then s), as JWS has them
const CURVES: [(&str, usize, Algorithm, &EcdsaVerificationAlgorithm); 3] = [
    ("P-256", 32, Algorithm::Es256, &signature::ECDSA_P256_SHA256_FIXED),
    ("P-384", 48, Algorithm::Es384, &signature::ECDSA_P384_SHA384_FIXED),
    ("P-521", 66, Algorithm::Es512, &signature::ECDSA_P521_SHA512_FIXED),
];

/// The most bits of an RSA key that aws-lc-rs verifies with
const RSA_MAX_BITS: usize = 8192;

/// A public key of a set
enum PublicKey {
    /// n and e: aws-lc-rs parses them for each algorithm of RSA
    Rsa(RsaPublicKeyComponents<Vec<u8>>),
    /// With the algorithm of its curve
    Ec(Algorithm, ParsedPublicKey),
    Ed25519(ParsedPublicKey),
}

struct Key {
    kid: String,
    /// `None`: any algorithm of its type
    alg: Option<Algorithm>,
    public: PublicKey,
}

impl Key {
    /// Whether the key signs with the algorithm: its own, and of its type
    fn fits(&self, algorithm: Algorithm) -> bool {
        self.alg.is_none_or(|alg| alg == algorithm)
            && match &self.public {
                PublicKey::Rsa(_) => algorithm.rsa().is_some(),
                PublicKey::Ec(own, _) => *own == algorithm,
                PublicKey::Ed25519(_) => algorithm == Algorithm::EdDsa,
            }
    }

    fn verify(&self, algorithm: Algorithm, input: &[u8], signature: &[u8]) -> bool {
        match &self.public {
            PublicKey::Rsa(components) => algorithm
                .rsa()
                .is_some_and(|parameters| components.verify(parameters, input, signature).is_ok()),
            PublicKey::Ec(_, key) | PublicKey::Ed25519(key) => key.verify_sig(input, signature).is_ok(),
        }
    }
}

/// The public keys of a JSON Web Key Set that sign tokens: RSA of 2048 to 8192 bits (RS256, RS384, RS512, PS256,
/// PS384, PS512), EC (ES256 with P-256, ES384 with P-384, ES512 with P-521) and Ed25519 (EdDSA). Keys for encryption
/// (`"use": "enc"`), of HMAC and of other types (X25519, Ed448) are skipped. Threads share a set: it doesn't change.
pub(crate) struct JwkSet {
    keys: Vec<Key>,
}

impl JwkSet {
    /// A set from its JSON, `{"keys": [...]}`; an error for another text, or a wrong key of a known type
    pub(crate) fn parse(json: &[u8]) -> Result<Self, String> {
        let document: Option<Json> = serde_json::from_slice(json).ok();
        let Some(Json::Array(jwks)) = document.as_ref().and_then(|document| document.get("keys")) else {
            return Err("a JWK set is a JSON object with an array keys".into());
        };
        let mut keys = Vec::new();
        for jwk in jwks {
            if let Some(key) = Self::key(jwk, keys.len())? {
                keys.push(key);
            }
        }
        Ok(Self { keys })
    }

    /// The keys that sign
    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    /// A key of a set, the `index`-th that signs; `None` for one that is skipped
    fn key(jwk: &Json, index: usize) -> Result<Option<Key>, String> {
        let Json::Object(jwk) = jwk else { return Err("a key of a JWK set is not an object".into()) };
        let member = |name: &str| match jwk.get(name) {
            None => Ok(""),
            Some(Json::String(text)) => Ok(text.as_str()),
            Some(_) => Err(format!("{name} of a JWK is not a string")),
        };
        let (usage, alg, kty, kid) = (member("use")?, member("alg")?, member("kty")?, member("kid")?);
        let algorithm = Algorithm::of(alg);
        if (!usage.is_empty() && usage != "sig") || (!alg.is_empty() && algorithm.is_none()) {
            return Ok(None); // for encryption, or HMAC
        }
        let what = match kid {
            "" => format!("the key {index}"),
            kid => format!("the key {kid}"),
        };
        let decoded =
            |name: &str| URL64.decode(member(name)?).map_err(|_| format!("{what}: {name} is not base64url"));
        let invalid = |_| format!("{what} is not a valid public key");
        let public = match kty {
            "RSA" => {
                let (n, e) = (without_leading_zeros(decoded("n")?), without_leading_zeros(decoded("e")?));
                if n.is_empty() || e.is_empty() {
                    return Err(format!("{what} has no n and e"));
                }
                let bits = n.len() * 8 - n[0].leading_zeros() as usize;
                if bits < 2048 {
                    return Err(format!("{what} has {bits} bits: RSA needs 2048 at least"));
                }
                if bits > RSA_MAX_BITS {
                    return Err(format!("{what} has {bits} bits: RSA takes {RSA_MAX_BITS} at most"));
                }
                let components = RsaPublicKeyComponents { n, e };
                components.to_parsed_public_key(&signature::RSA_PKCS1_2048_8192_SHA256).map_err(invalid)?;
                PublicKey::Rsa(components)
            }
            "EC" => {
                let crv = member("crv")?;
                let Some(&(_, size, algorithm, verification)) = CURVES.iter().find(|(name, ..)| *name == crv)
                else {
                    return Err(format!("{what} has the curve {crv}: not one of P-256, P-384, P-521"));
                };
                let (x, y) = (decoded("x")?, decoded("y")?);
                if x.len() > size || y.len() > size {
                    return Err(format!("{what}: x and y are longer than a coordinate of {crv}"));
                }
                // An uncompressed point: 4, then x and y of the size of the curve
                let mut point = vec![4];
                point.resize(1 + size - x.len(), 0);
                point.extend_from_slice(&x);
                point.resize(1 + 2 * size - y.len(), 0);
                point.extend_from_slice(&y);
                PublicKey::Ec(algorithm, ParsedPublicKey::new(verification, &point).map_err(invalid)?)
            }
            "OKP" if member("crv")? == "Ed25519" => {
                PublicKey::Ed25519(ParsedPublicKey::new(&signature::ED25519, decoded("x")?).map_err(invalid)?)
            }
            _ => return Ok(None), // X25519 for key agreement, Ed448, other types
        };
        let key = Key { kid: kid.into(), alg: algorithm, public };
        match algorithm {
            Some(algorithm) if !key.fits(algorithm) => Err(format!("{what} can't be used with {alg}")),
            _ => Ok(Some(key)),
        }
    }
}

/// Why a token is not valid
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum JwtError {
    /// Not a JWS in compact form, or an algorithm that is refused (`none`, `HS256`...)
    #[error("{0}")]
    Malformed(String),
    /// No key of the set has the `kid` of the header and its algorithm: the issuer may have new keys
    #[error("no key {}for {alg}", if kid.is_empty() { String::new() } else { format!("{kid} ") })]
    UnknownKey { kid: String, alg: &'static str },
    /// A key was found, and the signature is wrong
    #[error("the signature of the JWT is wrong")]
    BadSignature,
}

/// The payload of a JWT in compact form (RFC 7515, 7519) whose signature a key of the set checks: the key with the
/// header's `kid`, or without one every key of the algorithm. The algorithm is the header's, and must be the key's:
/// a key can't be used with another algorithm. The claims (`exp`, `iss`, `aud`...) are for the caller to check.
pub(crate) fn verify_jwt(token: &str, keys: &JwkSet) -> Result<Vec<u8>, JwtError> {
    let malformed = |why: String| JwtError::Malformed(why);
    let parts: Vec<&str> = token.split('.').collect();
    let &[header, payload, signature] = parts.as_slice() else {
        return Err(malformed("not a JWT: three parts separated by '.'".into()));
    };
    let (Ok(header), Ok(payload), Ok(signature)) =
        (URL64.decode(header), URL64.decode(payload), URL64.decode(signature))
    else {
        return Err(malformed("not a JWT: a part is not base64url".into()));
    };
    let header: Option<Json> = serde_json::from_slice(&header).ok();
    let Some(Json::String(alg)) = header.as_ref().and_then(|header| header.get("alg")) else {
        return Err(malformed("the header of the JWT has no alg".into()));
    };
    let Some(algorithm) = Algorithm::of(alg) else {
        return Err(malformed(format!("the algorithm {alg} is refused")));
    };
    // Extensions that must be understood, and none is
    if header.as_ref().is_some_and(|header| header.get("crit").is_some()) {
        return Err(malformed("crit is not supported".into()));
    }
    let kid = match header.as_ref().and_then(|header| header.get("kid")) {
        Some(Json::String(kid)) => kid.as_str(),
        _ => "",
    };
    let input = &token.as_bytes()[..token.rfind('.').expect("three parts")];
    let mut found = false;
    for key in keys.keys.iter().filter(|key| (kid.is_empty() || key.kid == kid) && key.fits(algorithm)) {
        found = true;
        if key.verify(algorithm, input, &signature) {
            return Ok(payload);
        }
    }
    Err(match found {
        true => JwtError::BadSignature,
        false => JwtError::UnknownKey { kid: kid.into(), alg: algorithm.name() },
    })
}

/// A big number of a JWK without its leading zeros, as aws-lc-rs takes it
fn without_leading_zeros(mut bytes: Vec<u8>) -> Vec<u8> {
    let zeros = bytes.iter().take_while(|&&byte| byte == 0).count();
    bytes.drain(..zeros);
    bytes
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::rsa::KeySize;
    use aws_lc_rs::signature::{
        EcdsaKeyPair, EcdsaSigningAlgorithm, Ed25519KeyPair, KeyPair, RsaEncoding, RsaKeyPair,
    };
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    use super::*;

    /// A private key of a test, and its public JWK
    enum Signer {
        Rsa(RsaKeyPair),
        Ec(EcdsaKeyPair),
        Ed(Ed25519KeyPair),
    }

    impl Signer {
        fn rsa() -> Self {
            Self::Rsa(RsaKeyPair::generate(KeySize::Rsa2048).unwrap())
        }

        fn ec(algorithm: &'static EcdsaSigningAlgorithm) -> Self {
            Self::Ec(EcdsaKeyPair::generate(algorithm).unwrap())
        }

        fn ed() -> Self {
            Self::Ed(Ed25519KeyPair::generate().unwrap())
        }

        /// The JWK of its public key, with these members (`"kid":"a"`)
        fn jwk(&self, members: &str) -> String {
            let text = |bytes: &[u8]| URL_SAFE_NO_PAD.encode(bytes);
            let key = match self {
                Self::Rsa(key) => {
                    let components = RsaPublicKeyComponents::<Vec<u8>>::from(key.public_key());
                    format!(r#""kty":"RSA","n":"{}","e":"{}""#, text(&components.n), text(&components.e))
                }
                Self::Ec(key) => {
                    let point = key.public_key().as_ref();
                    let size = (point.len() - 1) / 2;
                    let crv = CURVES.iter().find(|(_, own, ..)| *own == size).unwrap().0;
                    let (x, y) = (text(&point[1..=size]), text(&point[1 + size..]));
                    format!(r#""kty":"EC","crv":"{crv}","x":"{x}","y":"{y}""#)
                }
                Self::Ed(key) => {
                    format!(r#""kty":"OKP","crv":"Ed25519","x":"{}""#, text(key.public_key().as_ref()))
                }
            };
            match members {
                "" => format!("{{{key}}}"),
                members => format!("{{{key},{members}}}"),
            }
        }

        /// A token of the payload, with this header
        fn sign(&self, header: &str, payload: &str) -> String {
            let input = format!("{}.{}", URL_SAFE_NO_PAD.encode(header), URL_SAFE_NO_PAD.encode(payload));
            let alg: Json = serde_json::from_str(header).unwrap();
            let alg = alg["alg"].as_str().unwrap();
            let signature = match self {
                Self::Rsa(key) => {
                    let encoding: &dyn RsaEncoding = match alg {
                        "RS256" => &signature::RSA_PKCS1_SHA256,
                        "RS384" => &signature::RSA_PKCS1_SHA384,
                        "RS512" => &signature::RSA_PKCS1_SHA512,
                        "PS256" => &signature::RSA_PSS_SHA256,
                        "PS384" => &signature::RSA_PSS_SHA384,
                        _ => &signature::RSA_PSS_SHA512,
                    };
                    let mut signature = vec![0; key.public_modulus_len()];
                    key.sign(encoding, &SystemRandom::new(), input.as_bytes(), &mut signature).unwrap();
                    signature
                }
                Self::Ec(key) => key.sign(&SystemRandom::new(), input.as_bytes()).unwrap().as_ref().to_vec(),
                Self::Ed(key) => key.sign(input.as_bytes()).as_ref().to_vec(),
            };
            format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature))
        }
    }

    fn set(jwks: &[String]) -> JwkSet {
        JwkSet::parse(format!(r#"{{"keys":[{}]}}"#, jwks.join(",")).as_bytes()).unwrap()
    }

    fn header(alg: &str, kid: &str) -> String {
        match kid {
            "" => format!(r#"{{"alg":"{alg}","typ":"JWT"}}"#),
            kid => format!(r#"{{"alg":"{alg}","typ":"JWT","kid":"{kid}"}}"#),
        }
    }

    const PAYLOAD: &str = r#"{"sub":"ann"}"#;

    #[test]
    fn every_algorithm() {
        let rsa = Signer::rsa();
        let keys = [
            (Signer::ec(&signature::ECDSA_P256_SHA256_FIXED_SIGNING), "ES256"),
            (Signer::ec(&signature::ECDSA_P384_SHA384_FIXED_SIGNING), "ES384"),
            (Signer::ec(&signature::ECDSA_P521_SHA512_FIXED_SIGNING), "ES512"),
            (Signer::ed(), "EdDSA"),
        ];
        let mut jwks = vec![rsa.jwk(r#""kid":"rsa""#)];
        jwks.extend(keys.iter().map(|(key, alg)| key.jwk(&format!(r#""kid":"{alg}""#))));
        let keys_of_set = set(&jwks);
        assert_eq!(keys_of_set.len(), 5);
        for alg in ["RS256", "RS384", "RS512", "PS256", "PS384", "PS512"] {
            let token = rsa.sign(&header(alg, "rsa"), PAYLOAD);
            assert_eq!(verify_jwt(&token, &keys_of_set), Ok(PAYLOAD.as_bytes().to_vec()), "{alg}");
            // Without kid: every key of the algorithm
            let token = rsa.sign(&header(alg, ""), PAYLOAD);
            assert_eq!(verify_jwt(&token, &keys_of_set), Ok(PAYLOAD.as_bytes().to_vec()), "{alg}");
        }
        for (key, alg) in &keys {
            let token = key.sign(&header(alg, alg), PAYLOAD);
            assert_eq!(verify_jwt(&token, &keys_of_set), Ok(PAYLOAD.as_bytes().to_vec()), "{alg}");
            // Another payload under the signature
            let (head, rest) = token.split_once('.').unwrap();
            let signature = rest.split_once('.').unwrap().1;
            let forged = format!("{head}.{}.{signature}", URL_SAFE_NO_PAD.encode(r#"{"sub":"bob"}"#));
            assert_eq!(verify_jwt(&forged, &keys_of_set), Err(JwtError::BadSignature), "{alg}");
        }
    }

    #[test]
    fn the_key_of_the_kid_and_of_the_algorithm() {
        let (a, b) = (Signer::ec(&signature::ECDSA_P256_SHA256_FIXED_SIGNING), Signer::ed());
        let keys = set(&[a.jwk(r#""kid":"a","alg":"ES256","use":"sig""#), b.jwk(r#""kid":"b""#)]);
        assert!(verify_jwt(&a.sign(&header("ES256", "a"), PAYLOAD), &keys).is_ok());
        assert!(verify_jwt(&a.sign(&header("ES256", ""), PAYLOAD), &keys).is_ok());
        // Signed by a, under the kid of b: b is not a key of ES256
        let unknown = |kid: &str, alg| JwtError::UnknownKey { kid: kid.into(), alg };
        assert_eq!(verify_jwt(&a.sign(&header("ES256", "b"), PAYLOAD), &keys), Err(unknown("b", "ES256")));
        assert_eq!(verify_jwt(&a.sign(&header("ES256", "z"), PAYLOAD), &keys), Err(unknown("z", "ES256")));
        assert_eq!(unknown("z", "ES256").to_string(), "no key z for ES256");
        // A key of the kid and of the algorithm, whose signature is wrong
        let other = Signer::ec(&signature::ECDSA_P256_SHA256_FIXED_SIGNING);
        assert_eq!(
            verify_jwt(&other.sign(&header("ES256", "a"), PAYLOAD), &keys),
            Err(JwtError::BadSignature)
        );
        // A key with alg is used with its own only: an RSA key of RS256 doesn't check PS256
        let rsa = Signer::rsa();
        let keys = set(&[rsa.jwk(r#""alg":"RS256""#)]);
        assert!(verify_jwt(&rsa.sign(&header("RS256", ""), PAYLOAD), &keys).is_ok());
        assert_eq!(verify_jwt(&rsa.sign(&header("PS256", ""), PAYLOAD), &keys), Err(unknown("", "PS256")));
        assert_eq!(unknown("", "PS256").to_string(), "no key for PS256");
    }

    #[test]
    fn tokens_that_are_not_valid() {
        let key = Signer::ed();
        let keys = set(&[key.jwk("")]);
        let token = key.sign(&header("EdDSA", ""), PAYLOAD);
        let malformed = |why: &str| Err(JwtError::Malformed(why.into()));
        let encoded = |text: &str| URL_SAFE_NO_PAD.encode(text);
        let cases = [
            ("a.b".to_owned(), "not a JWT: three parts separated by '.'"),
            (format!("{token}.x"), "not a JWT: three parts separated by '.'"),
            (format!("!{token}"), "not a JWT: a part is not base64url"),
            (format!("{}.{}.", encoded("{}"), encoded(PAYLOAD)), "the header of the JWT has no alg"),
            (format!("{}.{}.", encoded("[1]"), encoded(PAYLOAD)), "the header of the JWT has no alg"),
            (
                format!("{}.{}.", encoded(r#"{"alg":1}"#), encoded(PAYLOAD)),
                "the header of the JWT has no alg",
            ),
            (
                format!("{}.{}.", encoded(r#"{"alg":"none"}"#), encoded(PAYLOAD)),
                "the algorithm none is refused",
            ),
            (
                format!("{}.{}.eA", encoded(r#"{"alg":"HS256"}"#), encoded(PAYLOAD)),
                "the algorithm HS256 is refused",
            ),
        ];
        for (token, why) in cases {
            assert_eq!(verify_jwt(&token, &keys), malformed(why), "{token}");
        }
        let critical = key.sign(r#"{"alg":"EdDSA","crit":["exp"]}"#, PAYLOAD);
        assert_eq!(verify_jwt(&critical, &keys), malformed("crit is not supported"));
        // A padded signature is read too, as C++ reads it; Ed25519 signatures have 64 bytes: 2 = of padding
        assert!(verify_jwt(&format!("{token}=="), &keys).is_ok());
    }

    #[test]
    fn keys_that_are_skipped() {
        let ec = Signer::ec(&signature::ECDSA_P256_SHA256_FIXED_SIGNING);
        let skipped = [
            ec.jwk(r#""use":"enc""#),
            r#"{"kty":"oct","k":"c2VjcmV0","alg":"HS256"}"#.to_owned(),
            r#"{"kty":"oct","k":"c2VjcmV0"}"#.to_owned(),
            r#"{"kty":"OKP","crv":"X25519","x":"AAAA"}"#.to_owned(),
            r#"{"kty":"OKP","crv":"Ed448","x":"AAAA"}"#.to_owned(),
        ];
        assert_eq!(set(&skipped).len(), 0);
    }

    #[test]
    fn wrong_sets_and_keys() {
        let error = |json: &str| JwkSet::parse(json.as_bytes()).err().unwrap();
        let in_set = |jwk: &str| error(&format!(r#"{{"keys":[{jwk}]}}"#));
        let set_of = "a JWK set is a JSON object with an array keys";
        assert_eq!(error("x"), set_of);
        assert_eq!(error("[]"), set_of);
        assert_eq!(error(r#"{"keys":1}"#), set_of);
        assert_eq!(in_set("1"), "a key of a JWK set is not an object");
        assert_eq!(in_set(r#"{"kty":1}"#), "kty of a JWK is not a string");
        let rsa = Signer::rsa();
        let jwk: Json = serde_json::from_str(&rsa.jwk("")).unwrap();
        let (n, e) = (jwk["n"].as_str().unwrap(), jwk["e"].as_str().unwrap());
        assert_eq!(in_set(r#"{"kty":"RSA","kid":"k","n":"!","e":"AQAB"}"#), "the key k: n is not base64url");
        assert_eq!(in_set(r#"{"kty":"RSA","e":"AQAB"}"#), "the key 0 has no n and e");
        let bits = |bytes: usize| URL_SAFE_NO_PAD.encode(vec![0xff; bytes]);
        assert_eq!(
            in_set(&format!(r#"{{"kty":"RSA","n":"{}","e":"AQAB"}}"#, bits(128))),
            "the key 0 has 1024 bits: RSA needs 2048 at least"
        );
        assert_eq!(
            in_set(&format!(r#"{{"kty":"RSA","n":"{}","e":"AQAB"}}"#, bits(1025))),
            "the key 0 has 8200 bits: RSA takes 8192 at most"
        );
        // An even n is not a key
        let even = URL_SAFE_NO_PAD.encode([vec![0xff; 255], vec![0xfe]].concat());
        assert_eq!(
            in_set(&format!(r#"{{"kty":"RSA","n":"{even}","e":"AQAB"}}"#)),
            "the key 0 is not a valid public key"
        );
        // Leading zeros are taken
        let zeros = URL_SAFE_NO_PAD.encode([vec![0, 0], URL_SAFE_NO_PAD.decode(n).unwrap()].concat());
        let keys = set(&[format!(r#"{{"kty":"RSA","n":"{zeros}","e":"{e}"}}"#)]);
        assert!(verify_jwt(&rsa.sign(&header("RS256", ""), PAYLOAD), &keys).is_ok());

        let ec = Signer::ec(&signature::ECDSA_P256_SHA256_FIXED_SIGNING);
        let jwk: Json = serde_json::from_str(&ec.jwk("")).unwrap();
        let (x, y) = (jwk["x"].as_str().unwrap(), jwk["y"].as_str().unwrap());
        assert_eq!(
            in_set(&format!(r#"{{"kty":"EC","crv":"P-192","x":"{x}","y":"{y}"}}"#)),
            "the key 0 has the curve P-192: not one of P-256, P-384, P-521"
        );
        let long = URL_SAFE_NO_PAD.encode([0; 33]);
        assert_eq!(
            in_set(&format!(r#"{{"kty":"EC","crv":"P-256","x":"{long}","y":"{y}"}}"#)),
            "the key 0: x and y are longer than a coordinate of P-256"
        );
        assert_eq!(
            in_set(&format!(r#"{{"kty":"EC","crv":"P-256","x":"{y}","y":"{x}"}}"#)),
            "the key 0 is not a valid public key"
        );
        assert_eq!(
            in_set(&format!(r#"{{"kty":"EC","crv":"P-256","x":"{x}","y":"{y}","alg":"ES384"}}"#)),
            "the key 0 can't be used with ES384"
        );
        assert_eq!(
            in_set(r#"{"kty":"OKP","crv":"Ed25519","x":"AAAA"}"#),
            "the key 0 is not a valid public key"
        );
        assert_eq!(
            in_set(&format!(r#"{},{}"#, ec.jwk(""), r#"{"kty":"OKP","crv":"Ed25519","x":"AAAA"}"#)),
            "the key 1 is not a valid public key"
        );
    }
}
