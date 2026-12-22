//! The `nn-auth` tool

use std::io::{ErrorKind, Write};
use std::process::{Command, Output, Stdio};

use nodenative::http::{token_hash, verify_password};

/// Runs `nn-auth` with these arguments and this input
fn nn_auth(args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_nn-auth"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // It may exit without reading it, e.g. on a wrong command
    if let Err(e) = child.stdin.take().unwrap().write_all(input) {
        assert_eq!(e.kind(), ErrorKind::BrokenPipe);
    }
    child.wait_with_output().unwrap()
}

fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap()
}

#[test]
fn hash_password() {
    for (input, password) in [
        (&b"s3cret pass\nnext line\n"[..], &b"s3cret pass"[..]),
        (b"s3cret pass\r\n", b"s3cret pass"),
        (b"no line break", b"no line break"),
        (b"\xff \r\r\n", b"\xff \r"),
    ] {
        let output = nn_auth(&["hash-password"], input);
        assert!(output.status.success(), "{}", text(&output.stderr));
        let hash = text(&output.stdout).strip_suffix('\n').unwrap();
        assert!(hash.starts_with("$pbkdf2-sha256$600000$"), "{hash}");
        assert!(verify_password(hash, password));
    }
    for input in [&b""[..], b"\n", b"\r\n"] {
        let output = nn_auth(&["hash-password"], input);
        assert_eq!(output.status.code(), Some(2));
        assert_eq!(
            (text(&output.stdout), text(&output.stderr)),
            ("", "nn-auth: hash-password reads the password from the input: no password\n")
        );
    }
}

#[test]
fn new_token() {
    let output = nn_auth(&["new-token"], b"");
    assert!(output.status.success());
    let lines: Vec<&str> = text(&output.stdout).lines().collect();
    let [token, hash] = lines[..] else { panic!("{lines:?}") };
    let token = token.strip_prefix("token ").unwrap();
    assert_eq!(token.len(), 43);
    assert_eq!(hash, format!("hash  {}", token_hash(token)));
    assert_ne!(text(&nn_auth(&["new-token"], b"").stdout), text(&output.stdout));
}

#[test]
fn usage() {
    let help = nn_auth(&["--help"], b"");
    assert!(help.status.success());
    assert!(text(&help.stdout).starts_with("usage: nn-auth COMMAND\n"));
    for args in [&[][..], &["hash"], &["hash-password", "pw"], &["new-token", "x"], &["-x"]] {
        // More than a pipe holds: it exits without reading it
        let wrong = nn_auth(args, &[b'x'; 1 << 20]);
        assert_eq!((wrong.status.code(), text(&wrong.stdout)), (Some(2), ""), "{args:?}");
        assert_eq!(text(&wrong.stderr), text(&help.stdout));
    }
}
