//! `nn-auth`: what the tables of the HTTP plugins that authenticate need. See `doc/http.md`.

use std::io::BufRead;
use std::process::ExitCode;

use nodenative_http::{PASSWORD_ITERATIONS, hash_password, new_token, token_hash};

const USAGE: &str = "usage: nn-auth COMMAND
  hash-password   write the hash of the password of the input's first line, for a table of users
  new-token       write a random token, for a client, and its hash, for a table of tokens
  -h, --help      this text
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["hash-password"] => hash(),
        ["new-token"] => {
            let token = new_token();
            println!("token {token}\nhash  {}", token_hash(&token));
            ExitCode::SUCCESS
        }
        ["-h" | "--help"] => {
            print!("{USAGE}");
            ExitCode::SUCCESS
        }
        _ => {
            eprint!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

/// Reads the password from the input, not from the command line: a command line is seen by `ps` and kept in a history
fn hash() -> ExitCode {
    let mut line = Vec::new();
    if let Err(e) = std::io::stdin().lock().read_until(b'\n', &mut line) {
        eprintln!("nn-auth: hash-password: {e}");
        return ExitCode::FAILURE;
    }
    let password =
        line.strip_suffix(b"\n").map_or(&line[..], |line| line.strip_suffix(b"\r").unwrap_or(line));
    if password.is_empty() {
        eprintln!("nn-auth: hash-password reads the password from the input: no password");
        return ExitCode::from(2);
    }
    println!("{}", hash_password(password, PASSWORD_ITERATIONS));
    ExitCode::SUCCESS
}
