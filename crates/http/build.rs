//! With the feature `gssapi`: links the GSSAPI of MIT Kerberos, for KerberosAuth. Found with its `krb5-config`:
//! `NNATIVE_GSSAPI_DIR/bin`, Homebrew's (keg-only), then the `PATH`. macOS' own `krb5-config` is Heimdal's, which has
//! no `gss_acquire_cred_from()`. Tells the tests where `krb5kdc` is: `NNATIVE_KRB5_SBIN`.

use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=NNATIVE_GSSAPI_DIR");
    if std::env::var_os("CARGO_FEATURE_GSSAPI").is_none() {
        return;
    }
    let config = krb5_config();
    let run = |argument: &str| {
        let output =
            Command::new(&config).arg(argument).args((argument == "--libs").then_some("gssapi")).output();
        match output {
            Ok(output) if output.status.success() => {
                String::from_utf8_lossy(&output.stdout).trim().to_owned()
            }
            _ => panic!("{} {argument} failed", config.display()),
        }
    };
    let vendor = run("--vendor");
    if !vendor.contains("Massachusetts") {
        panic!(
            "{} is {vendor}, not MIT Kerberos: set NNATIVE_GSSAPI_DIR to the prefix of MIT Kerberos",
            config.display()
        );
    }
    for flag in run("--libs").split_whitespace() {
        if let Some(folder) = flag.strip_prefix("-L") {
            println!("cargo:rustc-link-search=native={folder}");
        } else if let Some(library) = flag.strip_prefix("-l") {
            println!("cargo:rustc-link-lib=dylib={library}");
        }
    }
    println!("cargo:rustc-env=NNATIVE_KRB5_SBIN={}/sbin", run("--prefix"));
}

/// The `krb5-config` of MIT Kerberos
fn krb5_config() -> PathBuf {
    let folders = std::env::var_os("NNATIVE_GSSAPI_DIR")
        .map(|prefix| PathBuf::from(prefix).join("bin"))
        .into_iter()
        .chain(["/opt/homebrew/opt/krb5/bin", "/usr/local/opt/krb5/bin"].map(PathBuf::from))
        .chain(std::env::var_os("PATH").iter().flat_map(std::env::split_paths).collect::<Vec<_>>());
    for folder in folders {
        let config = folder.join("krb5-config");
        if config.is_file() {
            return config;
        }
    }
    panic!(
        "the feature gssapi needs krb5-config: install MIT Kerberos (brew install krb5, apt install libkrb5-dev) or \
         set NNATIVE_GSSAPI_DIR"
    )
}
