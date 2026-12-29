//! With the feature `libpq`: links libpq, found with its `pg_config`: `NNATIVE_POSTGRESQL_DIR/bin`, Homebrew's
//! `postgresql@*` (keg-only from 15, the newest first) and `libpq`, then the `PATH`. Tells the tests where `initdb` and
//! `pg_ctl` are, `NNATIVE_PG_BIN`, empty if there is none: they skip their server then. Debian keeps them in
//! `/usr/lib/postgresql/<version>/bin`. As `cmake/postgresql.cmake` in C++.

use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=NNATIVE_POSTGRESQL_DIR");
    if std::env::var_os("CARGO_FEATURE_LIBPQ").is_none() {
        return;
    }
    let config = pg_config();
    let run = |argument: &str| match Command::new(&config).arg(argument).output() {
        Ok(output) if output.status.success() => String::from_utf8_lossy(&output.stdout).trim().to_owned(),
        _ => panic!("{} {argument} failed", config.display()),
    };
    println!("cargo:rustc-link-search=native={}", run("--libdir"));
    println!("cargo:rustc-link-lib=dylib=pq");
    let prefix = std::env::var_os("NNATIVE_POSTGRESQL_DIR").map(|prefix| PathBuf::from(prefix).join("bin"));
    let initdb = [PathBuf::from(run("--bindir"))]
        .into_iter()
        .chain(prefix)
        .chain(versions(&["/opt/homebrew/opt", "/usr/local/opt"], "postgresql@", "bin"))
        .chain(versions(&["/usr/lib/postgresql"], "", "bin"))
        .find(|folder| folder.join("initdb").is_file() && folder.join("pg_ctl").is_file());
    let bin = initdb.map(|folder| folder.display().to_string()).unwrap_or_default();
    println!("cargo:rustc-env=NNATIVE_PG_BIN={bin}");
}

/// The `pg_config` of PostgreSQL or libpq
fn pg_config() -> PathBuf {
    let folders = std::env::var_os("NNATIVE_POSTGRESQL_DIR")
        .map(|prefix| PathBuf::from(prefix).join("bin"))
        .into_iter()
        .chain(versions(&["/opt/homebrew/opt", "/usr/local/opt"], "postgresql@", "bin"))
        .chain(["/opt/homebrew/opt/libpq/bin", "/usr/local/opt/libpq/bin"].map(PathBuf::from))
        .chain(std::env::var_os("PATH").iter().flat_map(std::env::split_paths).collect::<Vec<_>>());
    for folder in folders {
        let config = folder.join("pg_config");
        if config.is_file() {
            return config;
        }
    }
    panic!(
        "the feature libpq needs pg_config: install libpq (brew install postgresql@17, apt install libpq-dev) or set \
         NNATIVE_POSTGRESQL_DIR"
    )
}

/// The folders `<parent>/<name><version>/<sub>` of `parents`, the highest version first
fn versions(parents: &[&str], name: &str, sub: &str) -> Vec<PathBuf> {
    let mut found: Vec<(u32, PathBuf)> = parents
        .iter()
        .filter_map(|parent| std::fs::read_dir(parent).ok())
        .flatten()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let file_name = entry.file_name();
            let version = file_name.to_str()?.strip_prefix(name)?.parse().ok()?;
            Some((version, entry.path().join(sub)))
        })
        .collect();
    found.sort_by_key(|(version, _)| std::cmp::Reverse(*version));
    found.into_iter().map(|(_, folder)| folder).collect()
}
