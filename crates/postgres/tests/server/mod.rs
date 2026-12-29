//! A PostgreSQL server for the tests of a program, as `Server` of the C++ tests: `initdb` and `pg_ctl` make it in a
//! temporary folder, on a free port of 127.0.0.1, with `wal_level=logical`, and stop it when the program ends. None
//! when the build found no `initdb` (`NNATIVE_PG_BIN` of build.rs): the tests that need it pass without it then.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use nodenative_postgres::Link;

/// A server, and how to reach it
pub struct Server {
    dir: PathBuf,
    /// For libpq: its host, port, user and database
    pub conninfo: String,
}

static SERVER: OnceLock<Option<Server>> = OnceLock::new();

/// The server, started by the first test that needs it
pub fn server() -> Option<&'static Server> {
    SERVER
        .get_or_init(|| {
            let bin = env!("NNATIVE_PG_BIN");
            if bin.is_empty() {
                eprintln!("no initdb: the build found no PostgreSQL server, the test passes without it");
                return None;
            }
            Some(Server::start(Path::new(bin)))
        })
        .as_ref()
}

impl Server {
    fn start(bin: &Path) -> Self {
        stop_orphans(bin);
        let dir = std::env::temp_dir().join(format!("nnpg-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let data = dir.join("data");
        let initdb = Command::new(bin.join("initdb"))
            .arg("-D")
            .arg(&data)
            .args(["-U", "nn", "-A", "trust", "-E", "UTF8", "--no-sync"])
            .stdout(Stdio::null())
            .output()
            .unwrap();
        assert!(initdb.status.success(), "initdb: {}", String::from_utf8_lossy(&initdb.stderr));
        let options = format!(
            "-p {port} -k '' -c listen_addresses=127.0.0.1 -c wal_level=logical -c fsync=off -c max_wal_senders=20 \
             -c max_replication_slots=20"
        );
        let started = Command::new(bin.join("pg_ctl"))
            .arg("-D")
            .arg(&data)
            .arg("-l")
            .arg(dir.join("server.log"))
            .args(["-w", "-o", &options, "start"])
            .stdout(Stdio::null())
            .status()
            .unwrap();
        assert!(started.success(), "pg_ctl start: see {}", dir.join("server.log").display());
        // SAFETY: a function without arguments, which the exit of the program calls
        unsafe { libc::atexit(stop) };
        Self { dir, conninfo: format!("host=127.0.0.1 port={port} user=nn dbname=postgres") }
    }

    /// Runs SQL: the rows of its result, each value as text, none for a null
    pub fn sql(&self, text: &str) -> Vec<Vec<Option<String>>> {
        let mut link = Link::new("test server", &self.conninfo, "nodenative test server", false).unwrap();
        link.connect_now().unwrap();
        let result = link.exec_now(text).unwrap_or_else(|e| panic!("{text}: {e}"));
        (0..result.rows())
            .map(|row| {
                (0..result.columns())
                    .map(|column| {
                        result.value(row, column).map(|value| String::from_utf8_lossy(value).into_owned())
                    })
                    .collect()
            })
            .collect()
    }

    /// Ends the connections of an application
    pub fn terminate(&self, application: &str) {
        self.sql(&format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '{application}'"
        ));
    }
}

/// At the end of the program: stops the server, and removes its folder
extern "C" fn stop() {
    if let Some(Some(server)) = SERVER.get() {
        stop_server(Path::new(env!("NNATIVE_PG_BIN")), &server.dir);
    }
}

fn stop_server(bin: &Path, dir: &Path) {
    let _ = Command::new(bin.join("pg_ctl"))
        .arg("-D")
        .arg(dir.join("data"))
        .args(["-m", "immediate", "-w", "stop"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let _ = std::fs::remove_dir_all(dir);
}

/// The servers of programs that were killed before their end, such as a test that hung
fn stop_orphans(bin: &Path) {
    let Ok(entries) = std::fs::read_dir(std::env::temp_dir()) else { return };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(pid) =
            name.to_str().and_then(|name| name.strip_prefix("nnpg-")?.parse::<libc::pid_t>().ok())
        else {
            continue;
        };
        // SAFETY: signal 0 only checks that the process exists
        if unsafe { libc::kill(pid, 0) } != 0 {
            stop_server(bin, &entry.path());
        }
    }
}
