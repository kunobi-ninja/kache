use super::*;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::os::unix::process::CommandExt;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

const FIXTURE: &str = "frontend::boundary_tests::frontend_process_fixture";
const IMAGES: &str = "frontend::boundary_tests::frontend_images_fixture";
const HANDOFF_FIXTURE: &str = "KACHE_FRONTEND_TEST_HANDOFF";

struct ChildGuard {
    child: Child,
    finished: bool,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[test]
fn unfinished_frontends_are_killed_and_reaped_by_the_fixture_guard() {
    let child = Command::new("sleep")
        .arg("30")
        .env("PATH", env!("PATH"))
        .spawn()
        .unwrap();
    let pid = child.id() as libc::pid_t;
    drop(ChildGuard {
        child,
        finished: false,
    });
    let mut status = 0;
    let reaped = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
    let error = std::io::Error::last_os_error();
    if reaped == 0 {
        // The child is still unreaped, so its PID cannot name another process.
        unsafe {
            libc::kill(pid, libc::SIGKILL);
            libc::waitpid(pid, &mut status, 0);
        }
    }
    assert_eq!(reaped, -1, "fixture guard left its child unreaped");
    assert_eq!(error.raw_os_error(), Some(libc::ECHILD));
}

#[test]
#[ignore = "subprocess fixture for the public frontend boundary"]
fn frontend_process_fixture() {
    let result = if std::env::var_os(HANDOFF_FIXTURE).is_some() {
        forward_engine_handed_back(
            &std::env::current_exe().unwrap(),
            "fixture-version",
            &std::env::args_os().collect::<Vec<_>>(),
            Instant::now(),
        )
    } else {
        run("fixture-version")
    };
    std::process::exit(result.unwrap());
}

#[test]
#[ignore = "prepares executable images without inheritable write handles in the parent"]
fn frontend_images_fixture() {
    let directory = std::path::PathBuf::from(std::env::var_os("KACHE_FRONTEND_IMAGES").unwrap());
    let frontend = directory.join("kache");
    std::fs::copy(std::env::current_exe().unwrap(), &frontend).unwrap();
    let engine = directory.join("kache-engine");
    // The first SWAP_BOUNCES starts hand the invocation back to the frontend
    // as an engine of another release does.
    std::fs::write(
        &engine,
        r##"#!/bin/sh
count=$(cat "$FORWARDED_FILE.count" 2>/dev/null || echo 0)
printf '%s' $((count + 1)) > "$FORWARDED_FILE.count"
if [ "$count" -lt "${SWAP_BOUNCES:-0}" ]; then frontend=$4; shift 6; exec "$frontend" "$@"; fi
printf '%s\0' "$@" > "$FORWARDED_FILE"
printf '%s' "${KACHE_EXECUTION_HANDED_BACK-}" > "$FORWARDED_FILE.handoff"
printf '%s' "${KACHE_FRONTEND_SWAP-}" > "$FORWARDED_FILE.swap"
printf 'engine-stdout-\377'
printf 'engine-stderr-\376' >&2
exit 29
"##,
    )
    .unwrap();
    std::fs::set_permissions(&engine, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// A directory holding a frontend copy of this test binary and an engine
/// script, written by a child: another test's fork must never inherit a
/// writable frontend or engine FD.
fn images() -> (tempfile::TempDir, std::path::PathBuf) {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let directory = root.path().canonicalize().unwrap();
    let prepared = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", IMAGES, "--ignored", "--nocapture"])
        .env_clear()
        .env("KACHE_FRONTEND_IMAGES", &directory)
        .output()
        .unwrap();
    assert!(prepared.status.success(), "{prepared:?}");
    (root, directory)
}

fn run_case(arg0: OsString, flag: Option<&str>, expected_connections: usize) -> i32 {
    let (_root, directory) = images();
    let frontend = directory.join("kache");
    let config = directory.join("config.toml");
    std::fs::write(&config, "").unwrap();
    let socket = directory.join("control");
    let listener = UnixListener::bind(&socket).unwrap();
    listener.set_nonblocking(true).unwrap();
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600)).unwrap();
    let forwarded = directory.join("forwarded");
    let stdout = directory.join("stdout");
    let stderr = directory.join("stderr");
    let args = ["--exact", FIXTURE, "--ignored", "--nocapture"];
    let original_args = std::iter::once(arg0.clone())
        .chain(args.map(OsString::from))
        .collect::<Vec<_>>();
    let compiler = matches!(arg0.to_str(), Some("cc" | "kache-clang-cl" | "kache-cl"));
    assert_eq!(engine_only(&original_args), !compiler);
    let mut command = Command::new(&frontend);
    command
        .arg0(&arg0)
        .args(args)
        .env_clear()
        .env("PATH", env!("PATH"))
        .env("HOME", &directory)
        .env("TMPDIR", &directory)
        .env("KACHE_CONFIG", &config)
        .env("KACHE_HOST_CONFIG", "")
        .env("KACHE_CACHE_DIR", directory.join("cache"))
        .env("KACHE_RUNTIME_DIR", directory.join("runtime"))
        .env("KACHE_SOCKET_PATH", &socket)
        .env("FORWARDED_FILE", &forwarded)
        .current_dir(&directory)
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&stdout).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap());
    if let Some(flag) = flag {
        let value = if flag == crate::SWAP_ENV {
            "0/300"
        } else {
            "1"
        };
        command.env(flag, value);
    }
    let mut child = ChildGuard {
        child: command.spawn().unwrap(),
        finished: false,
    };
    let mut connections = 0;
    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        loop {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    connections += 1;
                    stream
                        .set_write_timeout(Some(Duration::from_secs(1)))
                        .unwrap();
                    let mut decline =
                        serde_json::to_vec(&kache_protocol::execution::ExecutionReply::Declined {
                            reason: "frontend boundary fixture".to_owned(),
                        })
                        .unwrap();
                    decline.push(b'\n');
                    let _ = stream.write_all(&decline);
                }
                Err(error) => {
                    assert_eq!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock,
                        "frontend listener failed: {error}"
                    );
                    break;
                }
            }
        }
        if let Some(status) = child.child.try_wait().unwrap() {
            child.finished = true;
            break status;
        }
        assert!(Instant::now() < deadline, "frontend did not finish");
        std::thread::sleep(Duration::from_millis(2));
    };
    let output = std::fs::read(stdout).unwrap();
    let error = std::fs::read(stderr).unwrap();
    assert_eq!(connections, expected_connections);
    let handoff = std::fs::read(directory.join("forwarded.handoff")).unwrap();
    assert_eq!(
        handoff,
        if flag == Some(HANDOFF_FIXTURE) {
            b"1".as_slice()
        } else {
            b"".as_slice()
        }
    );
    assert!(output.ends_with(b"engine-stdout-\xff"), "{output:?}");
    assert_eq!(error, b"engine-stderr-\xfe");
    let bytes = std::fs::read(forwarded).unwrap();
    let fields = bytes
        .strip_suffix(b"\0")
        .unwrap()
        .split(|byte| *byte == 0)
        .collect::<Vec<_>>();
    assert_eq!(fields.len(), 5 + original_args.len());
    assert_eq!(fields[0], crate::FORWARDED_ARGV_FLAG.as_bytes());
    assert_eq!(fields[1], b"fixture-version");
    std::str::from_utf8(fields[2])
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert_eq!(fields[3], frontend.as_os_str().as_bytes());
    let metadata = std::fs::metadata(&frontend).unwrap();
    assert_eq!(
        fields[4],
        format!("{}:{}", metadata.dev(), metadata.ino()).as_bytes()
    );
    for (actual, expected) in fields[5..].iter().zip(original_args) {
        assert_eq!(*actual, expected.as_bytes());
    }
    status.code().expect("frontend was terminated by a signal")
}

#[test]
fn cli_forwarding_preserves_native_argv_streams_version_and_image_identity() {
    assert_eq!(run_case("client-ñ\nname".into(), None, 0), 29);
}

#[test]
fn compiler_requests_try_the_daemon_before_forwarding_a_declined_request() {
    assert_eq!(run_case("cc".into(), None, 1), 29);
}

#[test]
fn native_launcher_requests_try_the_daemon_and_preserve_argv_on_fallback() {
    for launcher in ["kache-clang-cl", "kache-cl"] {
        assert_eq!(run_case(launcher.into(), None, 1), 29);
    }
}

#[test]
fn a_handed_back_frontend_forwards_the_no_recovery_marker_and_exit_code() {
    assert_eq!(run_case("cc".into(), Some(HANDOFF_FIXTURE), 0), 29);
}

#[test]
fn family_probe_forwarding_never_contacts_the_daemon() {
    assert_eq!(
        run_case("cc".into(), Some("KACHE_FAMILY_PROBE_ACTIVE"), 0),
        29
    );
}

#[test]
fn build_script_forwarding_never_contacts_the_daemon() {
    assert_eq!(
        run_case("cc".into(), Some("KACHE_BUILD_SCRIPT_PATH"), 0),
        29
    );
}

#[test]
fn a_resumed_wait_forwards_a_compiler_request_without_the_daemon() {
    assert_eq!(run_case("cc".into(), Some(crate::SWAP_ENV), 0), 29);
}

struct Swap {
    code: Option<i32>,
    stderr: String,
    starts: usize,
    wait: String,
}

/// Run the frontend against an engine that hands its first `bounces` starts
/// back as a release mismatch, within a 300 ms bound.
fn run_swap(bounces: usize) -> Swap {
    let (_root, directory) = images();
    let forwarded = directory.join("forwarded");
    let stderr = directory.join("stderr");
    let mut child = ChildGuard {
        child: Command::new(directory.join("kache"))
            .args(["--exact", FIXTURE, "--ignored", "--nocapture"])
            .env_clear()
            .env("PATH", env!("PATH"))
            .env("HOME", &directory)
            .env("FORWARDED_FILE", &forwarded)
            .env("SWAP_BOUNCES", bounces.to_string())
            // The bound arrives as an earlier image of this invocation hands it on.
            .env(crate::SWAP_ENV, "0/300")
            .current_dir(&directory)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn()
            .unwrap(),
        finished: false,
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        if let Some(status) = child.child.try_wait().unwrap() {
            child.finished = true;
            break status;
        }
        assert!(Instant::now() < deadline, "frontend did not finish");
        std::thread::sleep(Duration::from_millis(2));
    };
    Swap {
        code: status.code(),
        stderr: String::from_utf8_lossy(&std::fs::read(stderr).unwrap()).into_owned(),
        starts: std::fs::read_to_string(directory.join("forwarded.count"))
            .unwrap()
            .parse()
            .unwrap(),
        wait: std::fs::read_to_string(directory.join("forwarded.swap")).unwrap_or_default(),
    }
}

#[test]
fn a_mismatch_handed_back_within_the_bound_reaches_the_new_engine() {
    let swap = run_swap(2);
    assert_eq!(swap.code, Some(29), "{}", swap.stderr);
    assert_eq!(swap.starts, 3);
    // Steps of 10, 10 and 20 ms, each before a start.
    assert_eq!(swap.wait, "40/300");
}

#[test]
fn a_permanent_mismatch_fails_with_the_usual_message_after_the_bound() {
    let swap = run_swap(1000);
    assert_eq!(swap.code, Some(101), "{}", swap.stderr);
    assert!(
        swap.stderr.contains(crate::swap::RELEASES_DIFFER),
        "{}",
        swap.stderr
    );
    // Steps of 10, 10, 20, 40, 80 and the remaining 140 ms.
    assert_eq!(swap.starts, 6);
    assert_eq!(swap.wait, "");
}
