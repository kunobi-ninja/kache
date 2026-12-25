use std::{
    env, fs, process, thread,
    time::{Duration, Instant},
};
fn main() {
    let args: Vec<_> = env::args_os().skip(1).collect();
    if args.iter().any(|arg| arg == "cold_probe")
        && args.iter().any(|arg| {
            arg.to_string_lossy().starts_with("--emit=") && arg.to_string_lossy().contains("link")
        })
    {
        let root = env::current_exe().unwrap();
        let root = root.parent().unwrap();
        let fail =
            root.join("fail_once").exists() && fs::File::create_new(root.join("failed")).is_ok();
        if !fail {
            fs::File::create_new(root.join("compiled")).expect("duplicate cold compile");
        }
        let start = Instant::now();
        while (0..5)
            .filter(|i| {
                let log = fs::read_to_string(root.join(format!("{i}.log"))).unwrap_or_default();
                log.contains("waiting for in-flight dependency discovery")
                    || log.contains("waiting for in-flight compile")
            })
            .count()
            < 4
        {
            assert!(start.elapsed() < Duration::from_secs(30), "missing waiters");
            thread::sleep(Duration::from_millis(10));
        }
        if fail {
            eprintln!("injected cold compile failure");
            process::exit(1);
        }
    }
    let status = process::Command::new(env::var_os("REAL_RUSTC").unwrap())
        .args(args)
        .status()
        .unwrap();
    process::exit(status.code().unwrap_or(1));
}
