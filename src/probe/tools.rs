use super::{InvocationEnv, ProbeRequest};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Keep the command spelling so a new PATH winner invalidates the probe.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Tool {
    pub program: String,
    pub path: Option<PathBuf>,
    search: Option<String>,
}

fn resolve(program: &str, args: &[String], env: &InvocationEnv) -> Option<PathBuf> {
    let path = Path::new(program);
    if path.components().count() == 1 {
        // GCC can also search target/version subdirectories of these prefixes.
        if env.var_os("GCC_EXEC_PREFIX").is_some() {
            return None;
        }
        let mut prefixes = Vec::new();
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            if let Some(prefix) = arg.strip_prefix("-B") {
                let prefix = if prefix.is_empty() {
                    args.next()?
                } else {
                    prefix
                };
                let dir = env.resolve(Path::new(prefix))?;
                if !dir.is_dir() {
                    return None;
                }
                prefixes.push(dir);
            }
        }
        if let Some(paths) = env.var_os("COMPILER_PATH") {
            prefixes.extend(std::env::split_paths(&paths));
        }
        if !prefixes.is_empty() {
            let mut search = env.clone();
            prefixes.extend(env.var_os("PATH").iter().flat_map(std::env::split_paths));
            search.set("PATH", std::env::join_paths(prefixes).ok()?);
            return search.resolve_program(path);
        }
    }
    env.resolve_program(path)
        .filter(|p| kache_shims::is_executable_file(p))
}

pub(super) fn commands(stderr: &str, req: &ProbeRequest<'_>, env: &InvocationEnv) -> Vec<Tool> {
    // GCC prints its expanded program search path after the commands.
    let search = stderr
        .lines()
        .find_map(|line| line.strip_prefix("COMPILER_PATH="));
    super::resolve::programs(stderr)
        .map(|program| {
            let mut tool = Tool {
                program,
                path: None,
                search: search.map(str::to_owned),
            };
            tool.path = tool.resolve(req, env);
            tool
        })
        .collect()
}

impl Tool {
    fn resolve(&self, req: &ProbeRequest<'_>, env: &InvocationEnv) -> Option<PathBuf> {
        if let Some(search) = &self.search
            && Path::new(&self.program).components().count() == 1
        {
            let mut expanded = env.clone();
            let delimiter = if cfg!(windows) { ';' } else { ':' };
            expanded.set(
                "COMPILER_PATH",
                search.strip_suffix(delimiter).unwrap_or(search),
            );
            return resolve(&self.program, &[], &expanded);
        }
        resolve(&self.program, req.args, env)
    }

    pub(super) fn current(&self, req: &ProbeRequest<'_>, env: &InvocationEnv) -> bool {
        self.path.is_some() && self.path == self.resolve(req, env)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn bare_tool_follows_search_order_and_disappearance() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let mut env = InvocationEnv::from_parts(
            [("PATH", "path"), ("COMPILER_PATH", "compiler")],
            Some(dir.to_owned()),
            None,
            dir.to_owned(),
        );
        for folder in ["path", "compiler", "bin"] {
            std::fs::create_dir(dir.join(folder)).unwrap();
            kache_fs::testutil::write_executable(&dir.join(folder).join("as"), "#!/bin/sh\n");
        }
        let args = ["-B".into(), "bin".into()];
        let req = ProbeRequest {
            compiler: "gcc",
            args: &args,
            key_args: &[],
            per_tu_paths: &[],
            windows_aware: true,
        };
        let tool = commands(" as -o x.o x.s", &req, &env).pop().unwrap();
        assert!(tool.current(&req, &env));
        let printed = commands(" as -o x.o x.s\nCOMPILER_PATH=compiler:", &req, &env);
        assert_eq!(printed[0].path, Some(dir.join("compiler/as")));
        assert_eq!(tool.path, Some(dir.join("bin/as")));
        assert_eq!(resolve("as", &["-Bbin".into()], &env), tool.path);
        std::fs::remove_file(dir.join("bin/as")).unwrap();
        assert!(!tool.current(&req, &env));
        assert_eq!(resolve("as", &args, &env), Some(dir.join("compiler/as")));
        std::fs::remove_file(dir.join("compiler/as")).unwrap();
        assert_eq!(resolve("as", &args, &env), Some(dir.join("path/as")));
        env.set("GCC_EXEC_PREFIX", "unknown");
        assert_eq!(resolve("as", &args, &env), None);
        assert_eq!(
            resolve("./path/as", &args, &env)
                .unwrap()
                .canonicalize()
                .unwrap(),
            dir.join("path/as").canonicalize().unwrap()
        );
    }
}
