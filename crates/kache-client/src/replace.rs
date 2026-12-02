//! Replace this process with a command, or run it and wait where a process
//! cannot replace itself.

use std::process::Command;

/// Run `command` in place of this process. On Unix the process becomes the
/// command, so this returns only the error that kept it from starting.
/// Elsewhere it waits for the command and returns its exit code.
pub fn exec_or_wait(command: &mut Command) -> std::io::Result<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        Err(command.exec())
    }
    #[cfg(not(unix))]
    {
        let status = command.status()?;
        Ok(status.code().unwrap_or(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;

    // Subprocess fixture. A failed `exec` leaves the signal settings of the
    // program it could not start, a default SIGPIPE among them, which would end
    // the whole test process at its next write to a closed pipe.
    #[test]
    #[ignore = "subprocess fixture for the exec that cannot start"]
    fn exec_fixture() {
        let error = exec_or_wait(&mut Command::new("/nonexistent/kache-probe")).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[test]
    fn a_program_that_cannot_start_is_an_error() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "replace::tests::exec_fixture",
                "--ignored",
                "--nocapture",
            ])
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(stdout.contains("1 passed"), "{stdout}");
    }
}
