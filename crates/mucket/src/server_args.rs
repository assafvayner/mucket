use std::ffi::OsString;
use std::fs;
use std::os::unix::ffi::OsStringExt as _;
use std::path::Path;

use clap::Parser as _;

use crate::cli::{Cli, Command, SettingArgs};

/// Settings from the command line of the one other running process of this binary that is not a
/// `healthcheck`, if there is exactly one and its settings can be resolved. Best effort: any
/// ambiguity or unreadable entry yields `None`.
pub fn server_settings(proc_root: &Path, self_pid: u32) -> Option<SettingArgs> {
    let own_exe = fs::read_link(proc_root.join("self/exe")).ok()?;
    let mut servers = fs::read_dir(proc_root)
        .ok()?
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
                .is_some_and(|pid| pid != self_pid)
        })
        .map(|entry| entry.path())
        .filter(|dir| fs::read_link(dir.join("exe")).is_ok_and(|exe| exe == own_exe))
        .filter_map(|dir| {
            parse_cli(&dir)
                .is_none_or(|cli| !is_healthcheck(&cli))
                .then_some(dir)
        });
    let dir = servers.next()?;
    if servers.next().is_some() {
        return None;
    }
    let mut settings = parse_cli(&dir)?.settings;
    settings.config = settings.config.filter(|path| !path.as_os_str().is_empty());
    if let Some(config) = &mut settings.config
        && config.is_relative()
    {
        *config = fs::read_link(dir.join("cwd")).ok()?.join(&*config);
    }
    Some(settings)
}

fn is_healthcheck(cli: &Cli) -> bool {
    matches!(cli.command, Some(Command::Healthcheck))
}

fn parse_cli(dir: &Path) -> Option<Cli> {
    let cmdline = fs::read(dir.join("cmdline")).ok()?;
    let args = cmdline
        .strip_suffix(&[0])
        .unwrap_or(&cmdline)
        .split(|&b| b == 0)
        .map(|arg| OsString::from_vec(arg.to_vec()));
    Cli::try_parse_from(args).ok()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::path::{Path, PathBuf};

    use tempfile::TempDir;

    use super::*;

    struct FakeProc {
        dir: TempDir,
    }

    impl FakeProc {
        fn new() -> Self {
            let dir = TempDir::new().unwrap();
            fs::create_dir(dir.path().join("self")).unwrap();
            symlink("/opt/mucket", dir.path().join("self/exe")).unwrap();
            Self { dir }
        }

        fn process(&self, pid: u32, exe: &str, cwd: &str, args: &[&str]) {
            let p = self.dir.path().join(pid.to_string());
            fs::create_dir(&p).unwrap();
            symlink(exe, p.join("exe")).unwrap();
            symlink(cwd, p.join("cwd")).unwrap();
            let mut cmdline = args.join("\0");
            cmdline.push('\0');
            fs::write(p.join("cmdline"), cmdline).unwrap();
        }

        fn find(&self, self_pid: u32) -> Option<SettingArgs> {
            server_settings(self.dir.path(), self_pid)
        }
    }

    #[test]
    fn finds_the_one_server_and_its_api_addr() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/",
            &["mucket", "--api-addr", "0.0.0.0:9100"],
        );
        let found = proc.find(99).unwrap();
        assert_eq!(found.api_addr.as_deref(), Some("0.0.0.0:9100"));
    }

    #[test]
    fn keeps_empty_arguments() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/",
            &["mucket", "--domain", "", "--api-addr", "0.0.0.0:9100"],
        );
        let found = proc.find(99).unwrap();
        assert_eq!(found.api_addr.as_deref(), Some("0.0.0.0:9100"));
    }

    #[test]
    fn skips_itself_and_other_healthchecks() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/",
            &["mucket", "--api-addr", "0.0.0.0:9100"],
        );
        proc.process(99, "/opt/mucket", "/", &["mucket", "healthcheck"]);
        proc.process(
            100,
            "/opt/mucket",
            "/",
            &["mucket", "healthcheck", "--api-addr", "1.2.3.4:1"],
        );
        let found = proc.find(99).unwrap();
        assert_eq!(found.api_addr.as_deref(), Some("0.0.0.0:9100"));
    }

    #[test]
    fn skips_own_pid_even_when_it_looks_like_a_server() {
        let proc = FakeProc::new();
        proc.process(
            99,
            "/opt/mucket",
            "/",
            &["mucket", "--api-addr", "1.2.3.4:1"],
        );
        assert!(proc.find(99).is_none());
    }

    #[test]
    fn ignores_other_binaries() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/usr/bin/other",
            "/",
            &["mucket", "--api-addr", "0.0.0.0:9100"],
        );
        assert!(proc.find(99).is_none());
    }

    #[test]
    fn two_servers_is_none() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/",
            &["mucket", "--api-addr", "0.0.0.0:9100"],
        );
        proc.process(
            8,
            "/opt/mucket",
            "/",
            &["mucket", "--api-addr", "0.0.0.0:9200"],
        );
        assert!(proc.find(99).is_none());
    }

    #[test]
    fn relative_config_resolves_against_the_server_cwd() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/srv",
            &["mucket", "--config", "conf/m.toml"],
        );
        let found = proc.find(99).unwrap();
        assert_eq!(found.config, Some(PathBuf::from("/srv/conf/m.toml")));
    }

    #[test]
    fn empty_config_is_unset_without_server_cwd() {
        let proc = FakeProc::new();
        proc.process(7, "/opt/mucket", "/srv", &["mucket", "--config="]);
        fs::remove_file(proc.dir.path().join("7/cwd")).unwrap();
        assert_eq!(proc.find(99).unwrap().config, None);
    }

    #[test]
    fn absolute_config_is_kept_without_server_cwd() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/srv",
            &["mucket", "--config", "/etc/m.toml"],
        );
        fs::remove_file(proc.dir.path().join("7/cwd")).unwrap();
        let found = proc.find(99).unwrap();
        assert_eq!(found.config, Some(PathBuf::from("/etc/m.toml")));
    }

    #[test]
    fn relative_config_equals_form_resolves_against_the_server_cwd() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/srv",
            &["mucket", "--config=conf/m.toml"],
        );
        let found = proc.find(99).unwrap();
        assert_eq!(found.config, Some(PathBuf::from("/srv/conf/m.toml")));
    }

    #[test]
    fn relative_config_with_unreadable_cwd_is_none() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/srv",
            &["mucket", "--config", "conf/m.toml"],
        );
        fs::remove_file(proc.dir.path().join("7/cwd")).unwrap();
        assert!(proc.find(99).is_none());
    }

    #[test]
    fn one_server_and_one_unparsable_process_is_none() {
        let proc = FakeProc::new();
        proc.process(
            7,
            "/opt/mucket",
            "/",
            &["mucket", "--api-addr", "0.0.0.0:9100"],
        );
        proc.process(8, "/opt/mucket", "/", &["mucket", "--no-such-flag"]);
        assert!(proc.find(99).is_none());
    }

    #[test]
    fn unparsable_cmdline_is_none() {
        let proc = FakeProc::new();
        proc.process(7, "/opt/mucket", "/", &["mucket", "--no-such-flag", "x"]);
        assert!(proc.find(99).is_none());
    }

    #[test]
    fn missing_proc_is_none() {
        assert!(server_settings(Path::new("/nonexistent-proc"), 1).is_none());
    }
}
