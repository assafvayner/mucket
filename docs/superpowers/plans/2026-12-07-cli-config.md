# Command-line Configuration Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every Mucket setting can be given as a long flag, with precedence flag > env > file > default, using clap and figment.

**Architecture:** A clap `Cli` (in `crates/mucket/src/cli.rs`) parses every setting as an optional raw string. `Config::load` (rewritten `crates/mucket/src/config.rs`) builds four figment providers (defaults, file, env, flags), validates each layer with one shared set of validators, merges them, and records where each value came from. `mucket healthcheck` resolves only `api_addr`, and finds a running server's flags through `/proc`.

**Tech Stack:** Rust 2024 workspace, clap 4 (derive; already in Cargo.lock at 4.6.9 through `bench`), figment 0.10, toml 0.8, tracing.

**Spec:** `docs/superpowers/specs/2026-12-07-cli-config-design.md`

## Global Constraints

- Precedence, highest first: flag > environment variable > config file > built-in default.
- Names: flag `--<key with dashes>`, env `MUCKET_<KEY>`, file key `<key>`; the 17 keys are unchanged (`root_access_key`, `root_secret_key`, `data_dir`, `region`, `domain`, `api_addr`, `website_addr`, `website_domain`, `fsync`, `log_format`, `socket_buffer`, `account_id`, `trust_forwarded_proto`, `default_public_access_block`, `log_s3s_debug`, `bootstrap`, `max_connections`). Config path: `--config` / `MUCKET_CONFIG`, else `/etc/mucket/mucket.toml` if it exists.
- clap's `env` feature is not used by `mucket`; figment is the only place layers merge.
- Empty env value and empty flag value (`--domain=`) are unset.
- A repeated flag takes its last value (`args_override_self = true`).
- Booleans accept `true`/`false`, `on`/`off`, `1`/`0` in every layer, plus TOML booleans and integers `0`/`1` in the file; flags always take a value (`--fsync false`).
- All other value rules, defaults and the `api_addr != website_addr` check are unchanged from today's `config.rs`.
- An invalid value in any layer is a startup error even when a higher layer overrides it. Errors name the setting as that layer spells it: `--api-addr`, `MUCKET_API_ADDR`, or `api_addr` in `<file path>`.
- Exit codes: 0 for `--help`/`--version`; 2 for invalid configuration and clap usage errors; 1 for startup failures.
- Configuration values are open: no redaction anywhere (the `Debug` redaction and its test go).
- Image: `ENTRYPOINT ["/usr/local/bin/mucket"]`, no `CMD`; defaults stay in `docker/mucket.toml`.
- Repo rules: no comments restating code, imports at top of file, `cargo clippy --workspace --all-targets --locked -- -D warnings` and `cargo test --workspace --locked` pass; `Cargo.lock` changes are committed.

## Review Focus

1. `docker run image --api-addr 0.0.0.0:9100` with no subcommand serves; `mucket healthcheck --api-addr X` and `mucket --api-addr X healthcheck` both work (flags are `global`). Tests in Task 2.
2. A value that starts with `-` (`--root-secret-key -abc`, `--root-secret-key=-abc`) is taken as the value, not a flag (`allow_hyphen_values`). Test in Task 1.
3. `--domain=` with `MUCKET_DOMAIN` set uses the env value; with neither, domain is unset. Test in Task 1.
4. A server started with a relative `--config conf/m.toml` from another working directory: healthcheck resolves that path against the server's `/proc/<pid>/cwd`. Test in Task 3.
5. IPv6 addresses as flags (`--api-addr [::]:9000`) parse and the healthcheck probes `[::1]`. Test in Task 2.

---

### Task 1: clap definition and layered `Config::load`

**Files:**
- Create: `crates/mucket/src/cli.rs`
- Rewrite: `crates/mucket/src/config.rs` (keep its value validators: `region`, `domain`, `website_domain`, `account_id`, `socket_buffer`, `max_connections`, and the constants at the top)
- Modify: `crates/mucket/src/lib.rs` (export `cli`), `crates/mucket/Cargo.toml` (add `clap = { version = "4", features = ["derive"] }`, `figment = "0.10"`), `Cargo.lock`
- Test: unit tests in `config.rs` (migrate today's 30 tests; drop `secret_never_appears_in_debug_or_the_source_report`)

**Interfaces:**
- Produces, in `cli.rs`:
  - `#[derive(Parser)] #[command(name = "mucket", version, args_override_self = true)] pub struct Cli { #[command(subcommand)] pub command: Option<Command>, #[command(flatten)] pub settings: SettingArgs }`
  - `#[derive(Subcommand)] pub enum Command { Healthcheck }`
  - `#[derive(Args, Clone, Debug, Default)] pub struct SettingArgs { pub config: Option<PathBuf>, pub root_access_key: Option<String>, …one Option<String> per key… }`; every arg `long`, `global = true`, `allow_hyphen_values = true`; each arg's help names its env variable, file key and default.
- Produces, in `config.rs`:
  - `pub enum Source { Flag, Env, File, Default }` with `as_str()` → `"flag" | "env" | "file" | "default"`.
  - `pub struct Config` — same fields and types as today, `#[derive(Clone, Debug)]`.
  - `pub struct Loaded { pub config: Config, pub file: Option<PathBuf>, pub sources: Vec<(&'static str, Source)>, pub overrides: Vec<Override> }` and `impl Loaded { pub fn log(&self) }` — one `configuration loaded` info line with each setting's value and source, then one warn line per override.
  - `pub struct Override { pub key: &'static str, pub flag: String, pub env: String }` — a flag that replaced a different non-empty env value.
  - `impl Config { pub fn load(args: &SettingArgs, env: impl Fn(&str) -> Option<String>, read_file: impl Fn(&Path) -> io::Result<String>, default_path_exists: impl Fn(&Path) -> bool) -> Result<Loaded, ConfigError> }` — env access stays injected so tests never touch the process environment.
  - `pub fn resolve_api_addr(args: &SettingArgs, env: …, read_file: …, default_path_exists: …) -> Result<SocketAddr, ConfigError>` — same layers, reads and validates only `api_addr`; never requires root keys.
  - `pub enum ConfigError` with at least `Missing { key }` (message names all three spellings), `Invalid { setting: String, value: String, expected: &'static str }` (`setting` already in the layer's spelling), `ReadFile`, `Parse` (file path and line), `UnknownKey { path, key }`, `SameAddress`.

- [ ] **Step 1: Write the failing tests** in `config.rs` `mod tests`, using a helper `load(flags: &[(&str, &str)], env: &[(&str, &str)], file: Option<&str>)`:
  - `flag_beats_env_beats_file_beats_default`: for `region`, `api_addr`, `fsync`, `socket_buffer`, `max_connections`, each layer set alone gives that layer's value and `Source`; with all three set, the flag wins.
  - `empty_flag_and_empty_env_are_unset`: `--domain=` with `MUCKET_DOMAIN=a.example` → `Some("a.example")`, source `Env`; both empty → `None`, `Default`.
  - `boolean_forms`: each of `true on 1` → `true`, `false off 0` → `false` for all four booleans from flag and env; TOML `true` and `1` from the file; `yes` is `Invalid`.
  - `invalid_value_in_any_layer_is_an_error_naming_it`: bad `api_addr` as flag → message contains `--api-addr`; as env, overridden by a good flag → still an error containing `MUCKET_API_ADDR`; in the file, overridden by env → error containing `api_addr` and the file path.
  - `missing_root_key_names_all_three_spellings`: message contains `--root-access-key`, `MUCKET_ROOT_ACCESS_KEY` and `root_access_key`.
  - `flag_overriding_a_different_env_value_is_reported`: flag `us-west-2`, env `eu-west-1` → one `Override { key: "region", … }`; equal values → none.
  - `hyphen_leading_values`: `Cli::try_parse_from(["mucket", "--root-secret-key", "-abc"])` and `"--root-secret-key=-abc"` both give `Some("-abc")`.
  - `repeated_flag_last_wins`: `--region a-1 --region b-2` → `b-2`.
  - `resolve_api_addr_needs_no_root_keys`: no keys anywhere, `MUCKET_API_ADDR=127.0.0.1:9100` → `Ok(127.0.0.1:9100)`; a bad `region` in env does not fail it.
  - Migrated: every behavior the existing tests cover (defaults, explicit vs default config path, unknown key, malformed file with line, per-setting value rules, `SameAddress`, shipped `docker/mucket.toml` parses).

- [ ] **Step 2: Run them and see them fail to compile**

Run: `cargo test -p mucket --lib config`
Expected: compile errors for `SettingArgs`, `Source::Flag`, `resolve_api_addr`.

- [ ] **Step 3: Implement `cli.rs` and the new `config.rs`.** figment merges four providers in order (defaults, file, env, flags); build the env and flag providers from the known keys through the injected `env` function and `SettingArgs` (drop empty values), tag each with its layer so `Figment::find_metadata` gives the `Source`. Validate each layer's raw values with the shared validators before merging so an overridden bad value still fails and the error carries that layer's spelling.

- [ ] **Step 4: Run the tests**

Run: `cargo test -p mucket --lib config && cargo clippy -p mucket --all-targets --locked -- -D warnings`
Expected: all pass, no warnings. (`main.rs` may still need Task 2 to compile against the new API; if so, make the minimal call-site change there to keep the crate building and leave the rest to Task 2.)

- [ ] **Step 5: Commit**

```bash
git add Cargo.lock crates/mucket/Cargo.toml crates/mucket/src/cli.rs crates/mucket/src/config.rs crates/mucket/src/lib.rs crates/mucket/src/main.rs
git commit -m "Load configuration from flags, env, file and defaults with clap and figment"
```

### Task 2: `main.rs` on clap; healthcheck resolves only the address

**Files:**
- Modify: `crates/mucket/src/main.rs`
- Test: `crates/mucket/tests/cli.rs` (new), `crates/mucket/tests/healthcheck.rs`, `crates/mucket/tests/config_file.rs`, `crates/mucket/tests/logs.rs` (wherever the startup log line or the old usage message is asserted)

**Interfaces:**
- Consumes: `Cli`, `Command`, `SettingArgs`, `Config::load`, `resolve_api_addr`, `Loaded::log` from Task 1.
- Produces: `fn healthcheck_addr(args: &SettingArgs) -> Result<SocketAddr, ConfigError>` in `main.rs` — Task 3 extends it.

- [ ] **Step 1: Write the failing tests** (spawning the built binary, as `tests/healthcheck.rs` does today):
  - `cli.rs::flags_configure_a_server_without_env`: start with only flags (`--root-access-key k --root-secret-key s --data-dir <tmp> --api-addr 127.0.0.1:0`… use a free port helper, `--region eu-west-1`), no `MUCKET_*` env; an SDK client in `eu-west-1` lists buckets.
  - `cli.rs::flag_beats_env_end_to_end`: env `MUCKET_REGION=us-east-1`, flag `--region eu-west-1`; `GetBucketLocation` of a new bucket reports `eu-west-1`; stdout log has a warn line naming `region`.
  - `cli.rs::startup_log_reports_value_and_source`: the `configuration loaded` line contains `region` with `eu-west-1` and `flag`.
  - `cli.rs::help_and_version_exit_0`: `--help` lists `--api-addr` and `MUCKET_API_ADDR`; `--version` prints `mucket 0.1.0`.
  - `cli.rs::unknown_flag_exits_2`.
  - `healthcheck.rs`: replace `unknown_arguments_print_usage_and_exit_2` with clap's usage error (exit 2); add `healthcheck_takes_flags_before_or_after_the_subcommand`, `healthcheck_needs_no_root_keys` (no keys in any layer, server running → exit 0) and `healthcheck_probes_ipv6_loopback_for_unspecified_v6` (`--api-addr [::]:<port>` server; skip when the host has no IPv6 loopback).

- [ ] **Step 2: Run them and see them fail**

Run: `cargo test -p mucket --test cli --test healthcheck`
Expected: FAIL (flags rejected with exit 2 by the old parser).

- [ ] **Step 3: Implement.** `main` parses `Cli::parse()` (clap exits 0 for help/version and 2 for usage errors); no subcommand → serve with `Config::load(&cli.settings, std::env::var, …)` and `loaded.log()` after tracing starts; `Healthcheck` → `healthcheck_addr` then probe as today. Update existing tests and `logs.rs` assertions to the new log fields.

- [ ] **Step 4: Run the crate's tests**

Run: `cargo test -p mucket --locked && cargo clippy --workspace --all-targets --locked -- -D warnings`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add crates/mucket
git commit -m "Parse the command line with clap; healthcheck resolves only the API address"
```

### Task 3: healthcheck follows a running server's flags

**Files:**
- Create: `crates/mucket/src/server_args.rs`
- Modify: `crates/mucket/src/main.rs` (`healthcheck_addr`), `crates/mucket/src/lib.rs`
- Test: unit tests in `server_args.rs` against a fake `/proc` tree in a temp dir

**Interfaces:**
- Consumes: `Cli`, `SettingArgs` (Task 1); `healthcheck_addr` (Task 2).
- Produces: `pub fn server_settings(proc_root: &Path, self_pid: u32) -> Option<SettingArgs>` — scans `<proc_root>/<pid>/exe` for processes running the same binary as `<proc_root>/self/exe` (compare the link targets), skipping `self_pid` and processes whose parsed command is `Healthcheck`; with exactly one candidate, parses its NUL-separated `cmdline` with `Cli::try_parse_from` and returns its settings, a relative `config` joined onto `<proc_root>/<pid>/cwd`'s target; otherwise `None`.

- [ ] **Step 1: Write the failing tests** with a builder that creates `<tmp>/<pid>/{exe → bin, cmdline, cwd → dir}` and `<tmp>/self/exe → bin`:
  - `finds_the_one_server_and_its_api_addr`: one server with `--api-addr 0.0.0.0:9100` → `api_addr == Some("0.0.0.0:9100")`.
  - `skips_itself_and_other_healthchecks`.
  - `ignores_other_binaries`.
  - `two_servers_is_none`.
  - `relative_config_resolves_against_the_server_cwd`: `--config conf/m.toml`, cwd `/srv` → `/srv/conf/m.toml`.
  - `unparsable_cmdline_is_none`.

- [ ] **Step 2: Run them and see them fail**

Run: `cargo test -p mucket --lib server_args`
Expected: compile error, `server_settings` missing.

- [ ] **Step 3: Implement `server_settings`**, then make `healthcheck_addr` use, in order: its own `--api-addr`, the found server's `api_addr`, then `resolve_api_addr` with the found server's `config` when its own is unset. Unreadable `/proc` entries are skipped, not errors.

- [ ] **Step 4: Run the tests**

Run: `cargo test -p mucket --locked && cargo clippy --workspace --all-targets --locked -- -D warnings`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add crates/mucket
git commit -m "Healthcheck takes the API address from the running server's flags"
```

### Task 4: image, smoke test and docs

**Files:**
- Modify: `crates/mucket/tests/packaging.rs`, `scripts/docker-smoke.sh`, `docker/mucket.toml` (header comment), `README.md` (settings table, precedence paragraph, healthcheck paragraph, Docker section)
- Check: `Dockerfile` already has no `CMD`; leave it so.

- [ ] **Step 1: Write the failing checks**
  - `packaging.rs::dockerfile_shape`: also assert no instruction starts with `CMD `.
  - `docker-smoke.sh`: a new step that runs the image with `--read-only`, no `MUCKET_*` env, and command `--root-access-key k --root-secret-key s --api-addr 0.0.0.0:9100`, publishing 9100; waits (bounded, within the script's deadline) for `docker inspect` health `healthy`; lists buckets through 9100 with the smoke client; removes the container. Header comment gains this step.

- [ ] **Step 2: Run them**

Run: `cargo test -p mucket --test packaging && docker build -t mucket:dev . && scripts/docker-smoke.sh mucket:dev`
Expected: PASS once Tasks 1-3 are in (the packaging assertion passes already; the smoke step is the end-to-end check of the spec's image test).

- [ ] **Step 3: Update docs.** README table: add a Flag column; replace per-setting boolean wording with the shared boolean forms; precedence paragraph says flag > env > file > default, empty flag or env is unset, last repeated flag wins, invalid values in any layer fail; startup log shows values and sources; healthcheck paragraph covers flags and server discovery; Docker section shows `docker run mucket:tag --api-addr …`. `docker/mucket.toml` header lists the four layers and flag spelling.

- [ ] **Step 4: Full check**

Run: `cargo test --workspace --locked && cargo clippy --workspace --all-targets --locked -- -D warnings`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add README.md docker/mucket.toml scripts/docker-smoke.sh crates/mucket/tests/packaging.rs
git commit -m "Document command-line configuration and smoke-test flag-only images"
```
