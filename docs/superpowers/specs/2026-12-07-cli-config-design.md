# Command-line configuration (clap + figment)

## Intent

Mucket is a development tool for local development and testing. Configuration values,
the root keys included, are treated as open: no redaction or secret handling is needed
for them.

Every Mucket setting can be given as a command-line flag. The case it serves: a platform
where overriding the container's entrypoint or command is the only or best way to
configure it (`docker run mucket:tag --api-addr 0.0.0.0:9100 ...`, a CI service container,
a chart that exposes `args` but not `env`). Mucket is not deployed anywhere yet, so the
configuration code, structs and names may be rewritten freely.

## Goals

- Each of the 17 settings, and the config file path, has a long flag.
- Precedence, highest first: **flag > environment variable > config file > built-in
  default** (decided by the user).
- One configuration system: clap parses flags, figment merges the layers. Validation,
  source tracking and error messages live in one place.
- `mucket healthcheck` works in the image when the API address was set by a flag.

## Non-goals

- MinIO argument compatibility (`server /data --console-address :9001`).
- Config reload, nested config sections, short flags.
- Changes to the bootstrap file format.
- The `bench` crate's own CLI.

## Anti-goals

- Two parallel config paths (for example clap's `env` feature beside figment's env
  provider) that can disagree.
- Settings baked into the image's `CMD`: a flag outranks env, so a baked flag would
  silently defeat `docker run -e`. Image defaults stay in `/etc/mucket/mucket.toml`.

## Approaches

| | Approach | Trade-off |
|---|---|---|
| A | Hand-written flag parser generated from the existing settings table | No new dependency; usage text, errors and `--help` written by hand |
| **B (chosen)** | **clap for flags, figment for layering**, configuration rewritten around them | Two dependencies; standard help and errors; source metadata from figment |
| C | clap alone with its `env` feature, file read separately | Env handled by clap and the file by custom code: two systems |

The user chose B.

## Design

### Names

| Layer | Spelling | Example |
|---|---|---|
| Flag | `--<key with dashes>` | `--api-addr 0.0.0.0:9100`, `--api-addr=0.0.0.0:9100` |
| Environment | `MUCKET_<KEY in upper case>` | `MUCKET_API_ADDR` |
| File | `<key>` (flat TOML table) | `api_addr = "0.0.0.0:9100"` |

The keys are today's 17: `root_access_key`, `root_secret_key`, `data_dir`, `region`,
`domain`, `api_addr`, `website_addr`, `website_domain`, `fsync`, `log_format`,
`socket_buffer`, `account_id`, `trust_forwarded_proto`, `default_public_access_block`,
`log_s3s_debug`, `bootstrap`, `max_connections`. The file path is `--config <path>` /
`MUCKET_CONFIG`, default `/etc/mucket/mucket.toml` when that file exists. Keeping the
names means scripts, tests, the README table and Kamino's manifests keep working.

### Layering

- clap parses into a struct whose every field is `Option<T>` with no clap default and no
  clap `env`. An absent flag contributes nothing, so it never shadows env or file.
- figment merges: defaults, then the TOML file, then `MUCKET_*` env, then the flags.
- An empty environment variable or empty flag value (`--domain=`) counts as unset, so a
  chart that renders `--domain={{ .Values.domain }}` with no value falls through to env,
  file or default. *(Builder's call.)*
- A repeated flag takes its last value (`args_override_self`), so a platform can put
  default arguments first and let users append overrides. *(Builder's call.)*
- `MUCKET_CONFIG` and `RUST_LOG` are not settings and are not merged as keys.
- An unknown key in the file is an error (as today). Unknown `MUCKET_*` variables are
  ignored. An unknown flag is a clap usage error.

### Values

- Booleans (`fsync`, `trust_forwarded_proto`, `default_public_access_block`,
  `log_s3s_debug`) take an explicit value in every layer, so a flag can turn off what env
  turned on: `--fsync false`. Accepted everywhere: `true`/`false`, `on`/`off`, `1`/`0`,
  plus TOML booleans and the integers `0`/`1` in the file. *(Builder's call recorded
  here: one lenient set instead of today's per-setting `on|off` vs `0|1`.)*
- Every other value keeps today's validation rules and accepted forms (region, socket
  addresses, website domain without port, 12-digit account id as a string, socket buffer
  0 or 65536 to 2147483647, `max_connections` `auto` or 1 to 65536, non-empty paths and
  keys), including the check that `api_addr` and `website_addr` differ.
- An invalid value in any layer is a startup error even when a higher layer overrides it
  (today's rule for the file, extended to env). Errors name the setting in the spelling of
  the layer it came from (`--api-addr`, `MUCKET_API_ADDR`, or `api_addr` in `<file>`) and
  the expected form. A missing root key names all three spellings.
- Exit codes stay: 2 for invalid configuration (clap usage errors included), 1 for a
  startup failure.

### Output

- `--help` lists every flag with its env variable, file key and default.
- `--version` prints the crate version.
- The startup `configuration loaded` line records, per setting, its value and whether it
  came from `flag`, `env`, `file` or `default`. When a flag overrides a different env
  value it also logs a warning naming the setting and both values.

### Healthcheck

- `mucket healthcheck` takes the same flags but resolves only `api_addr`. It does not need
  the root keys and does not validate other settings: its job is to probe, and Docker runs
  it without the server's arguments, so keys given as flags would be invisible to it.
- Docker runs `HEALTHCHECK` as a separate process that sees the container's env but not
  the server's arguments. To follow an address set by flag, `healthcheck` finds the
  running server: a process other than itself whose `/proc/<pid>/exe` is the same binary,
  and parses that process's arguments (`/proc/<pid>/cmdline`) with the same clap
  definition. This needs no writable path (works with `--read-only` and
  `readOnlyRootFilesystem`) and works when PID 1 is an init such as `docker run --init`.
  When no such process is found, or several are, it falls back to the layers below.
- `healthcheck` order for the address: its own `--api-addr` flag, then the server's
  `--api-addr` flag found as above, then env, file, default. The config file for that
  lookup is healthcheck's own `--config` when given, else the server's when found. Unspecified-address handling
  (probe loopback for `0.0.0.0` / `::`) is unchanged. *(Builder's call recorded here; it
  replaces an earlier draft that had the server write `/run/mucket/api_addr`, which fails
  on a read-only root filesystem.)*
- Kubernetes ignores the image's `HEALTHCHECK`; manifests use their own probes
  (`httpGet` on `/-/health`, as Kamino does), so none of this applies there.

### Image

- `ENTRYPOINT ["/usr/local/bin/mucket"]`, no `CMD`; `docker run image --flag ...` appends
  flags. `HEALTHCHECK` stays `mucket healthcheck` without arguments.

### Docs and tests

- README settings table gains a Flag column; the precedence paragraph and
  `docker/mucket.toml` header describe the four layers.
- Tests: a precedence matrix (each layer beats the ones below it, per value type),
  error attribution per layer, empty env and empty flag as unset, repeated flag, boolean
  forms, `healthcheck` with flags and with the
  address taken from a running server's arguments, and an image test where `CMD` sets
  `--api-addr` to a non-default port and both root keys as flags (no env), run with
  `--read-only`, and the container still turns healthy.

## Left to the builder

Module layout, the figment profile and provider wiring, how per-layer validation is
done (for example extracting each layer into an all-`Option` struct before merging), and
how the existing tests are migrated.
