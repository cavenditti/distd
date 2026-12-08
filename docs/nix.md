# Nix packaging

The distd flake owns the client/server packages and NixOS service. The separate
distd-snix flake owns the Snix integration and boot experiments.

## Build and run

Enable Nix's `nix-command` and `flakes` experimental features. From this checkout:

```sh
nix build .#distd
nix build .#distd-client --out-link result-client
nix build .#distd-server --out-link result-server
nix develop
```

The combined output links both binaries. The client and server outputs contain
only their respective executable; neither depends on the test-fixture output.
No sibling distd-snix checkout is needed. `Cargo.lock` supplies the dependency
checksums, and `flake.lock` pins the complete Nixpkgs toolchain and native
dependencies, including `protoc`. Builds do not invoke rustup or fetch Cargo
dependencies from the network during compilation.

The Nix compiler is Rust 1.98.1 from the pinned Nixpkgs snapshot, satisfying the
workspace's Rust 1.96 minimum. Non-Nix development remains pinned to 1.96.0 by
`rust-toolchain.toml`. Package outputs are defined for aarch64 Linux, x86_64 Linux
and aarch64 macOS; NixOS service checks are Linux-only. Intel macOS is not
supported by this Nixpkgs pin. Cross-compilation is not claimed.

The client retains its existing interface and reads `ClientSettings.toml` or
`ClientSettings.json` from its working directory. Prepare a private directory
with a configuration based on the repository example, fill in the server's
certificate pin, enrollment token and publisher key, and run the installed
binary there:

```sh
/path/to/result-client/bin/distd_client get artifact-id local/path
```

`nix run /path/to/distd#client -- get artifact-id local/path` is equivalent.
Keep the configuration outside the Nix store because it contains a token. Use
`INFO` logging for normal operation. The server app is `nix run .#server` and
uses the same environment variables as the ordinary Cargo-built executable.

## NixOS

Add this flake as an input to your system flake, import
`inputs.distd.nixosModules.distd`, then configure:

```nix
{
  services.distd = {
    enable = true;
    publisherPublicKeys = [ "<64 lowercase hexadecimal characters>" ];
    enrollmentTokenFile = "/run/secrets/distd-enrollment";
    publishTokenFile = "/run/secrets/distd-publish";
    adminTokenFile = "/run/secrets/distd-admin";
    storage = "store";
    openFirewall = true;
  };
}
```

While developing with this unpublished checkout, an input such as
`distd.url = "path:/absolute/path/to/distd"` works locally. After publishing,
pin the Git revision containing the packaging and keep the consumer's lockfile.
The module's package is built using the consumer's `pkgs`. To use the exact
compiler and dependencies from distd's own lock instead, set:

```nix
services.distd.package = inputs.distd.packages.${pkgs.stdenv.hostPlatform.system}.distd-server;
```

Provision three nonempty token files before the service starts, owned by root
with mode `0600`. Values are raw tokens, optionally followed by a newline.
Use quoted absolute filesystem paths, never Nix path literals,
`builtins.readFile` or `builtins.toFile` for credentials. Systemd loads private
copies with `LoadCredential`; the wrapper supplies the existing server
environment variables. The module rejects credential paths under `/nix/store`.
Missing credentials prevent startup.

State lives under `/var/lib/distd`, mode `0700`, with TLS identity and durable
metadata in `state`, filesystem content in `content`, and persistent cache/redb
data in `cache`. `DynamicUser` and `StateDirectory` preserve access over restarts
and system upgrades. Back up this whole directory. Do not change `storage`
between `fs` and `redb` for existing state without an explicit migration.
Clients re-enroll after a server restart using the configured token, retaining
their saved UUID, TLS pin, rollback watermarks and verified cache.

QUIC listens on UDP 50051 (currently fixed by the executable). The optional
firewall rule opens only that port. HTTP administration binds to
`127.0.0.1:3000`; `httpPort` changes its port without exposing it remotely.
Read the certificate fingerprint from `journalctl -u distd` and configure
clients with that pin. Retain publisher keys needed by signed historical
releases. The module intentionally provides no unsigned-publication mode.

## Validation

```sh
nix flake check --all-systems --no-build
nix build .#checks.aarch64-linux.packaged-transfer --print-build-logs
nix build .#checks.aarch64-linux.nixos-service --print-build-logs
```

Use `x86_64-linux` on x86 Linux. `nix flake check` runs the checks for the host
system. Package builds run the core/client/server library and binary Rust
tests. The installed-binary check publishes a signed multi-chunk file, fetches
it through authenticated QUIC, compares all bytes, rejects wrong enrollment
tokens, certificate pins and publisher keys, and repeats after server restart
with both filesystem and redb storage.
The NixOS check exercises runtime credentials, service isolation, loopback HTTP,
persisted TLS identity and content, and missing-credential startup failure.
It permits software emulation when KVM is unavailable.

The fixed signing key and tokens in the tests are public disposable fixtures.
The fixture helper is in a separate Nix output and is not part of either
installed application package. Linux CI is configured to run these checks on
both architectures.

### Local validation — 2026-11-02

The complete `nix flake check` passed on aarch64 Linux in the existing
Colima lab, using Nix 2.35.4 and the pinned Nixpkgs compiler:

- 427 core/client/server Rust tests passed; 17 existing manual tests ignored.
- Installed-binary signed transfers passed with filesystem and redb storage,
  including invalid trust rejection, server restart, client re-enrollment,
  warm-cache reuse and a fresh download of persisted content.
- The NixOS service test passed under QEMU TCG without KVM: private state,
  runtime credentials, HTTP/QUIC listeners, restart persistence, missing-token
  startup failure and recovery.
- Client/server output closures contain neither the other executable nor the
  public test-fixture helper.
- All declared systems passed flake evaluation. x86_64 Linux and aarch64 macOS
  packages were not built locally; the new GitHub CI jobs have not run yet.
- The two focused restart regression tests passed with Rust 1.96 on macOS.
  Linux server Clippy passed. The sibling distd-snix QUIC suite passed 10 tests;
  its separate real-Nix-closure test remained ignored in that suite.

The restart check caught and fixed a mismatch between server re-enrollment and
the client's durable identity policy. An unknown saved UUID can now be restored
only after enrollment-token validation, within the existing registry limit.
Malformed/nil UUIDs are rejected; client pin and rollback rules are unchanged.

This packaging does not package distd-snix as a daemon, replace its sibling
Cargo dependencies, or add lazy fetching, generation management or an initrd.
Those remain separate integration work after this packaging baseline.
