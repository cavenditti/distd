{ lib, rustPlatform, protobuf }:
rustPlatform.buildRustPackage {
  pname = "distd";
  version = (builtins.fromTOML (builtins.readFile ../Cargo.toml)).workspace.package.version;

  # Explicit sources keep local state, credentials and build caches out of Nix.
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      # Every Cargo workspace member must be listed, or Cargo cannot load the workspace.
      ../Cargo.toml ../Cargo.lock ../core ../client ../server ../bench
      ../store ../vendor/uxp-store
    ];
  };
  cargoLock.lockFile = ../Cargo.lock;
  nativeBuildInputs = [ protobuf ];
  env.PROTOC = "${protobuf}/bin/protoc";
  env.PROTOC_INCLUDE = "${protobuf}/include";
  cargoBuildFlags = [ "-p" "distd_client" "-p" "distd_server" "--bins" "--example" "nix_fixture" ];
  cargoTestFlags = [
    "-p" "distd_core" "-p" "distd_client" "-p" "distd_server"
    "-p" "distd_store" "-p" "uxp-store"
    "--lib" "--bins"
  ];
  preCheck = ''
    # Nix deliberately starts with a non-writable HOME. Some runtime tests
    # exercise the default persistent settings paths.
    export HOME="$TMPDIR/distd-test-home"
    mkdir -p "$HOME"
  '';

  outputs = [ "out" "client" "server" "testSupport" ];
  postInstall = ''
    mkdir -p "$client/bin" "$server/bin" "$testSupport/bin"
    mv "$out/bin/distd_client" "$client/bin/"
    mv "$out/bin/distd_server" "$server/bin/"
    ln -s "$client/bin/distd_client" "$out/bin/distd_client"
    ln -s "$server/bin/distd_server" "$out/bin/distd_server"
    install -m755 target/*/release/examples/nix_fixture "$testSupport/bin/distd-nix-fixture"
  '';
  meta = {
    description = "Authenticated single-origin artifact synchronization over QUIC";
    homepage = "https://github.com/cavenditti/distd";
    platforms = [ "aarch64-linux" "x86_64-linux" "aarch64-darwin" ];
  };
}
