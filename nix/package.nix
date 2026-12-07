{
  lib,
  rustPlatform,
  pkg-config,
  aws-lc,
  cacert,
  # Exports traces via OTLP (`--otel-endpoint`)
  withOtel ? false,
}:
let
  cargo = lib.importTOML ../Cargo.toml;
in
rustPlatform.buildRustPackage {
  pname = cargo.package.name;
  inherit (cargo.package) version;

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../clippy.toml
      ../src
      ../tests
      # tests/engine.rs runs the queries listed there
      ../docs/grafana-loki-api.md
    ];
  };
  cargoLock.lockFile = ../Cargo.lock;

  # rustls' crypto provider; nixpkgs links aws-lc-sys against the system library
  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ aws-lc ];
  # The HTTP client loads the system CA certificates, which the build sandbox lacks
  nativeCheckInputs = [ cacert ];

  buildFeatures = lib.optional withOtel "otel";

  meta = {
    inherit (cargo.package) description;
    license = lib.licenses.asl20;
    mainProgram = "greptime-logql";
    platforms = lib.platforms.unix;
  };
}
