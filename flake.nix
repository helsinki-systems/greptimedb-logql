{
  inputs = {
    flake-utils.url = "github:numtide/flake-utils";
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable-small";
  };

  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
      ...
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        pkgs = import nixpkgs { inherit system; };
        inherit (pkgs) rustPackages;
      in
      {
        packages.default = pkgs.callPackage ./nix/package.nix { };

        checks.default = self.packages.${system}.default;

        devShells.default = pkgs.mkShell {
          nativeBuildInputs = with pkgs; [
            rustPackages.rustc
            rustPackages.cargo
            rustPackages.clippy
            rustPackages.rustfmt
            llvmPackages.clang
            llvmPackages.lld
            cargo-deny
            cargo-machete
            cargo-nextest
            # scripts/with-greptime runs the integration tests against a throwaway instance
            greptimedb
            curl
          ];

          RUST_SRC_PATH = "${rustPackages.rustPlatform.rustLibSrc}";
        };
      }
    )
    // {
      nixosModules.default = import ./nix/module.nix self;
    };
}
