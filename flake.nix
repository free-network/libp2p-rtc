{
  description = "libp2p-rtc: a WebRTC-like peer link on rust-libp2p";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAll (pkgs: rec {
        # With the Tor fallback transport and onion-only mode (Arti, bundled SQLite).
        tor = default.overrideAttrs (old: {
          pname = "libp2p-rtc-tor";
          buildFeatures = [ "tor" ];
          checkFeatures = [ "tor" ];
        });
        default = pkgs.rustPlatform.buildRustPackage {
          pname = "libp2p-rtc";
          version = "0.1.0";
          src = pkgs.lib.fileset.toSource {
            root = ./.;
            fileset = pkgs.lib.fileset.unions [
              ./Cargo.toml
              ./Cargo.lock
              ./src
              ./tests
            ];
          };
          cargoLock.lockFile = ./Cargo.lock;
          # nixpkgs sets AWS_LC_SYS_USE_SYSTEM=1; rustls (QUIC) links this instead of a vendored build.
          nativeBuildInputs = [ pkgs.pkg-config ];
          buildInputs = [ pkgs.aws-lc ];
          meta.mainProgram = "rtc-demo";
        };
      });

      checks = forAll (pkgs: {
        vm = import ./nix/vm-test.nix {
          inherit pkgs;
          package = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
        };
      });

      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          inputsFrom = [ self.packages.${pkgs.stdenv.hostPlatform.system}.default ];
          packages = [
            pkgs.clippy
            pkgs.rustfmt
          ];
        };
      });
    };
}
