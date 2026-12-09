{
  description = "libp2p-rtc: a WebRTC-like peer link on rust-libp2p";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  inputs.rust-overlay = {
    url = "github:oxalica/rust-overlay";
    inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
    }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAll (
        pkgs:
        let
          build =
            pname: features:
            pkgs.rustPlatform.buildRustPackage {
              inherit pname;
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
              # Features must go in here: buildRustPackage turns them into other attributes,
              # so overrideAttrs { buildFeatures = …; } has no effect.
              buildFeatures = features;
              checkFeatures = features;
              # nixpkgs sets AWS_LC_SYS_USE_SYSTEM=1; rustls (QUIC) links this instead of a vendored build.
              nativeBuildInputs = [ pkgs.pkg-config ];
              # Likewise for Arti in the tor build: zstd and xz (directory compression), sqlite (dir cache).
              buildInputs = [
                pkgs.aws-lc
                pkgs.zstd
                pkgs.xz
                pkgs.sqlite
              ];
              meta.mainProgram = "rtc-node";
            };
        in
        {
          default = build "libp2p-rtc" [ ];
          # With the Tor fallback transport and onion-only mode (Arti, bundled SQLite).
          tor = build "libp2p-rtc-tor" [ "tor" ];
          # Unpacked macOS SDK (a plain fetchurl, no darwin stdenv needed): SDKROOT for
          # cargo-zigbuild's Apple targets, which link -framework SystemConfiguration etc.
          macosx-sdk = (import nixpkgs { system = "aarch64-darwin"; }).apple-sdk_26.src;
        }
      );

      # services.libp2p-rtc-relay (nix/relay-module.nix), defaulting to this flake's package.
      nixosModules.relay =
        { lib, pkgs, ... }:
        {
          imports = [ ./nix/relay-module.nix ];
          services.libp2p-rtc-relay.package =
            lib.mkDefault
              self.packages.${pkgs.stdenv.hostPlatform.system}.default;
        };

      checks = forAll (pkgs: {
        vm = import ./nix/vm-test.nix {
          inherit pkgs;
          package = self.packages.${pkgs.stdenv.hostPlatform.system}.tor;
        };
      });

      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          inputsFrom = [ self.packages.${pkgs.stdenv.hostPlatform.system}.default ];
          packages = [
            pkgs.clippy
            pkgs.rustfmt
            # Procfile: `overmind start` runs rtc-node under cargo watch.
            pkgs.cargo-watch
            pkgs.overmind
            # examples/call's Playwright tests; @playwright/test there matches playwright-driver.
            pkgs.nodejs
          ];
          PLAYWRIGHT_BROWSERS_PATH = pkgs.playwright-driver.browsers;
          PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD = "1";
          PLAYWRIGHT_SKIP_VALIDATE_HOST_REQUIREMENTS = "true";
        };

        # Release cross-builds: `nix develop .#cross -c cargo zigbuild --target <triple>`
        # (see .github/workflows/build.yml).
        cross = pkgs.mkShell {
          packages = [
            ((rust-overlay.lib.mkRustBin { } pkgs).stable.latest.minimal.override {
              targets = [
                "x86_64-unknown-linux-gnu"
                "aarch64-unknown-linux-gnu"
                "aarch64-apple-darwin"
                "x86_64-pc-windows-gnu"
              ];
            })
            pkgs.cargo-zigbuild
          ];
          SDKROOT = self.packages.${pkgs.stdenv.hostPlatform.system}.macosx-sdk;
          # Build Arti's liblzma from source: for the native target lzma-sys would otherwise link
          # the CI runner's system liblzma, which needs a newer glibc than zig links against.
          LZMA_API_STATIC = "1";
          # Rust's std links -lsynchronization (WaitOnAddress) on windows-gnu; zig's mingw only has
          # the api-ms-win-core-synch-l1-2-0 apiset, so build that import library under the name.
          CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUSTFLAGS = "-L ${
            pkgs.runCommand "libsynchronization" { nativeBuildInputs = [ pkgs.zig ]; } ''
              export HOME=$TMPDIR
              mkdir $out
              printf 'LIBRARY api-ms-win-core-synch-l1-2-0.dll\nEXPORTS\nWaitOnAddress\nWakeByAddressAll\nWakeByAddressSingle\n' > synch.def
              zig dlltool -m i386:x86-64 -d synch.def -l $out/libsynchronization.a
            ''
          }";
          # if-watch declares a cdylib, for which rustc passes `-Wl,-exported_symbols_list -Wl,<file>`
          # as two arguments; zig then reads the next flag as the file. Rejoin them for zig.
          CARGO_TARGET_AARCH64_APPLE_DARWIN_LINKER = pkgs.writeShellScript "zigcc-aarch64-macos" ''
            args=()
            while [ $# -gt 0 ]; do
              if [ "$1" = -Wl,-exported_symbols_list ] && [[ "''${2-}" == -Wl,* ]]; then
                args+=("-Wl,-exported_symbols_list,''${2#-Wl,}"); shift 2
              else
                args+=("$1"); shift
              fi
            done
            exec cargo-zigbuild zig cc -- -g -fno-sanitize=all -target aarch64-macos-none "''${args[@]}"
          '';
        };
      });
    };
}
