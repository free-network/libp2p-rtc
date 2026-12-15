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
      # The nodetrust git dependency (Cargo.lock), fetched for both Rust builds.
      nodetrustHash = "sha256-XgY5NMeykCscYiOz+R2E3IMwmfvVyaDE8gkk6E43hbk=";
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
                  ./vendor
                  ./web/Cargo.toml
                  ./web/src
                  ./collector
                ];
              };
              cargoLock = {
                lockFile = ./Cargo.lock;
                outputHashes."nodetrust-0.2.0" = nodetrustHash;
              };
              # Features must go in here: buildRustPackage turns them into other attributes,
              # so overrideAttrs { buildFeatures = …; } has no effect.
              buildFeatures = features;
              checkFeatures = features;
              # rtc-node and the lag collector (collector/): the end-to-end test runs both.
              cargoBuildFlags = [
                "-p"
                "libp2p-rtc"
                "-p"
                "rtc-collector"
              ];
              # The tests' rtc-nodes run Tor; Arti refuses the sandbox's build dir as too open.
              ARTI_FS_DISABLE_PERMISSION_CHECKS = "yes";
              # nixpkgs sets AWS_LC_SYS_USE_SYSTEM=1; rustls (QUIC) links this instead of a vendored build.
              nativeBuildInputs = [ pkgs.pkg-config ];
              # Likewise for Arti: zstd and xz (directory compression), sqlite (dir cache).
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
          # Tor (Arti, bundled SQLite) is always part of it.
          default = build "libp2p-rtc" [ ];
          # @libp2p-rtc/web: the wasm node (wasm-bindgen) and its TypeScript API, ready to publish
          # or import (result/dist/index.js).
          web =
            let
              toolchain = (rust-overlay.lib.mkRustBin { } pkgs).stable.latest.minimal.override {
                targets = [ "wasm32-unknown-unknown" ];
              };
              rustPlatform = pkgs.makeRustPlatform {
                cargo = toolchain;
                rustc = toolchain;
              };
            in
            rustPlatform.buildRustPackage {
              pname = "libp2p-rtc-web";
              version = "0.1.0";
              src = pkgs.lib.fileset.toSource {
                root = ./.;
                fileset = pkgs.lib.fileset.unions [
                  ./Cargo.toml
                  ./Cargo.lock
                  ./src
                  ./tests
                  ./vendor
                  ./web/Cargo.toml
                  ./web/src
                  ./collector/Cargo.toml
                  ./collector/src
                  ./web/ts
                  ./web/package.json
                  ./web/tsconfig.json
                  ./web/README.md
                ];
              };
              cargoLock = {
                lockFile = ./Cargo.lock;
                outputHashes."nodetrust-0.2.0" = nodetrustHash;
              };
              # Pinned by web/Cargo.toml (libp2p-swarm pins wasm-bindgen).
              nativeBuildInputs = [
                pkgs.wasm-bindgen-cli_0_2_108
                pkgs.typescript
              ];
              # Release builds carry line tables for native crash reports; not worth their size here.
              CARGO_PROFILE_RELEASE_DEBUG = "false";
              buildPhase = ''
                cargo build --release --offline --target wasm32-unknown-unknown -p libp2p-rtc-web
                wasm-bindgen --target web --out-dir web/pkg target/wasm32-unknown-unknown/release/libp2p_rtc_web.wasm
                (cd web && tsc -p .)
              '';
              doCheck = false;
              installPhase = ''
                mkdir -p $out
                cp -r web/pkg web/dist web/package.json web/README.md $out/
              '';
            };
          # Unpacked macOS SDK (a plain fetchurl, no darwin stdenv needed): SDKROOT for
          # cargo-zigbuild's Apple targets, which link -framework SystemConfiguration etc.
          macosx-sdk = (import nixpkgs { system = "aarch64-darwin"; }).apple-sdk_26.src;
        }
        // pkgs.lib.optionalAttrs pkgs.stdenv.isLinux {
          # The contributor deck (docs/slides/design.md) as HTML + PDF, built offline by
          # docs/slides/build.sh: `nix build .#slides`.
          slides = pkgs.runCommand "libp2p-rtc-slides" {
            nativeBuildInputs = [ pkgs.marp-cli pkgs.mermaid-cli ];
            CHROME_PATH = "${pkgs.chromium}/bin/chromium";
            CHROME_NO_SANDBOX = "1";
            FONTCONFIG_FILE = pkgs.makeFontsConf { fontDirectories = [ pkgs.dejavu_fonts ]; };
          } ''
            export HOME=$TMPDIR
            cp -r ${./docs/slides} slides
            chmod -R u+w slides
            OUT_DIR=$out bash slides/build.sh
            rm -f $out/.puppeteer.json
          '';
        }
      );

      # services.libp2p-rtc-relay (nix/relay-module.nix): the self-updating nightly build by
      # default, or this flake's package with `package = libp2p-rtc.packages.<system>.default`.
      nixosModules.relay = ./nix/relay-module.nix;
      # services.rtc-collector (nix/collector-module.nix): the lag collector, from `package`.
      nixosModules.collector = ./nix/collector-module.nix;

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

        # The browser SDK: `nix develop .#web -c sh -c 'cd web/e2e && npm ci && npx playwright test'`.
        web = pkgs.mkShell {
          packages = [
            ((rust-overlay.lib.mkRustBin { } pkgs).stable.latest.minimal.override {
              targets = [ "wasm32-unknown-unknown" ];
            })
            pkgs.wasm-bindgen-cli_0_2_108
            pkgs.typescript
            pkgs.nodejs
            pkgs.python3
            # rtc-node, for the relay the browser tests use (as in the default package).
            pkgs.pkg-config
            pkgs.aws-lc
            pkgs.zstd
            pkgs.xz
            pkgs.sqlite
          ];
          PLAYWRIGHT_BROWSERS_PATH = pkgs.playwright-driver.browsers;
          PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD = "1";
          PLAYWRIGHT_SKIP_VALIDATE_HOST_REQUIREMENTS = "true";
        };

        # The contributor deck: `nix develop .#slides -c docs/slides/build.sh [--png]`.
        slides = pkgs.mkShell ({
          packages = [ pkgs.marp-cli pkgs.mermaid-cli ];
        } // pkgs.lib.optionalAttrs pkgs.stdenv.isLinux {
          # The browser Marp renders PDF/PNG with (mermaid-cli brings its own).
          CHROME_PATH = "${pkgs.chromium}/bin/chromium";
        });

        # Release cross-builds: `nix develop .#cross -c cargo zigbuild --target <triple>`
        # (see .github/workflows/build.yml).
        cross = pkgs.mkShell {
          packages = [
            ((rust-overlay.lib.mkRustBin { } pkgs).stable.latest.minimal.override {
              targets = [
                "x86_64-unknown-linux-musl"
                "aarch64-unknown-linux-musl"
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

        # Android builds of rtc-node (bionic, for the app in android/):
        # `nix develop .#android -c cargo ndk -t arm64-v8a -P 29 build --release --bin rtc-node`.
        android =
          let
            sdk = (import nixpkgs {
              inherit (pkgs.stdenv.hostPlatform) system;
              config = { allowUnfree = true; android_sdk.accept_license = true; };
            }).androidenv.composeAndroidPackages { includeNDK = true; };
          in
          pkgs.mkShell {
            packages = [
              ((rust-overlay.lib.mkRustBin { } pkgs).stable.latest.minimal.override {
                targets = [ "aarch64-linux-android" "x86_64-linux-android" ];
              })
              pkgs.cargo-ndk
              pkgs.cmake
              pkgs.perl
            ];
            ANDROID_NDK_HOME = "${sdk.ndk-bundle}/libexec/android-sdk/ndk-bundle";
            # As for `cross`: Arti's liblzma from source.
            LZMA_API_STATIC = "1";
          };
      });
    };
}
