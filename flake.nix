{
  description = "Paros - Paxos in Rust";

  inputs = {
    # Every input is fetched over git, not as a GitHub tarball (`github:`): the cloud
    # session proxy refuses GitHub tarballs, so `github:` inputs cannot lock there.
    nixpkgs.url = "git+https://github.com/NixOS/nixpkgs?ref=nixos-unstable&shallow=1";
    systems.url = "git+https://github.com/nix-systems/default?shallow=1";
    flake-utils = {
      url = "git+https://github.com/numtide/flake-utils?shallow=1";
      inputs.systems.follows = "systems";
    };
    rust-overlay = {
      url = "git+https://github.com/oxalica/rust-overlay?shallow=1";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    # Builds the dependencies of the programs apart, so that a change of paros
    # builds only paros again.
    crane.url = "git+https://github.com/ipetkov/crane?shallow=1";
  };

  outputs = { self, nixpkgs, systems, flake-utils, rust-overlay, crane }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs {
          inherit system overlays;
        };

        # Read rust toolchain version from rust-toolchain.toml
        toolchainFile = builtins.fromTOML (builtins.readFile ./rust-toolchain.toml);
        rustVersion = toolchainFile.toolchain.channel;
        rustComponents = toolchainFile.toolchain.components or [];
        rustTargets = toolchainFile.toolchain.targets or [];

        # Create rust toolchain with specified version, components, and targets
        rust-toolchain = pkgs.rust-bin.stable.${rustVersion}.default.override {
          extensions = rustComponents;
          targets = rustTargets;
        };

        # Specular (docs/specular.md): agents that model the code in TLA+, check the
        # model with TLC and reproduce its counterexamples. Built from its source over
        # git (never a GitHub tarball, #727 (flake inputs over git)). `specular setup`
        # downloads its TLC jars and builds its analyzer into ~/.specular at the first
        # run; it needs the JDK and Maven of the `specular` shell.
        specular = pkgs.python312Packages.buildPythonApplication {
          pname = "specular-cli";
          version = "1.7.1";
          pyproject = true;
          src = pkgs.fetchgit {
            url = "https://github.com/specular-org/Specular";
            rev = "5a2774ce6b343289d0a7381baddef561d1f316b1";
            hash = "sha256-M2SkfOivCmeDQR7U+XK2wbLSNcWnPX8Wrdrk8M/CdRg=";
          };
          build-system = [ pkgs.python312Packages.hatchling ];
          doCheck = false;
        };

        # The tools of a Specular run: Specular, Java 21 and Maven for its jars, git
        # and gh for its code analysis.
        specularTools = [ specular pkgs.jdk21 pkgs.maven pkgs.git pkgs.gh ];

        # parosd and parosctl, built by nix for the image. A document or a script
        # that changes builds nothing again.
        craneLib = (crane.mkLib pkgs).overrideToolchain (_: rust-toolchain);
        programsArgs = {
          pname = "parosd";
          version = "0.0.0";
          src = pkgs.lib.fileset.toSource {
            root = ./.;
            fileset = pkgs.lib.fileset.unions [ ./Cargo.toml ./Cargo.lock ./crates ];
          };
          strictDeps = true;
          doCheck = false;
          cargoExtraArgs = "--locked -p parosd -p parosctl --bins";
        };
        programs = craneLib.buildPackage (programsArgs // {
          cargoArtifacts = craneLib.buildDepsOnly programsArgs;
        });

        # One machine of the cell of compose.yaml: the two programs and a small
        # shell. It is a script that writes the image, for `docker load`.
        image = pkgs.dockerTools.streamLayeredImage {
          name = "paros";
          tag = "local";
          contents = [ programs pkgs.bashInteractive pkgs.busybox pkgs.dockerTools.fakeNss ];
          extraCommands = "mkdir -m 1777 tmp";
          config = {
            Entrypoint = [ "/bin/parosd" ];
            WorkingDir = "/";
          };
        };

      in
      {
        devShells.default = pkgs.mkShell {
          buildInputs = with pkgs; [
            # Rust toolchain from oxalica
            rust-toolchain

            # Build tools
            gcc

            # Development tools
            cargo-nextest
            cargo-edit
            # Mutation testing of paros-consensus (#356 (core mutants)).
            cargo-mutants

            # The site (website/site/, Astro, #810) needs only node and npm.
            # The site's wasm tool (crates/support/paros-wasm, #540: the paxos
            # bundle for the Paxos pages).
            # wasm-bindgen-cli's version MUST equal the `wasm-bindgen` crate pin
            # in crates/support/paros-wasm/Cargo.toml (a mismatch fails bindgen
            # with an opaque schema-version error); bump both together.
            wasm-bindgen-cli
            binaryen
            nodejs_22

            # The scripts of `scripts/`.
            python3
          ]
          # scripts/demo-cell.sh refuses io_uring to parosd with it.
          ++ lib.optional stdenv.hostPlatform.isLinux strace;

          shellHook = ''
            echo "🏛️  Paros development environment loaded"
            echo "Rust version: $(rustc --version)"
            echo "Cargo version: $(cargo --version)"

            # Set environment variables
            export RUST_BACKTRACE=1
            export RUST_LOG=debug

            # Inform about available tools
            echo "Available tools:"
            echo "  • rustc, cargo, rustfmt, clippy, rust-analyzer"
            echo "  • cargo-nextest for better test management"
            echo "  • Use 'cargo build' to build the project"
            echo "  • Use 'cargo test' to run tests"
            echo "  • Use 'cargo nextest run' for better test output with timeouts"
            echo "  • Use 'cargo fmt' to format code"
            echo "  • wasm-bindgen $(wasm-bindgen --version | cut -d' ' -f2), node $(node --version): scripts/build-wasm.sh builds the wasm tool"
            echo "  • website/site: npm ci && npm run build builds the site (Astro)"
          '';

          # Environment variables
          RUST_SRC_PATH = "${rust-toolchain}/lib/rustlib/src/rust/library";
        };

        # The browser smoke test of the site (website/site/tests/, #1362
        # (browser smoke test and link check)): node and the Chromium of
        # nixpkgs's Playwright. `@playwright/test` in website/site/package.json
        # MUST have the version of `playwright-driver` here; bump both together.
        devShells.site = pkgs.mkShell {
          buildInputs = [ pkgs.nodejs_22 ];
          PLAYWRIGHT_BROWSERS_PATH = "${pkgs.playwright-driver.browsers.override { withFirefox = false; withWebkit = false; withFfmpeg = false; }}";
          PLAYWRIGHT_SKIP_VALIDATE_HOST_REQUIREMENTS = "true";
          PLAYWRIGHT_DRIVER_VERSION = pkgs.playwright-driver.version;
        };

        # Specular, run on demand (docs/specular.md): `nix develop .#specular`
        # gives the `specular` command; `nix run .#specular -- [--byom] [options]`
        # runs scripts/specular.sh from the checkout it is started in.
        devShells.specular = pkgs.mkShell {
          buildInputs = specularTools;
        };

        # A cell of five parosd on this host (docs/demo.md): `nix run .#cell` builds
        # the programs of the checkout it is started in, and runs scripts/cell.sh.
        apps.cell = {
          type = "app";
          program = "${pkgs.writeShellApplication {
            name = "paros-cell";
            runtimeInputs = [ rust-toolchain pkgs.gcc pkgs.git ];
            text = ''
              root=$(git rev-parse --show-toplevel)
              export IN_NIX_SHELL=''${IN_NIX_SHELL:-impure}
              exec "$root/scripts/cell.sh" "$@"
            '';
          }}/bin/paros-cell";
        };

        # The cell of compose.yaml, one container for each machine (docs/demo.md):
        # `nix run .#compose' builds the image, loads it, and starts the cell.
        apps.compose = {
          type = "app";
          program = "${pkgs.writeShellApplication {
            name = "paros-compose";
            runtimeInputs = [ pkgs.git ];
            text = ''
              root=$(git rev-parse --show-toplevel)
              exec "$root/scripts/compose.sh" "$@"
            '';
          }}/bin/paros-compose";
        };

        packages = {
          inherit specular;
          # The image runs Linux programs, so only Linux builds it.
        } // pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux { inherit image; };

        apps.specular = {
          type = "app";
          program = "${pkgs.writeShellApplication {
            name = "paros-specular";
            runtimeInputs = specularTools ++ [ pkgs.nix ];
            text = ''
              root=$(git rev-parse --show-toplevel)
              exec "$root/scripts/specular.sh" "$@"
            '';
          }}/bin/paros-specular";
        };
      }
    );
}
