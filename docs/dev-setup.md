# Development setup

Every tool comes from the Nix flake. Run each command in the dev shell
(`nix develop --command cargo build`), or use direnv. Never use the sandbox's preinstalled
`rustup`, `cargo` or `rustc`, and never `apt-get`, `pip install`, `npm -g` or `brew`. A
missing tool goes into `flake.nix`; for a one-off, use `nix shell nixpkgs#<tool> -c ...`.

The flake has three shells: the default (Rust), `.#site` (Node and Playwright for the
website) and `.#specular` (Specular, with its JDK and Maven). `nix run .#specular` runs
Specular on demand (`docs/specular.md`).

## Claude Code on the web

Run `echo "$CLAUDE_CODE_ENTRYPOINT"`. When the value starts with `remote`, the session runs
on the web, and Nix must be set up before anything else:

    # The sandbox's third-party APT sources fail, so install from the cached lists first.
    if ! command -v nix-store >/dev/null 2>&1; then
      sudo apt-get install -y nix-bin \
        || { sudo apt-get update; sudo apt-get install -y nix-bin; }
    fi
    # Export in every shell that runs `nix` (or add to ~/.bashrc):
    export NIX_CONFIG="experimental-features = nix-command flakes"
    export NIX_SSL_CERT_FILE=/root/.ccr/ca-bundle.crt

`nix-bin` is the one package that comes from APT. Then use `nix develop` as on a local
machine.

Every flake input is fetched over git (`git+https`), never as a GitHub tarball, because the
web session refuses GitHub tarballs. A new input never uses `github:`.

## CI

Every CI job sets up Nix with `.github/actions/nix`, never with the installer and cache
actions by hand. The action signs git in to github.com for each git input of `flake.lock`,
because GitHub refuses many anonymous fetches at once.
