{
  description = "tkati dev environment";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";

  outputs =
    { nixpkgs, ... }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forAllSystems =
        f:
        nixpkgs.lib.genAttrs systems (
          system:
          f (
            import nixpkgs {
              inherit system;
              config.allowUnfreePredicate = pkg: builtins.elem (nixpkgs.lib.getName pkg) [ "claude-code" ];
            }
          )
        );
    in
    {
      devShells = forAllSystems (
        pkgs:
        let
          # The crate's pyo3 abi3 floor is 3.13 and the workspace allows <3.15.
          python = pkgs.python313;

          # What building and testing needs; CI uses exactly this (`.#ci`).
          ciPackages = with pkgs; [
            # Python workspace
            python
            uv

            # Rust extension (tkati_core._native). The C toolchain comes with
            # mkShell's stdenv; librdkafka's vendored build needs make + perl.
            cargo
            rustc
            clippy
            rustfmt
            gnumake
            perl
            pkg-config

            git
            just
          ];

          # Interactive extras on top, for `default`.
          devPackages = with pkgs; [
            rust-analyzer
            git-lfs
            jujutsu
            gh
            claude-code
            clickhouse # provides `clickhouse local` / `clickhouse client`
            curl
            openssh
            less
          ];

          mkDevShell =
            packages:
            pkgs.mkShell {
              inherit packages;

              # Use the Nix Python instead of uv-managed downloads, so the venv
              # and pyo3's build script agree on one interpreter.
              UV_PYTHON = "${python}/bin/python3.13";
              UV_PYTHON_DOWNLOADS = "never";

              # Prebuilt PyPI wheels (pyarrow, orjson, ...) link libstdc++/libz
              # dynamically, and Nix's Python doesn't search the host's /usr/lib.
              # Point it at Nix's copies, built against the same glibc.
              LD_LIBRARY_PATH = pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux (
                pkgs.lib.makeLibraryPath [
                  pkgs.stdenv.cc.cc.lib
                  pkgs.zlib
                ]
              );

              # Nix's cc wrapper adds _FORTIFY_SOURCE, which warns on the -O0
              # builds of vendored C code (librdkafka, zstd) in debug profiles.
              hardeningDisable = [ "fortify" ];

              shellHook = ''
                # mkShell exports variables meant for Nix builds. Through direnv
                # they reach every process an editor spawns, so drop them:
                # - the Python setup hook's PYTHONPATH (3.13 site-packages, would
                #   leak into any other Python), hash seed and _PYTHON_* vars;
                # - SOURCE_DATE_EPOCH (1980), which reproducible-build tooling
                #   would stamp on wheels and archives;
                # - TMPDIR & co, which `nix print-dev-env` points at a throwaway
                #   /tmp/nix-shell.* dir that is gone after /tmp is cleaned.
                unset PYTHONPATH PYTHONHASHSEED PYTHONNOUSERSITE \
                  _PYTHON_HOST_PLATFORM _PYTHON_SYSCONFIGDATA_NAME \
                  SOURCE_DATE_EPOCH TMP TMPDIR TEMP TEMPDIR

                export RUST_SRC_PATH="${pkgs.rustPlatform.rustLibSrc}"

                # Activate the workspace venv (created by `uv sync`) so pytest,
                # ruff, ty and maturin's pyo3 build see the same interpreter.
                export VIRTUAL_ENV="$PWD/.venv"
                export PATH="$VIRTUAL_ENV/bin:$PATH"

                if [ ! -d "$VIRTUAL_ENV" ]; then
                  echo "tkati: no .venv yet; run 'uv sync --all-packages' (first build compiles librdkafka, takes a few minutes)" >&2
                fi
              '';
            };
        in
        {
          ci = mkDevShell ciPackages;
          default = mkDevShell (ciPackages ++ devPackages);
        }
      );
    };
}
