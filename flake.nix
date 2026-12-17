{
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };
  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        pkgs = import nixpkgs { inherit system; };

        # Talisman pre-commit hook to detect secrets
        talisman = pkgs.stdenv.mkDerivation rec {
          pname = "talisman";

          # Get the hash using nix-prefetch-url https://...
          version = "1.37.0";
          sha256 = "1r57mb62n2aayzgxvcq56pk3aam30kmqni519w6g22qngfxyh2lf";

          # Binary URL from GitHub Releases
          src = pkgs.fetchurl {
            inherit sha256;
            url = "https://github.com/thoughtworks/talisman/releases/download/v${version}/talisman_linux_amd64";
          };

          dontUnpack = true;

          installPhase = ''
            mkdir -p $out/bin
            cp $src $out/bin/talisman
            chmod +x $out/bin/talisman
          '';

          meta = with pkgs.lib; {
            description = "A tool to detect secrets in your codebase";
            homepage = "https://github.com/thoughtworks/talisman";
            license = licenses.mit;
            platforms = [ "x86_64-linux" ];
            maintainers = with maintainers; [ ];
          };
        };

        # NixOS : les wheels manylinux des venv uv cherchent libz, libstdc++ et libpq
        # dans les chemins système, absents sur NixOS. On les fournit au seul
        # interpréteur Python (wrapper) et non au shell entier : un LD_LIBRARY_PATH
        # global impose ces bibliothèques à tous les binaires du système, qui
        # plantent dès que leur glibc diffère (GLIBC_x.y not found, stack smashing).
        # --inherit-argv0 : le venv uv (.venv/bin/python -> wrapper) reste détecté.
        python313Nixos = pkgs.symlinkJoin {
          name = "python313-nixos";
          paths = [ pkgs.python313 ];
          nativeBuildInputs = [ pkgs.makeWrapper ];
          postBuild = ''
            for p in python python3 python3.13; do
              rm "$out/bin/$p"
              makeWrapper ${pkgs.python313}/bin/python3.13 "$out/bin/$p" \
                --inherit-argv0 \
                --prefix LD_LIBRARY_PATH : ${
                  pkgs.lib.makeLibraryPath [
                    pkgs.postgresql_17
                    pkgs.stdenv.cc.cc.lib
                    pkgs.zlib
                  ]
                }
            done
          '';
        };
        # Le runtime de l'API passe de Deno à Node 26 ; les apps Next restent sur Node 24 (CI).
        # `nix develop .#api-node` remplace nodejs_24 par nodejs_26 (>= 26.15.0 requis par api/package.json :
        # à jour après `nix flake update nixpkgs`, pour suivre les correctifs de Node).
        mkDevShell = node: checkApiNode: pkgs.mkShell {
          # expose pg_config for building psycopg2 in per-folder uv venvs
          nativeBuildInputs = [ pkgs.postgresql_17.pg_config ];

          buildInputs = with pkgs; [
            # system
            just
            openssl
            jq
            rclone
            duckdb

            # rpc infra
            node
            postgresql_17
            deno
            typescript-language-server # plugin LSP TypeScript de Claude Code

            # data stack (python envs are managed per-folder via direnv + uv)
            cmake
            python313
            uv
            ruff # linter Python (le binaire pip/uvx ne démarre pas sur NixOS)
            gdal # ogr2ogr : import des seeds géo du datalake (gpkg -> PostGIS)

            # pre-commit hooks
            pre-commit
            talisman

            # misc
            gh
            yq-go
            zizmor
          ]
          # inotifywait : surveillance de fichiers (Linux uniquement)
          ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [ pkgs.inotify-tools ];

          shellHook = ''
            # Les setup-hooks Python de Nix (python313, gdal, pre-commit) agrègent
            # leurs site-packages dans PYTHONPATH, qui masque alors les venv uv
            # per-folder et casse dbt/sqlfluff/pytest (ex : pyyaml sans SafeLoader).
            # Les envs Python sont gérés par dossier via uv : on repart de zéro.
            unset PYTHONPATH
            export PATH="$PWD/node_modules/.bin/:$PATH"
            export PRE_COMMIT_ALLOW_NO_CONFIG=1
            export GH_REPO=covoiturage-gouv-fr/mono
            export DENO_NO_UPDATE_CHECK=true
            export DENO_DIR="$PWD/api/.cache"
            export LESS="-SRXF"
            ${pkgs.lib.optionalString checkApiNode ''
              # Avertit (sans bloquer) si Node diverge du Dockerfile de l'API, source de vérité.
              dockerfile_node=$(sed -n 's/^FROM node:\([0-9]*\)\..*/\1/p' "$PWD/docker/api-node/Dockerfile" 2>/dev/null | head -n1)
              if [ -n "$dockerfile_node" ] && [ "$(node --version | sed 's/^v\([0-9]*\).*/\1/')" != "$dockerfile_node" ]; then
                echo "warning: Node $(node --version) != Node $dockerfile_node du Dockerfile API (utiliser: nix develop .#api-node)" >&2
              fi
            ''}
            if [ -L /run/current-system ]; then
              export PATH="${python313Nixos}/bin:$PATH"
            fi
          '';
        };
      in
      {
        devShells.default = mkDevShell pkgs.nodejs_24 false;
        devShells.api-node = mkDevShell pkgs.nodejs_26 true;
      }
    );
}
