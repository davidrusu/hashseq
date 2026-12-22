{
  description = "nool_chain: a space's editor list on Logos Blockchain, by λSQL; the library Nool's hub opens";

  inputs = {
    # For a Rust as new as λSQL asks for (rust-toolchain.toml).
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    # What two of the node's crates link, which they would download while they build. As the node
    # pins them at the revision in Cargo.toml.
    circuits.url = "github:logos-blockchain/logos-blockchain-circuits/v0.5.7";
    rapidsnark.url = "github:logos-blockchain/logos-blockchain-rust-rapidsnark/e91187f8ccb5bbfc7bb00dac88169112428da78f";
  };

  outputs =
    {
      nixpkgs,
      circuits,
      rapidsnark,
      ...
    }:
    let
      systems = [
        "aarch64-darwin"
        "x86_64-linux"
        "aarch64-linux"
      ];
    in
    {
      packages = nixpkgs.lib.genAttrs systems (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          inherit (pkgs) lib;
        in
        {
          default = pkgs.rustPlatform.buildRustPackage {
            pname = "nool-chain";
            version = "0.1.0";
            src = lib.fileset.toSource {
              root = ./.;
              fileset = lib.fileset.unions [
                ./Cargo.toml
                ./Cargo.lock
                ./build.rs
                ./src
              ];
            };
            cargoLock = {
              lockFile = ./Cargo.lock;
              allowBuiltinFetchGit = true;
            };
            nativeBuildInputs = [
              pkgs.cmake
              pkgs.perl
              pkgs.pkg-config
              pkgs.rustPlatform.bindgenHook
            ];
            buildInputs = lib.optionals pkgs.stdenv.isDarwin [ pkgs.libiconv ];
            # nixpkgs' cargo hook has crates link the store's libraries. Those could not travel with
            # Nool, and SQLite must be the one λSQL brings: everyone replays with the same.
            preBuild = "unset AWS_LC_SYS_USE_SYSTEM LIBSQLITE3_SYS_USE_PKG_CONFIG ZSTD_SYS_USE_PKG_CONFIG";
            dontUseCmakeConfigure = true;
            env = {
              LBC_ROOT_DIR = circuits.packages.${system}.default;
              RAPIDSNARK_LIB_DIR = rapidsnark.packages.${system}.rapidsnark;
            };
            # They need a chain (tests/chain.rs).
            doCheck = false;
          };
        }
      );
    };
}
