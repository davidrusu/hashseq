{
  description = "hashweb_module: a HashWeb hub replica as a Logos Core module (logos-sdk-rust), syncing over delivery_module v1";

  inputs = {
    # lcn-common 0.1.11, the revision logos-sdk-rust's renderer is built against.
    logos-sdk-common.url = "github:logos-co/logos-sdk-common/e701e580de3b497ed4d1d22a11bc7292c000124c";
    # Keep in step with rust-lib/Cargo.toml's `logos-sdk` rev (tools/generate.sh refuses a mismatch).
    logos-sdk-rust = {
      url = "github:logos-co/logos-sdk-rust/7449ac73b4c14c4e83c4be97685880f6678f7147";
      inputs.logos-sdk-common.follows = "logos-sdk-common";
    };
    nixpkgs.follows = "logos-sdk-rust/nixpkgs";
  };

  outputs =
    {
      self,
      nixpkgs,
      logos-sdk-common,
      logos-sdk-rust,
    }:
    let
      inherit (nixpkgs) lib;
      systems = [
        "aarch64-darwin"
        "aarch64-linux"
        "x86_64-linux"
      ];
      forAllSystems = f: lib.genAttrs systems (system: f system nixpkgs.legacyPackages.${system});

      generated = ./rust-lib/src/generated;
    in
    {
      packages = forAllSystems (
        system: pkgs:
        let
          built = logos-sdk-rust.lib.mkLogosRustModule {
            inherit system;
            pname = "hashweb-module";
            version = "0.2.0";
            src = ./rust-lib;
            moduleName = "hashweb_module";
            exportsFile =
              generated + (if pkgs.stdenv.hostPlatform.isLinux then "/hashweb_module.map" else "/hashweb_module.exports");
            descFile = generated + "/hashweb_module.lcnbd";
            # `placement: "process"`: the hub holds every joined space and a network worker, and
            # is shared by every view, as delivery and chat are.
            placement = "process";
            cargoLock = {
              lockFile = ./rust-lib/Cargo.lock;
              # The logos-sdk and hashseq git dependencies, fetched at evaluation by their locked rev.
              allowBuiltinFetchGit = true;
            };
            lintSrcDir = ./rust-lib/src;
          };
          # The helper hands its flags (`-D warnings`, the export list, the linker wrapper) to cargo
          # through RUSTFLAGS, which reaches every crate cargo links: a dependency's build script,
          # and hashseq's own cdylib (it is a wasm crate too), each of which then fails to link
          # against hashweb_module's export list. `cargo rustc` gives them to this crate alone.
          module = built.overrideAttrs (old: {
            buildPhase =
              let
                from = "cargo build --release --offline --locked ";
              in
              assert lib.hasInfix from old.buildPhase;
              builtins.replaceStrings [ from ] [
                "flags=\"$RUSTFLAGS\"; unset RUSTFLAGS; cargo rustc --lib --release --offline --locked -- $flags "
              ] old.buildPhase;
          });
        in
        {
          default = module;
          hashweb_module = module;
          # The helper's `conformCheck` wraps its own derivation, not `module`; the same check here.
          conform = pkgs.runCommand "hashweb-module-conform" { } ''
            mkdir -p $out
            ${lib.getExe' logos-sdk-common.packages.${system}.lcn-conform "lcn-conform"} check \
              ${module}/lib/libhashweb_module${pkgs.stdenv.hostPlatform.extensions.sharedLibrary} \
              --module:hashweb_module \
              --desc:${generated + "/hashweb_module.lcnbd"} \
              | tee $out/report.txt
          '';
        }
      );

      # `nix run .#generate` rewrites rust-lib/src/generated/ from contracts/ with the pinned tools;
      # `nix run .#generate -- --check` fails if it is stale. Run from basecamp/.
      apps = forAllSystems (
        system: pkgs:
        let
          generate = pkgs.writeShellApplication {
            name = "hashweb-module-generate";
            text = ''
              export LCN_COMMON=${lib.getExe logos-sdk-common.packages.${system}.lcn-common}
              export SDK_GEN=${lib.getExe' logos-sdk-rust.packages.${system}.logos-sdk-gen "logos-sdk-gen"}
              export DESC_TOOLS=${lib.getExe' logos-sdk-rust.packages.${system}.desc-tools "desc_tools"}
              export SDK_REV=${logos-sdk-rust.rev}
              if [ ! -x tools/generate.sh ]; then
                echo "run from basecamp/ (tools/generate.sh not found)" >&2
                exit 1
              fi
              exec tools/generate.sh "$@"
            '';
          };
        in
        {
          generate = {
            type = "app";
            program = lib.getExe generate;
          };
        }
      );
    };
}
