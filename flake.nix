{
  description = "Consumer repo using shared base + rust precommit system";

  inputs = {
    precommit.url = "github:FredSystems/pre-commit-checks";
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
  };

  outputs =
    {
      self,
      precommit,
      nixpkgs,
      ...
    }:
    let
      systems = precommit.lib.supportedSystems;

      pkgsFor =
        system:
        import nixpkgs {
          inherit system;
          overlays = [ precommit.overlays.rust ];
        };

      # The one Rust version, read from the `FROM rust:` line in the Dockerfile.
      #
      # The release binary is compiled by the toolchain baked into that image,
      # so the image decides the version whether we like it or not; taking the
      # version from it means the dev shell and the lint hooks cannot disagree
      # with what actually ships, and Renovate's stock dockerfile manager is the
      # only thing that ever has to bump it.
      #
      # Deliberately no rust-toolchain.toml: rustup resolves a `channel` to a
      # toolchain named after it, and the official image installs its toolchain
      # as `<version>-<triple>`, never `stable-<triple>`. A channel of "stable"
      # therefore downloads a second toolchain on every build - 8 components
      # unpacked under QEMU on linux/arm/v7 - however closely the versions
      # match. With no toolchain file, cargo uses the image's own copy.
      rustVersion =
        let
          lines = nixpkgs.lib.splitString "\n" (builtins.readFile ./Dockerfile);
          fromLine = nixpkgs.lib.findFirst (l: nixpkgs.lib.hasPrefix "FROM rust:" l) null lines;
          matched =
            if fromLine == null then
              null
            else
              builtins.match "FROM rust:([0-9]+\\.[0-9]+\\.[0-9]+)-[a-z]+@sha256:[0-9a-f]+ AS builder" fromLine;
        in
        if matched == null then
          throw "flake.nix: no `FROM rust:<version>-<suite>@sha256:<digest> AS builder` line in ./Dockerfile to read the Rust version from"
        else
          builtins.head matched;

      # The one Rust toolchain: the dev shell and the lint hooks.
      rustToolchainFor =
        system:
        (pkgsFor system).rust-bin.stable.${rustVersion}.default.override {
          extensions = [
            "llvm-tools-preview"
            "rust-analyzer"
            "rust-src"
          ];
        };
    in
    {
      ##########################################################################
      ## CHECKS — unified base+rust via mkCheck
      ##########################################################################
      checks = builtins.listToAttrs (
        map (system: {
          name = system;
          value = {
            pre-commit-check = precommit.lib.mkCheck {
              inherit system;
              src = ./.;
              check_rust = true;
              check_docker = true;
              enableXtask = false;
              rustToolchain = rustToolchainFor system;
              extraExcludes = [
                "typos.toml"
              ];
            };
          };
        }) systems
      );

      ##########################################################################
      ## DEV SHELLS — merged env + your extra Rust goodies
      ##########################################################################
      devShells = builtins.listToAttrs (
        map (system: {
          name = system;

          value =
            let
              pkgs = pkgsFor system;

              # Unified check result (base + rust)
              chk = self.checks.${system}."pre-commit-check";

              # Packages that git-hooks.nix / mkCheck say we need
              corePkgs = chk.enabledPackages or [ ];

              # The repo's Rust toolchain plus extra tooling.
              extraRustTools = [
                (rustToolchainFor system)
                pkgs.cargo-deny
                pkgs.cargo-machete
                pkgs.cargo-make
                pkgs.cargo-profiler
                pkgs.cargo-bundle
                pkgs.typos
                pkgs.vttest
                pkgs.markdownlint-cli2
              ];

            in
            {
              default = pkgs.mkShell {
                buildInputs = corePkgs ++ extraRustTools;

                shellHook = ''
                  ${chk.shellHook}

                  alias pre-commit="pre-commit run --all-files"
                '';
              };
            };
        }) systems
      );
    };
}
