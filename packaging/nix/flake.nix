# Canonical Nix Flake lives at the repository root (`flake.nix`, where `src = self;`
# resolves the full Sluice source tree directly for `nix build github:luyoi1/sluice`).
# This mirror under `packaging/nix/flake.nix` is kept in sync for historical references.
{
  description = "Sluice — Deterministic concurrency, hard memory backpressure, and lock-free completion queue runtime";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-25.05";
  };

  outputs = { self, nixpkgs }:
    let
      supportedSystems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
        "x86_64-darwin"
      ];
      forAllSystems = f:
        nixpkgs.lib.genAttrs supportedSystems (system:
          f {
            inherit system;
            pkgs = import nixpkgs { inherit system; };
          });

      mkSluice = { pkgs, withModules ? false, doCheck ? false }:
        pkgs.stdenv.mkDerivation {
          pname = if withModules then "sluice-full" else "sluice";
          version = "1.7.0";
          src = self;

          nativeBuildInputs = [
            pkgs.cmake
            pkgs.ninja
            pkgs.pkg-config
          ] ++ pkgs.lib.optionals doCheck [
            pkgs.python3
          ];

          cmakeFlags = [
            "-DCMAKE_BUILD_TYPE=Release"
            "-DSLUICE_BUILD_SHARED=ON"
            "-DSLUICE_BUILD_TESTS=${if doCheck then "ON" else "OFF"}"
            "-DSLUICE_BUILD_EXAMPLES=OFF"
            "-DSLUICE_BUILD_BENCHMARKS=OFF"
            "-DSLUICE_ENABLE_TEST_HOOKS=OFF"
            "-DSLUICE_INSTALL=ON"
          ] ++ pkgs.lib.optionals withModules [
            "-DSLUICE_BUILD_MODULE_TELEMETRY=ON"
            "-DSLUICE_BUILD_MODULE_MICRO=ON"
            "-DSLUICE_BUILD_MODULE_NET=ON"
            "-DSLUICE_BUILD_MODULE_CORO_EXT=ON"
            "-DSLUICE_BUILD_MODULE_CONTROL=ON"
            "-DSLUICE_BUILD_MODULE_IPC=ON"
          ];

          inherit doCheck;
          checkPhase = ''
            runHook preCheck
            ctest --output-on-failure -j "$NIX_BUILD_CORES"
            runHook postCheck
          '';

          meta = with pkgs.lib; {
            description = "Deterministic concurrency, hard memory backpressure, and lock-free completion queue runtime (C99 ABI + C++17/20 API)";
            homepage = "https://github.com/luyoi1/sluice";
            license = licenses.mit;
            platforms = platforms.unix;
          };
        };
    in
    {
      packages = forAllSystems ({ pkgs, ... }: rec {
        sluice = mkSluice { inherit pkgs; withModules = false; };
        sluice-full = mkSluice { inherit pkgs; withModules = true; };
        default = sluice;
      });

      checks = forAllSystems ({ pkgs, ... }: {
        ctest-core = mkSluice {
          inherit pkgs;
          withModules = false;
          doCheck = true;
        };
        ctest-full = mkSluice {
          inherit pkgs;
          withModules = true;
          doCheck = true;
        };
      });

      devShells = forAllSystems ({ pkgs, ... }: {
        default = pkgs.mkShell {
          packages = [
            pkgs.cmake
            pkgs.ninja
            pkgs.pkg-config
            pkgs.clang
            pkgs.python3
            pkgs.rustc
            pkgs.cargo
          ];
        };
      });
    };
}
