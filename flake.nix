{
  description = "Authenticated distd client, server and NixOS service";

  # Shared with the distd-snix integration lab.
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/ac9c75cc6fc1e56dd50d86f506d0dc43e1adb8cf";

  outputs = { self, nixpkgs }:
    let
      systems = [ "aarch64-linux" "x86_64-linux" "aarch64-darwin" ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
      forLinux = nixpkgs.lib.genAttrs [ "aarch64-linux" "x86_64-linux" ];
      packageFor = pkgs: pkgs.callPackage ./nix/package.nix { };
    in {
      packages = forAllSystems (system:
        let distd = packageFor nixpkgs.legacyPackages.${system};
        in {
          inherit distd;
          default = distd;
          distd-client = distd.client;
          distd-server = distd.server;
        });
      apps = forAllSystems (system: {
        default = self.apps.${system}.client;
        client = {
          type = "app";
          meta.description = "Fetch artifacts with the distd client";
          program = "${self.packages.${system}.distd-client}/bin/distd_client";
        };
        server = {
          type = "app";
          meta.description = "Run the distd artifact server";
          program = "${self.packages.${system}.distd-server}/bin/distd_server";
        };
      });
      overlays.default = final: _prev: {
        distd = packageFor final;
        distd-client = final.distd.client;
        distd-server = final.distd.server;
      };
      nixosModules.default = self.nixosModules.distd;
      nixosModules.distd = import ./nix/module.nix;
      checks = forLinux (system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          distd = self.packages.${system}.distd;
        in {
          packages = distd;
          packaged-transfer = pkgs.runCommand "distd-packaged-transfer" {
            nativeBuildInputs = [ distd.client distd.server distd.testSupport pkgs.python3 pkgs.curl pkgs.b3sum ];
          } ''
            python3 ${./nix/tests/transfer.py}
            python3 ${./nix/tests/transfer.py} --storage redb
            touch "$out"
          '';
          nixos-service = pkgs.testers.runNixOSTest (import ./nix/tests/service.nix {
            inherit distd;
          });
        });
      devShells = forAllSystems (system:
        let pkgs = nixpkgs.legacyPackages.${system};
        in {
          default = pkgs.mkShell {
            inputsFrom = [ self.packages.${system}.distd ];
            packages = [ pkgs.rustc pkgs.cargo pkgs.rustfmt pkgs.clippy ];
          };
        });
    };
}
