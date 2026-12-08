{ config, lib, pkgs, ... }:
let
  cfg = config.services.distd;
  credentialPath = lib.types.addCheck lib.types.str
    (path: lib.hasPrefix "/" path && !(lib.hasPrefix "/nix/store/" path));
  tokenOption = description: lib.mkOption {
    type = credentialPath;
    inherit description;
    example = "/run/secrets/distd-token";
  };
in {
  options.services.distd = {
    enable = lib.mkEnableOption "the authenticated distd artifact server";
    package = lib.mkOption {
      type = lib.types.package;
      default = (pkgs.callPackage ./package.nix { }).server;
      defaultText = lib.literalExpression "(pkgs.callPackage ./package.nix { }).server";
      description = "Package providing bin/distd_server.";
    };
    publisherPublicKeys = lib.mkOption {
      type = lib.types.listOf (lib.types.strMatching "[0-9a-f]{64}");
      default = [ ];
      description = "Trusted Ed25519 publisher keys, including keys for retained history.";
    };
    enrollmentTokenFile = tokenOption "Runtime file containing the client enrollment token. Never use a Nix path literal or builtins.toFile for secrets.";
    publishTokenFile = tokenOption "Runtime file containing the HTTP publication token.";
    adminTokenFile = tokenOption "Runtime file containing the HTTP administration token.";
    storage = lib.mkOption {
      type = lib.types.enum [ "store" "fs" "redb" ];
      default = "store";
      description = "Persistent storage backend (\"fs\" is accepted as a legacy alias for \"store\").";
    };
    httpPort = lib.mkOption {
      type = lib.types.port;
      default = 3000;
      description = "Loopback-only HTTP administration port.";
    };
    openFirewall = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = "Open UDP 50051 for QUIC. HTTP administration remains on loopback.";
    };
  };
  config = lib.mkIf cfg.enable {
    assertions = [ {
      assertion = cfg.publisherPublicKeys != [ ]
        && builtins.length cfg.publisherPublicKeys <= 1024
        && lib.unique cfg.publisherPublicKeys == cfg.publisherPublicKeys;
      message = "services.distd.publisherPublicKeys requires 1–1024 distinct publisher keys.";
    } ];
    networking.firewall.allowedUDPPorts = lib.mkIf cfg.openFirewall [ 50051 ];
    systemd.services.distd = {
      description = "Authenticated distd artifact server";
      wantedBy = [ "multi-user.target" ];
      after = [ "network.target" ];
      environment = {
        DISTD_SERVER_STATE_DIR = "/var/lib/distd/state";
        DISTD_CACHE_DIR = "/var/lib/distd/cache";
        DISTD_STORAGE_ROOT = "/var/lib/distd/content";
        DISTD_STORAGE = cfg.storage;
        DISTD_HTTP_BIND = "127.0.0.1:${toString cfg.httpPort}";
        DISTD_PUBLISHER_PUBLIC_KEYS = lib.concatStringsSep "," cfg.publisherPublicKeys;
      };
      script = ''
        export DISTD_ENROLLMENT_TOKEN="$(cat "$CREDENTIALS_DIRECTORY/enrollment")"
        export DISTD_PUBLISH_TOKEN="$(cat "$CREDENTIALS_DIRECTORY/publish")"
        export DISTD_ADMIN_TOKEN="$(cat "$CREDENTIALS_DIRECTORY/admin")"
        : "''${DISTD_ENROLLMENT_TOKEN:?Empty enrollment token}"
        : "''${DISTD_PUBLISH_TOKEN:?Empty publication token}"
        : "''${DISTD_ADMIN_TOKEN:?Empty administration token}"
        exec ${cfg.package}/bin/distd_server
      '';
      serviceConfig = {
        Type = "exec";
        DynamicUser = true;
        StateDirectory = "distd";
        StateDirectoryMode = "0700";
        WorkingDirectory = "/var/lib/distd";
        LoadCredential = [
          "enrollment:${cfg.enrollmentTokenFile}"
          "publish:${cfg.publishTokenFile}"
          "admin:${cfg.adminTokenFile}"
        ];
        Restart = "on-failure";
        RestartSec = 3;
        UMask = "0077";
        NoNewPrivileges = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        PrivateTmp = true;
        PrivateDevices = true;
        ProtectKernelTunables = true;
        ProtectKernelModules = true;
        ProtectControlGroups = true;
        RestrictSUIDSGID = true;
        LockPersonality = true;
        CapabilityBoundingSet = "";
        RestrictAddressFamilies = [ "AF_UNIX" "AF_INET" "AF_INET6" ];
      };
    };
  };
}
