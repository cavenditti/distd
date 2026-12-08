{ distd }:
{ pkgs, lib, ... }:
let
  publicKey = "2152f8d19b791d24453242e15f2eab6cb7cffa7b6a5ed30097960e069881db12";
in {
  name = "distd-service";
  # Permit the existing Colima lab (no /dev/kvm) as well as accelerated CI.
  requiredFeatures.kvm = false;
  globalTimeout = 600;
  nodes.machine = { ... }: {
    imports = [ ../module.nix ];
    services.distd = {
      enable = true;
      package = distd.server;
      publisherPublicKeys = [ publicKey ];
      enrollmentTokenFile = "/run/distd-test/enrollment";
      publishTokenFile = "/run/distd-test/publish";
      adminTokenFile = "/run/distd-test/admin";
      openFirewall = true;
    };
    # These are public test values, generated at runtime to exercise LoadCredential.
    systemd.services.distd-test-credentials = {
      before = [ "distd.service" ];
      requiredBy = [ "distd.service" ];
      serviceConfig.Type = "oneshot";
      serviceConfig.RemainAfterExit = true;
      script = ''
        install -d -m700 /run/distd-test
        printf test-enrollment > /run/distd-test/enrollment
        printf test-publish > /run/distd-test/publish
        printf test-admin > /run/distd-test/admin
        chmod 600 /run/distd-test/*
      '';
    };
    # Bypass systemd-udevd coldplug .device gating for backdoor.service (under
    # non-KVM aarch64 TCG + virtiofs, stage-2 udevd rule loading can drop tty
    # coldplug uevents and leave dev-hvc0.device pending past connect()'s 300s
    # timeout even though virtio_console/pl011 already exist in devtmpfs) and
    # trim unused VM boot work.
    boot.initrd.kernelModules = [ "virtio_console" ];
    systemd.services.backdoor = {
      requires = lib.mkForce [ ];
      after = lib.mkForce [ "basic.target" ];
      serviceConfig.ExecStartPre = pkgs.writeShellScript "wait-backdoor-devs" ''
        while [ ! -c /dev/hvc0 ]; do sleep 0.1; done
      '';
    };
    nix.enable = false;
    documentation.enable = false;
    networking.useDHCP = false;
    environment.systemPackages = [ distd.client distd.testSupport pkgs.curl pkgs.b3sum pkgs.python3 ];
    virtualisation = {
      memorySize = 1024;
      cores = 2;
      graphics = false;
      vlans = [ ];
      writableStore = false;
      qemu.options = lib.optionals pkgs.stdenv.hostPlatform.isAarch64 [
        "-cpu cortex-a72"
      ];
    };
  };
  testScript = ''
    start_all()
    machine.wait_for_unit("distd.service")
    machine.wait_for_open_port(3000)
    machine.wait_until_succeeds("test -f /var/lib/distd/state/quic-key.der")
    machine.succeed("test $(systemctl show distd -p DynamicUser --value) = yes")
    machine.succeed("test $(stat -c %a /var/lib/distd/) = 700")
    machine.succeed("test $(stat -c %a /var/lib/distd/state/quic-key.der) = 600")
    machine.succeed("ss -lnt | grep '127.0.0.1:3000'")
    machine.succeed("ss -lnu | grep ':50051'")
    machine.succeed("cp /var/lib/distd/state/quic-cert.der /tmp/original-cert")
    machine.succeed("python3 ${./transfer.py} --external --state-dir /var/lib/distd/state", timeout=180)
    machine.succeed("systemctl restart distd")
    machine.wait_for_unit("distd.service")
    machine.wait_for_open_port(3000)
    machine.succeed("cmp /tmp/original-cert /var/lib/distd/state/quic-cert.der")
    machine.succeed("python3 ${./transfer.py} --external --reuse --state-dir /var/lib/distd/state", timeout=180)
    machine.succeed("systemctl stop distd; mv /run/distd-test/enrollment /run/distd-test/enrollment.saved")
    machine.fail("systemctl start distd")
    machine.succeed("mv /run/distd-test/enrollment.saved /run/distd-test/enrollment; systemctl reset-failed distd; systemctl start distd")
    machine.wait_for_open_port(3000)
  '';
}
