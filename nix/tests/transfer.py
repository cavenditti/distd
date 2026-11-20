"""Exercise installed binaries, with only disposable fixture credentials."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def run(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, capture_output=True, timeout=60, **kwargs).stdout.strip()


def request(path, token=None):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:3000{path}", headers=headers), timeout=2).read()


def ready():
    for _ in range(100):
        try:
            assert request("/version").decode() == "0.2.0"
            return
        except (OSError, urllib.error.URLError):
            time.sleep(0.1)
    raise AssertionError("packaged server did not become ready")


def rejected_http():
    try:
        request("/items/all")
    except urllib.error.HTTPError as error:
        assert error.code == 401, error
    else:
        raise AssertionError("unauthenticated administration was accepted")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--external", action="store_true", help="Use the NixOS-managed test server")
    parser.add_argument("--state-dir", default="server/state")
    parser.add_argument("--reuse", action="store_true", help="Fetch an already published fixture")
    parser.add_argument("--storage", choices=["fs", "redb"], default="fs")
    args = parser.parse_args()
    # All values here are public, disposable test credentials.
    tokens = {"DISTD_ENROLLMENT_TOKEN": "test-enrollment", "DISTD_PUBLISH_TOKEN": "test-publish", "DISTD_ADMIN_TOKEN": "test-admin"}
    with tempfile.TemporaryDirectory() as directory:
        os.chdir(directory)
        public_key, signature = run("distd-nix-fixture").splitlines()
        state = Path(args.state_dir).absolute()
        process = None
        log = open("server.log", "w+")
        env = os.environ | tokens | {
            "DISTD_HTTP_BIND": "127.0.0.1:3000",
            "DISTD_PUBLISHER_PUBLIC_KEYS": public_key,
            "DISTD_STORAGE": args.storage,
            "DISTD_STORAGE_ROOT": str(Path("server/content").absolute()),
            "DISTD_SERVER_STATE_DIR": str(state),
            "DISTD_CACHE_DIR": str(Path("server/cache").absolute()),
        }

        def start():
            return subprocess.Popen(["distd_server"], env=env, stdout=log, stderr=log)

        def stop(proc):
            proc.terminate()
            proc.wait(timeout=10)

        try:
            if not args.external:
                process = start()
            ready()
            rejected_http()
            for _ in range(100):
                if (state / "quic-cert.der").exists():
                    break
                time.sleep(0.1)
            pin = run("b3sum", str(state / "quic-cert.der")).split()[0]
            if not args.reuse:
                run("curl", "--fail-with-body", "--silent", "--show-error",
                "-H", "Authorization: Bearer test-publish",
                "-H", "X-Distd-Publisher-Statement-Version: 2",
                "-H", "X-Distd-Publisher-Release-Sequence: 1",
                "-H", f"X-Distd-Publisher-Public-Key: {public_key}",
                "-H", f"X-Distd-Publisher-Signature: {signature}",
                "-F", "item=@fixture.bin",
                "http://127.0.0.1:3000/items?artifact_id=nix-fixture&name=nix-fixture&path=fixture.bin&chunking=fixed-256k")

            def client(name, *, token="test-enrollment", fingerprint=pin, publisher=public_key, success=True):
                work = Path(name)
                work.mkdir(exist_ok=True)
                (work / "ClientSettings.toml").write_text(f'''
[fsstorage]
enabled = true
root = "content"
[server]
url = "quic://127.0.0.1:50051"
enrollment_token = "{token}"
certificate_fingerprint = "{fingerprint}"
allow_tofu = false
publisher_public_keys = ["{publisher}"]
[log]
level = "INFO"
[client]
name = "nix-packaged-test"
sync = []
''')
                client_env = os.environ | {
                    "HOME": str(work.absolute()),
                    "XDG_CONFIG_HOME": str(work.absolute() / "config"),
                    "DISTD_CACHE_DIR": str(work.absolute() / "cache"),
                }
                result = subprocess.run(["distd_client", "get", "nix-fixture", "download.bin"],
                    cwd=work, env=client_env, capture_output=True, text=True, timeout=30)
                if success:
                    assert result.returncode == 0, result.stderr
                    assert (work / "content/download.bin").read_bytes() == Path("fixture.bin").read_bytes()
                else:
                    assert result.returncode != 0, "invalid trust settings accepted"
                    assert not (work / "content/download.bin").exists()

            client("client")
            client("bad-token", token="wrong", success=False)
            client("bad-pin", fingerprint="00" * 32, success=False)
            client("bad-publisher", publisher="00" * 32, success=False)
            assert json.loads(request("/clients", "test-admin"))
            if process:
                stop(process)
                process = start()
                ready()
                assert run("b3sum", str(state / "quic-cert.der")).split()[0] == pin
                # Server-side session handles are intentionally ephemeral.
                # The existing client must re-enroll with its token and pin.
                assert json.loads(request("/clients", "test-admin")) == []
            client("client")
            client("fresh-client")
            print("DISTD_NIX_PACKAGED_TRANSFER_OK")
        except BaseException:
            log.flush()
            log.seek(0)
            print(log.read())
            raise
        finally:
            if process and process.poll() is None:
                stop(process)
            log.close()


if __name__ == "__main__":
    main()
