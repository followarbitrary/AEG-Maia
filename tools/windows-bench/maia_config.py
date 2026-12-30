"""Keep HTTP benchmarks on the requested ports across Maia versions."""
import subprocess


def write_http_config(folder, binary, config):
    # Older default builds otherwise start Echo on TCP 8080 in both the
    # origin and the proxy. HTTP-only builds have no Echo module.
    path = folder / "maia.toml"
    path.write_text(config + "\n[modules.echo]\nlisten = []\n", encoding="utf-8")
    check = subprocess.run([binary, "check"], cwd=folder, capture_output=True, timeout=10,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    if check.returncode:
        if b'unknown module "echo"' not in check.stderr:
            raise RuntimeError(check.stderr.decode(errors="replace"))
        path.write_text(config, encoding="utf-8")
