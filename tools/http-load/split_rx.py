"""Preview or temporarily split two single-IRQ virtio-net interfaces in a test VM."""

import argparse
from pathlib import Path
import re
import signal
import subprocess
import sys


def read(path):
    return path.read_text().strip()


def plan(root, front, back, *, per_interface=False, defer_irqs=False):
    if sys.platform != "linux" or any(
        read(root / "sys/devices/system/cpu" / name) != "0-3" for name in ("present", "online")
    ):
        raise ValueError("requires Linux with exactly CPUs 0-3 present and online")
    if front[0] == back[0] or front[1] == back[1]:
        raise ValueError("choose two distinct interfaces and IRQs")
    lines = read(root / "proc/interrupts").splitlines()
    changes = []
    for cpu, (nic, irq) in enumerate((front, back)):
        if not re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]*", nic) or irq <= 0:
            raise ValueError("invalid interface name or IRQ")
        net = root / "sys/class/net" / nic
        device = (net / "device").resolve(strict=True)
        queues = {q.name for q in (net / "queues").iterdir()}
        if (not re.fullmatch(r"virtio[0-9]+", device.name)
                or (device / "driver").resolve(strict=True).name != "virtio_net"
                or queues != {"rx-0", "tx-0"}):
            raise ValueError(f"{nic}: requires single-queue virtio-net")
        rows = [s for s in lines if s.split() and s.split()[0] == f"{irq}:"]
        if len(rows) != 1 or "," in rows[0] or rows[0].split()[-1] != device.name:
            raise ValueError(f"{nic}: IRQ {irq} must exclusively name {device.name}")
        base = root / "proc/irq" / str(irq)
        affinity = base / "smp_affinity_list"
        read(base / "effective_affinity_list")
        rps = net / "queues/rx-0/rps_cpus"
        # Keep hardware interrupts on CPUs 0 and 1 regardless of RX steering.
        mask = ("4", "8")[cpu] if per_interface else "c"
        changes.extend([(affinity, read(affinity), str(cpu)), (rps, read(rps), mask)])
        if defer_irqs:
            # NAPI software coalescing. Set the repoll timer (ns) before
            # enabling deferral so reverse-order cleanup undoes it last.
            for key, value in (("gro_flush_timeout", "150000"), ("napi_defer_hard_irqs", "2")):
                path = net / key
                changes.append((path, read(path), value))
    return changes


def verify(path, value):
    actual = read(path)
    if path.name == "rps_cpus":
        if int(actual.replace(",", ""), 16) == int(value.replace(",", ""), 16):
            return
    elif actual == value:
        return
    raise OSError(f"{path}: expected {value}, got {actual}")


def check(changes):
    for path, _, value in changes:
        verify(path, value)
        if path.name == "smp_affinity_list":
            verify(path.with_name("effective_affinity_list"), value)


def interrupt(sig, frame):
    raise SystemExit(128 + sig)


def run(changes, command):
    undo = []
    previous = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        for path, old, value in changes:
            verify(path, old)
            undo.append((path, old))
            path.write_text(value + "\n")
        check(changes)
        status = subprocess.run(command).returncode
        check(changes)
        return status if status >= 0 else 128 - status
    finally:
        for sig in previous:
            signal.signal(sig, signal.SIG_IGN)
        failures = []
        for path, old in reversed(undo):
            try:
                path.write_text(old + "\n")
                verify(path, old)
            except (OSError, ValueError) as exc:
                failures.append(f"{path} -> {old}: {exc}")
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        if failures:
            raise OSError("restore failed: " + ", ".join(failures))


def main(argv, root=Path("/")):
    parser = argparse.ArgumentParser(
        usage="%(prog)s [--per-interface-rps] [--defer-irqs] FRONT IRQ BACK IRQ [-- COMMAND ...]"
    )
    parser.add_argument(
        "--per-interface-rps", action="store_true",
        help="steer front RX to CPU 2 and back RX to CPU 3 (default: share both CPUs)",
    )
    parser.add_argument(
        "--defer-irqs", action="store_true",
        help="use 150 us NAPI repoll and two empty polls on both interfaces for high load",
    )
    for name in ("front", "back"):
        parser.add_argument(name)
        parser.add_argument(name + "_irq", type=int)
    sep = argv.index("--") if "--" in argv else len(argv)
    args = parser.parse_args(argv[:sep])
    if sep == len(argv) - 1:
        parser.error("missing command after --")
    try:
        changes = plan(root, (args.front, args.front_irq), (args.back, args.back_irq),
                       per_interface=args.per_interface_rps, defer_irqs=args.defer_irqs)
        for path, old, value in changes:
            print(f"{path}: {old} -> {value}", file=sys.stderr, flush=True)
        return 0 if sep == len(argv) else run(changes, argv[sep + 1:])
    except (ValueError, OSError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
