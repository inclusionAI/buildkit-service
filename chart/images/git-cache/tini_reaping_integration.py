#!/usr/bin/env python3
"""Container-only integration check for orphaned-grandchild reaping."""

import glob
import os
import sys
import time


def zombie_pids():
    zombies = []
    for path in glob.glob("/proc/[0-9]*/stat"):
        try:
            stat = open(path).read()
            fields = stat[stat.rfind(") ") + 2 :].split()
            if fields[0] == "Z":
                zombies.append(int(path.split("/")[-2]))
        except (FileNotFoundError, ProcessLookupError):
            pass
    return zombies


def main():
    expected = sys.argv[1] if len(sys.argv) > 1 else "zero"
    for _ in range(300):
        child = os.fork()
        if child == 0:
            grandchild = os.fork()
            if grandchild == 0:
                time.sleep(0.02)
                os._exit(0)
            os._exit(0)
        os.waitpid(child, 0)

    time.sleep(1)
    zombies = zombie_pids()
    print(f"pid1={open('/proc/1/comm').read().strip()} zombies={len(zombies)}")
    if expected == "zero" and zombies:
        raise SystemExit(1)
    if expected == "nonzero" and not zombies:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
