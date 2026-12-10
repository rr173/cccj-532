# -*- coding: utf-8 -*-
"""一键运行全部 archival 测试。

运行：/workspace/venv/bin/python -I /workspace/tests/run_all.py
"""
import subprocess
import sys

PY = sys.executable
TESTS = [
    "/workspace/tests/test_functional.py",
    "/workspace/tests/test_edge.py",
    "/workspace/tests/test_crash.py",
    "/workspace/tests/test_space.py",
]


def main():
    failures = []
    for path in TESTS:
        print("\n" + "=" * 70)
        print("RUN", path)
        print("=" * 70)
        rc = subprocess.run([PY, "-I", path]).returncode
        if rc != 0:
            failures.append((path, rc))
    print("\n" + "#" * 70)
    if failures:
        print("FAILURES:", failures)
        sys.exit(1)
    print("ALL %d SUITES PASSED" % len(TESTS))


if __name__ == "__main__":
    main()
