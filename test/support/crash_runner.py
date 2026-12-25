#!/usr/bin/env python3
"""Test-only wrapper: run runner.py but die at one exact commit step.

Used by test/runner.chaos.test.mjs to make "connection dies right before/after
the rename" deterministic. The production runner has no such hook.
"""

import importlib.util
import os
import sys

runner_path = os.environ["RUNNER_PATH"]
spec = importlib.util.spec_from_file_location("dsh_runner", runner_path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

target = os.path.abspath(os.environ["CRASH_TARGET"])
mode = os.environ.get("CRASH_MODE", "before")
real_replace = os.replace


def replace(src, dst, *args, **kwargs):
    if os.path.abspath(str(dst)) == target:
        if mode == "before":
            os._exit(9)
        real_replace(src, dst, *args, **kwargs)
        if mode == "after":
            os._exit(9)
        return None
    return real_replace(src, dst, *args, **kwargs)


os.replace = replace
sys.exit(module.main(["runner", "request"]))
