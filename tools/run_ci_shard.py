"""Run the two alternating halves of one CI shard on the same runner."""

import argparse
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory


def lanes(index, count):
    if not 0 <= index < count:
        raise ValueError("invalid CI shard")
    return [(index, 2 * count), (index + count, 2 * count)]


def run_lane(part, args):
    index, count = part
    with TemporaryDirectory(prefix="ci-") as root:
        home = Path(root) / "home"
        home.mkdir()
        env = dict(os.environ, HOME=str(home), TMPDIR=root, TMP=root, TEMP=root)
        return subprocess.run(
            [
                sys.executable, "-m", "pytest", "-p", "tools.ci_shard",
                "--ci-shard", str(index), "--ci-count", str(count),
                "-o", f"cache_dir={root}/cache", *args,
            ],
            env=env,
            stdout=subprocess.PIPE,
            check=False,
        )


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--ci-shard", type=int, required=True)
    parser.add_argument("--ci-count", type=int, required=True)
    options, args = parser.parse_known_args()
    parts = lanes(options.ci_shard, options.ci_count)
    failed = False
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(run_lane, part, args) for part in parts]
        for part, job in zip(parts, jobs, strict=True):
            result = job.result()
            print(f"pytest lane {part[0]} of {part[1]} exited {result.returncode}", flush=True)
            sys.stdout.buffer.write(result.stdout)
            sys.stdout.buffer.flush()
            failed |= result.returncode != 0
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
