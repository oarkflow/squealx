#!/usr/bin/env python3
"""Build every standalone example and run each with a timeout and isolated files."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent
SELF_CONTAINED = {"named_in.go", "sqlite.go", "reject_unknown.go", "cursor",
                  "readme_tour", "repository_complete"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-examples", action="store_true",
                        help="also run server examples; PG_DSN and MYSQL_DSN must target disposable databases (examples write/drop tables)")
    parser.add_argument("--only", nargs="+", help="run only these example paths")
    parser.add_argument("--timeout", type=float, default=60, help="timeout per execution in seconds")
    parser.add_argument("--logs", type=Path, help="retain build and execution output in this directory")
    args = parser.parse_args()
    if args.database_examples and not all(os.environ.get(k) for k in ("PG_DSN", "MYSQL_DSN")):
        parser.error("--database-examples requires PG_DSN and MYSQL_DSN for disposable databases")
    env = dict(os.environ, GOWORK="off")
    targets = [p.name for p in sorted(ROOT.glob("*.go"))]
    targets += [str(p.parent.relative_to(ROOT)) for p in sorted(ROOT.rglob("main.go")) if p.parent != ROOT]
    if args.only:
        unknown = set(args.only) - set(targets)
        if unknown: parser.error(f"unknown example paths: {sorted(unknown)}")
        targets = [t for t in targets if t in args.only]
    failed, passed, skipped = [], [], []
    with tempfile.TemporaryDirectory(prefix="squealx-examples-") as tmp:
        base = Path(tmp)
        logs = args.logs.resolve() if args.logs else base / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        for index, target in enumerate(targets):
            slug = target.replace("/", "_").removesuffix(".go")
            binary = base / f"example-{index}"
            try:
                build = subprocess.run(["go", "build", "-o", str(binary), "./" + target],
                                       cwd=ROOT, env=env, capture_output=True, text=True, timeout=180)
            except subprocess.TimeoutExpired:
                failed.append(target)
                print(f"FAIL {target}: build timeout", flush=True)
                continue
            (logs / f"{slug}.build.log").write_text(build.stdout + build.stderr)
            if build.returncode:
                failed.append(target)
                print(f"FAIL {target}: build\n{build.stderr}", flush=True)
                continue
            local = target in SELF_CONTAINED or target.startswith("cqlite/")
            if not local and not args.database_examples:
                skipped.append(target)
                print(f"BUILD OK {target} (database execution skipped)", flush=True)
                continue
            work = base / f"work-{index}"
            work.mkdir()
            for asset in ROOT.glob("*.sql"):
                shutil.copy2(asset, work / asset.name)
            for asset in ROOT.glob("*.json"):
                shutil.copy2(asset, work / asset.name)
            run_env = dict(env, TMPDIR=str(work), JSONBQ_DSN=env.get("PG_DSN", ""))
            try:
                result = subprocess.run([str(binary)], cwd=work, env=run_env, input="exit\n",
                                        capture_output=True, text=True, timeout=args.timeout)
                output = result.stdout + result.stderr
                (logs / f"{slug}.run.log").write_text(output)
                if result.returncode:
                    failed.append(target)
                    print(f"FAIL {target} (exit {result.returncode})\n{output[-3000:]}", flush=True)
                else:
                    passed.append(target)
                    print(f"RUN OK {target}", flush=True)
            except subprocess.TimeoutExpired as error:
                failed.append(target)
                output = (error.stdout or b"") + (error.stderr or b"")
                (logs / f"{slug}.run.log").write_bytes(output)
                print(f"FAIL {target}: execution timeout", flush=True)
        print(f"Executed successfully: {len(passed)}; failed: {len(failed)}; build-only: {len(skipped)}")
        if args.logs:
            print(f"Logs: {logs}")
    return bool(failed)


if __name__ == "__main__":
    sys.exit(main())
