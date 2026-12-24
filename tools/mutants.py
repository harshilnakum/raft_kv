import argparse
import json
import os
import shutil
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def run(command, timeout):
    try:
        done = subprocess.run(
            command,
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return None, "timeout"
    return done.returncode, done.stdout + done.stderr


def build(jobs):
    code, text = run(["cmake", "--build", "build", "-j" + str(jobs)], 900)
    return code == 0, text


def first_failure(text):
    for line in text.splitlines():
        if line.startswith("[  FAILED  ]") and "." in line:
            return line.replace("[  FAILED  ]", "").strip().split(" ")[0]
    return "crash or timeout"


def test_one(mutant, jobs, limit, filter_text):
    path = os.path.join(ROOT, mutant["file"])
    backup = path + ".orig"
    shutil.copyfile(path, backup)
    try:
        source = open(path).read()
        if source.count(mutant["old"]) != 1:
            return "bad", "old text found " + str(source.count(mutant["old"]))
        open(path, "w").write(source.replace(mutant["old"], mutant["new"]))
        ok, text = build(jobs)
        if ok is False:
            return "bad", "does not compile"
        command = ["build/raft_kv_tests"]
        if filter_text:
            command.append("--gtest_filter=" + filter_text)
        code, text = run(command, limit)
        if code == 0:
            return "survived", ""
        return "killed", first_failure(text)
    finally:
        shutil.move(backup, path)
        os.utime(path)


def count_verdict(results, verdict):
    total = 0
    for result in results:
        if result["verdict"] == verdict:
            total += 1
    return total


def parse_args(argv):
    parser = argparse.ArgumentParser(prog="mutants")
    parser.add_argument("--list", default=os.path.join(ROOT, "tools", "mutants.json"))
    parser.add_argument("--only", action="append", default=[])
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--limit", type=int, default=300)
    parser.add_argument("--filter", default="")
    parser.add_argument("--json")
    return parser.parse_args(argv)


def main(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    args = parse_args(argv)
    mutants = json.load(open(args.list))
    chosen = []
    for mutant in mutants:
        if len(args.only) == 0 or mutant["name"] in args.only:
            chosen.append(mutant)
    ok, text = build(args.jobs)
    if ok is False:
        print("the unmodified code does not build")
        return 2
    code, text = run(["build/raft_kv_tests"], args.limit)
    if code != 0:
        print("the unmodified code fails its own tests")
        return 2
    results = []
    dirty = None
    for mutant in chosen:
        if dirty is not None and dirty != mutant["file"]:
            build(args.jobs)
        dirty = mutant["file"]
        started = time.time()
        verdict, detail = test_one(mutant, args.jobs, args.limit, args.filter)
        seconds = round(time.time() - started)
        results.append({"name": mutant["name"], "verdict": verdict, "detail": detail})
        print(verdict.ljust(9), mutant["name"].ljust(36), detail, str(seconds) + "s")
        sys.stdout.flush()
    build(args.jobs)
    killed = count_verdict(results, "killed")
    survived = count_verdict(results, "survived")
    bad = count_verdict(results, "bad")
    print("killed", killed, "survived", survived, "bad", bad)
    if args.json:
        json.dump(results, open(args.json, "w"), indent=2)
    if bad > 0:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
