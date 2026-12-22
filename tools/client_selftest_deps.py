#!/usr/bin/env python3
"""client_selftest_deps (coder client 1.12.1): installed dependencies never enter a result, what the base tracks does.
No broker, a throwaway directory, a local bare repository as the master's repo (the lab pull request). Prints
PASS/FAIL per step and RESULT; exit 0 or 1."""
import argparse, asyncio, os, shutil, subprocess, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import qnx_common as q            # noqa: E402
import client_selftest16 as t16   # noqa: E402  (the throwaway client)

RES = []
def step(ok, text):
    RES.append(bool(ok))
    print("%s: %s" % ("PASS" if ok else "FAIL", text), flush=True)


def git(cwd, *a):
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], cwd=cwd, check=True,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout.decode().strip()


def put(root, rel, text="x = 1\\n"):
    p = os.path.join(root, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w") as f:
        f.write(text)


async def case(d, name, base_files, work_files, runner_commits=False):
    """Base with base_files -> the client clones it -> the runner writes work_files -> publish_result.
    Returns the paths of the published commit's change."""
    d = os.path.join(d, name)
    os.makedirs(d, mode=0o700)
    w, bare = os.path.join(d, "w"), os.path.join(d, "m.git")
    os.makedirs(w)
    git(w, "init", "-q", "-b", "main")
    for rel in base_files:
        put(w, rel)
    git(w, "add", "-A", "-f")
    git(w, "commit", "-q", "-m", "base")
    git(d, "clone", "-q", "--bare", w, bare)
    b = {"url": bare, "ref": "main", "base": git(w, "rev-parse", "HEAD")}
    cl = t16.make_client(d, q.Key(q.new_seed()[0]).pub)
    cl.repo_allow = [d]
    os.makedirs(cl.p("tasks", "s-7k2q9xw4-r1"), mode=0o700)
    repo = await cl.fetch_repo("s-7k2q9xw4-r1", b)
    for rel in work_files:
        put(repo, rel, "y = 2\\n")
    if runner_commits:
        git(repo, "add", "-A")
        git(repo, "commit", "-q", "-m", "runner")
    res = await cl.publish_result("s-7k2q9xw4-r1", b, repo)
    return sorted(git(bare, "diff", "--name-only", b["base"], res["head"]).split()) if res else []


async def main(d):
    got = await case(d, "plain", ["src/a.py"], ["src/b.py", "node_modules/p/i.js", "web/node_modules/p/i.js",
                                                 "bower_components/c.js", ".pnpm-store/s", ".venv/lib/v.py"])
    step(got == ["src/b.py"], "no .gitignore: installed dependencies are left out, the work is taken: %s" % got)
    got = await case(d, "commit", ["src/a.py"], ["src/b.py", "node_modules/p/i.js"], runner_commits=True)
    step(got == ["src/b.py"], "the runner's own git add -A and commit leave them out too: %s" % got)
    got = await case(d, "tracked", ["node_modules/own/a.js", "lib[1]/node_modules/k.js"],
                     ["node_modules/own/a.js", "node_modules/own/new.js", "lib[1]/node_modules/new.js", "web/node_modules/p.js"])
    step(got == ["lib[1]/node_modules/new.js", "node_modules/own/a.js", "node_modules/own/new.js"],
         "folders the base tracks keep their changes and new files; other ones stay out: %s" % got)
    got = await case(d, "only", ["src/a.py"], ["node_modules/p/i.js"])
    step(got == [], "a runner that only installed changed nothing: %s" % got)


ap = argparse.ArgumentParser()
ap.add_argument("--dir", required=True)
a = ap.parse_args()
os.makedirs(a.dir, mode=0o700)
try:
    asyncio.run(main(a.dir))
finally:
    shutil.rmtree(a.dir, ignore_errors=True)
ok = bool(RES) and all(RES)
print("RESULT: %s (%d/%d)" % ("PASS" if ok else "FAIL", sum(RES), len(RES)))
sys.exit(0 if ok else 1)
