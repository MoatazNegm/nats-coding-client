#!/usr/bin/env python3
"""client_selftest_names (1.17.1): a slice with a source file such as ChangePasswordModal.tsx is cloned, its change is returned;
a real secrets file, or a secret inside such a source file, is still refused and nothing is published. No broker: a throwaway
directory, a local bare repository as the master's repo. Prints PASS/FAIL per step and RESULT; exit 0 or 1."""
import argparse, asyncio, os, shutil, subprocess, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import qnx_common as q
import client_selftest16 as t16   # the throwaway client

RES = []
def step(ok, text):
    RES.append(bool(ok))
    print("%s: %s" % ("PASS" if ok else "FAIL", text), flush=True)


def git(cwd, *a):
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], cwd=cwd, check=True,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout.decode().strip()


def put(root, rel, text):
    p = os.path.join(root, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w") as f:
        f.write(text)


UI = "features/auth/ui/"
MODAL = UI + "ChangePasswordModal.tsx"
CODE = ("export function ChangePasswordModal() {\n  const [newPassword, setNewPassword] = useState('');\n"
        "  const token = props.token;\n  return <input type=\"password\" name=\"password\" placeholder=\"New password\" />;\n}\n")
VALUE = "hunter" + "2025xyz"                             # made up
N = [0]


def run(top, files, deny=""):
    """One round trip: the slice is cloned as for a task, `files` are the runner's change. (paths returned, refusal, text)."""
    N[0] += 1
    d, tid = os.path.join(top, "n%d" % N[0]), "s-7k2q9xw4-r1"
    w, bare = os.path.join(d, "w"), os.path.join(d, "m.git")
    put(w, MODAL, CODE)
    put(w, UI + "index.ts", "export * from './ChangePasswordModal';\n")
    git(w, "init", "-q", "-b", "main"); git(w, "add", "-A"); git(w, "commit", "-q", "-m", "base")
    git(d, "clone", "-q", "--bare", w, bare)
    b = {"url": bare, "ref": "main", "base": git(w, "rev-parse", "HEAD")}
    cl = t16.make_client(d, q.Key(q.new_seed()[0]).pub)
    cl.repo_allow = [d]
    os.makedirs(cl.p("tasks", tid), mode=0o700)
    if deny:
        put(cl.p(), "result-deny.txt", deny)
    repo = asyncio.run(cl.fetch_repo(tid, b))
    for rel, text in files.items():
        put(repo, rel, text)
    try:
        res = asyncio.run(cl.publish_result(tid, b, repo))
    except q.Refused as r:
        refs = git(bare, "for-each-ref", "--format=%(refname)").split()
        return [], r.code if refs == ["refs/heads/main"] else "published", str(r)
    return sorted(git(bare, "diff", "--name-only", b["base"], res["head"]).split()), "", ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="")
    a = ap.parse_args()
    root = a.dir or tempfile.mkdtemp(prefix="qnx-names-")
    shutil.rmtree(root, ignore_errors=True)
    os.makedirs(root)
    try:
        got, code, _ = run(root, {MODAL: CODE + "export const minLength = 12;\n", UI + "resetToken.test.ts": "test('token', () => {});\n"})
        step(got == [MODAL, UI + "resetToken.test.ts"] and not code,
             "a slice with ChangePasswordModal.tsx is cloned; its change and a new source file with `token` in its name are returned")
        def refused(rel, text, deny=""):
            _got, code, said = run(root, {rel: text}, deny)
            return code == "secret_in_result" and rel in said and VALUE not in said
        step(all(refused(UI + n, "x\n") for n in ("passwords.txt", "secrets.json", ".env", "password.key", "id_rsa.ts", "token")),
             "real secrets files (passwords.txt, secrets.json, .env, a key file, id_rsa.ts, token): refused, nothing published")
        step(refused(MODAL, CODE + "const password = '%s';\n" % VALUE) and refused(MODAL, CODE + "api({ password: \"%s\" });\n" % VALUE),
             "a password as a value in that source file: refused, the reason never shows it")
        gh = "// gh" + "p_" + "a" * 36 + "\n"
        step(refused(MODAL, CODE + gh) and refused(UI + "index.ts", gh), "a token by its form, in that file and in any other: refused")
        step(refused(MODAL, CODE + "// x\n", "*password*\n"), "this node's own line in result-deny.txt still holds")
        got, code, _ = run(root, {UI + "index.ts": "export const x = { password: 'abcdefgh' };\n"})
        step(got == [UI + "index.ts"] and not code, "a file with another name meets the rules it met before")
    finally:
        if not a.dir:
            shutil.rmtree(root, ignore_errors=True)
    print("RESULT: %d of %d steps passed" % (sum(RES), len(RES)))
    return 0 if all(RES) else 1


if __name__ == "__main__":
    sys.exit(main())
