"""client_names: (1.17.1) which changed file may go into a public result repo, by its name and by what is in it. The same rule
as the master's (nats-coding-master 1.17.60, master_parts.secret_name and secret_text): a SOURCE file with a word such as
`password` in its name (ChangePasswordModal.tsx) is no secret by its name; what is in it is looked at more closely instead: a
password or token as a value is refused too, beside the content rules every file meets. Everything else is as before: secrets
files (.env, passwords.txt, secrets.json, key files), this node's own lines in result-deny.txt, links."""
import re
import qnx_common as Q

WORDS = ("*credential*", "*secret*", "*token*", "*password*", "*passwd*")
SOURCE = (".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs", ".vue", ".svelte", ".css", ".scss", ".html", ".py", ".go", ".java", ".kt",
          ".cs", ".rb", ".php", ".rs", ".c", ".h", ".cpp", ".swift", ".patch", ".diff")
# the value of a key that is called so, in code. A value that is only the word itself is a label.
KEY_NAME = rb"[\w-]{0,30}(?:password|passwd|secret|token|api[_-]?key)"
VALUE = rb"(?!(?:[\w-]*(?:password|passwort|passwd|secret|token)|x+|\*+|\.+)\\?[\"'`]|[<${])[^\"'`\s\\]{6,}\\?[\"'`]"
CODE_RE = re.compile(rb"\b" + KEY_NAME + rb"[\"']?\s*[:=]\s*[\"'`]" + VALUE, re.I)


def secret_name(rel, rules):
    """The name rule that keeps a file out, or ""."""
    why = Q.denied_name(rel, rules)
    if why and rel.lower().endswith(SOURCE):
        pats = list(rules[0])
        for w in WORDS:                                  # the built-in one only: a line of result-deny.txt holds
            pats.remove(w)
        why = Q.denied_name(rel, (pats, rules[1]))
    return why


def secret_text(rel, data, rules):
    """The content rule that keeps it out, or ""."""
    why = Q.denied_text(data)
    if why or rel in rules[1]:
        return why
    return "a password or token as a value" if Q.denied_name(rel, rules) and CODE_RE.search(data) else ""


def scan_result(repo, base, head, rules, name="qnx"):
    """qnx_common.scan_change with the rule above: only a hit by the name of a source file is looked at again. What can not be
    read stays refused. Never returns content."""
    hits = []
    for rel, why in Q.scan_change(repo, base, head, rules, name):
        if why in rules[0] and not secret_name(rel, rules):
            try:
                why = secret_text(rel, Q.git_run(repo, "cat-file", "blob", "%s:%s" % (head, rel), name=name).stdout, rules)
            except Q.Refused:
                pass
        if why:
            hits.append((rel, why))
    return hits
