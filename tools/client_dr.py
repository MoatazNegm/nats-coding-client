#!/usr/bin/env python3
"""client_dr: (1.4.0) which master may a client follow (plan "NATS master DR", section 8).

A tenant may have a standby master besides its primary. The client's key file still names ONE master key, the
primary's. The standby's key reaches the client only in a DELEGATION NOTE that the primary signs
({"standby_public_key": UKEY, "serial": N}, kind "delegation", cid "master"). The broker hands the latest note out
in its answer to every announce and sends it down at once when the primary signs a new one
(qnx.c.<cid>.down.delegation). The client keeps the note with the highest serial (delegation.json in its state
directory) and then takes a task or a notice that the standby signed (cid "standby") exactly as one of the primary.
A note with an empty key revokes the standby.
(client 1.6.5) With no note (or an expired one), the client follows the standby key that the broker names in its
answer to every announce (broker 1.4.2): the broker holds a tenant's standby key only from the primary's own signed
request or from the broker's owner, so an active standby is followed exactly like the primary even when the primary
never signed a note (it may be down for good). A valid note still wins, a revoking one too. With neither, nothing the
standby signs is taken: not_delegated."""
import os
from qnx_common import Refused, open_env, read_json, valid_pub, write_json

FILE = "delegation.json"
BROKER_FILE = "standby-broker.json"                        # (1.6.5) the standby key the broker names
KIND = "delegation"


def _check(env, primary):
    d = open_env(env, primary, kind=KIND, cid="master")   # the primary's signature, expiry (no replay: kept and reused)
    if not isinstance(d, dict) or set(d) != {"standby_public_key", "serial"} or not isinstance(d["serial"], int) or \
            isinstance(d["serial"], bool) or (d["standby_public_key"] and not valid_pub(str(d["standby_public_key"]))):
        raise Refused("bad_delegation")
    return d


def take(state_dir, primary, env):
    """Keep a delegation note when it is the primary's and newer than the one kept. True when it was kept."""
    d = _check(env, primary)
    path = os.path.join(state_dir, FILE)
    old = read_json(path) or {}
    try:
        old_serial = _check(old, primary)["serial"] if old else 0
    except Refused:
        old_serial = 0                                     # an expired or damaged note gives way to any valid one
    if d["serial"] <= old_serial:
        return False
    write_json(path, env)
    return True


def take_broker(state_dir, pub):
    """(1.6.5) Keep the standby key the broker named ("" when it names none). True when it changed."""
    pub = pub if isinstance(pub, str) and (pub == "" or valid_pub(pub)) else None
    if pub is None:
        return False
    path = os.path.join(state_dir, BROKER_FILE)
    if (read_json(path) or {}).get("standby_public_key") == pub:
        return False
    write_json(path, {"standby_public_key": pub})
    return True

def standby_key(state_dir, primary):
    """The standby's key: the one the primary named in the kept note (a note with no key: revoked, ""); with no valid
    note, the one the broker names (1.6.5); else ""."""
    env = read_json(os.path.join(state_dir, FILE))
    if env:
        try:
            return _check(env, primary)["standby_public_key"] or ""
        except Refused:
            pass                                           # an expired or damaged note: as if there were none
    pub = (read_json(os.path.join(state_dir, BROKER_FILE)) or {}).get("standby_public_key", "")
    return pub if isinstance(pub, str) and valid_pub(pub) else ""


def signer_of(state_dir, primary, env):
    """(public key, cid) to open a master's envelope with: the primary's for cid "master", the delegated standby's
    for cid "standby". Refused not_delegated for the standby with no valid note."""
    cid = env.get("cid") if isinstance(env, dict) else None
    if cid == "standby":
        pub = standby_key(state_dir, primary)
        if not pub:
            raise Refused("not_delegated", "no valid delegation note of the primary, and no broker, names the standby")
        return pub, "standby"
    return primary, "master"
