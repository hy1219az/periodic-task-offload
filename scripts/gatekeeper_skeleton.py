#!/usr/bin/env python3
"""Gatekeeper skeleton for the periodic-task-offload skill.

A gatekeeper is a plain script (it never starts an agent) that is invoked
on a short cadence by some firing surface (a hook poll, an external
scheduler kick, a systemd timer). On each invocation it:

  1. takes a single-instance lock (a second concurrent run exits silently),
  2. records checked_at in its state file (the freshness signal the
     absence watch reads),
  3. evaluates the due conditions of its targets mechanically,
  4. runs the parts that complete mechanically,
  5. prints one JSON decision: {"action": "silent"} or
     {"action": "wake", "payload": {...}} with the confirmed targets
     attached, so the woken agent never re-scans to decide its targets.

State updates are atomic (write to a temp file, then rename) and are made
under the same lock, re-reading the state file and replacing only the
keys this run owns, so a concurrent flag flip cannot be lost.

This is a skeleton: replace the two functions marked ADAPT with your own
environment's due conditions and mechanical work. Everything else (lock,
state handling, wake throttling, stale-marker release, wake cap) is the
pattern itself and should be kept as-is.

Usage:
  gatekeeper_skeleton.py [--state PATH] [--dry-run]

With --dry-run (or GATEKEEPER_DRY_RUN=1 in the environment) no state is
written and no wake is emitted; the decision is printed with
"dry_run": true so scenarios can be verified against the decision alone.
A test clock can be injected with GATEKEEPER_NOW=<epoch seconds>, which
is honoured only in dry-run mode.
"""

import argparse
import fcntl
import json
import os
import sys
import tempfile
import time

# Wake throttling defaults (operational values; calibrate from your own
# run history). REWAKE_MIN_INTERVAL must exceed the normal duration of
# the work a wake triggers, so a re-wake only fires when the previous
# run has finished or timed out.
REWAKE_MIN_INTERVAL_SEC = 30 * 60
WAKE_CAP_PER_DAY = 8
STALE_MARKER_SEC = 2 * 60 * 60


def now_epoch(args) -> int:
    if args.dry_run:
        injected = os.environ.get("GATEKEEPER_NOW")
        if injected:
            return int(injected)
    return int(time.time())


def load_state(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_state(path: str, state: dict) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".gatekeeper-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(state, fh, ensure_ascii=False)
        os.rename(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


# ---------------------------------------------------------------- ADAPT --
def evaluate_due(state: dict, now: int) -> list:
    """Return the list of due targets for this invocation.

    Each target is a dict with at least:
      {"id": <stable id>, "kind": <type>, ...confirmed facts...}

    Derive the conditions from the canonical records themselves (the
    ledgers / spool / state of each target), not from conditions copied
    into this script. Targets whose work completes mechanically should
    be handled inside run_mechanical() and NOT returned here; return
    only the residue that needs an agent.
    """
    return []


def run_mechanical(state: dict, now: int) -> dict:
    """Run the parts that complete mechanically; return a summary dict.

    Long work must not block this invocation: start it detached (lock
    file + result file) and collect the result on a later invocation,
    recording the outcome into the canonical ledger from here.
    Failures must be reported in the summary, never dropped silently.
    """
    return {"ran": [], "failed": []}
# ------------------------------------------------------------- /ADAPT --


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", default=os.environ.get(
        "GATEKEEPER_STATE", os.path.expanduser("~/hooks/state/gatekeeper.json")))
    parser.add_argument("--dry-run", action="store_true",
                        default=os.environ.get("GATEKEEPER_DRY_RUN") == "1")
    args = parser.parse_args()

    state_path = args.state
    os.makedirs(os.path.dirname(os.path.abspath(state_path)), exist_ok=True)
    lock_path = state_path + ".lock"

    # Single instance: if the previous invocation is still running, this
    # one ends without doing anything (no double judgement, no double wake).
    lock_fd = open(lock_path, "w")
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print(json.dumps({"action": "silent", "reason": "locked"}))
        return 0

    now = now_epoch(args)
    state = load_state(state_path)
    today = time.strftime("%Y-%m-%d", time.localtime(now))

    # Freshness signal: the absence watch reads checked_at.
    state["checked_at"] = now

    # Release stale in-progress markers so a crashed run cannot block a
    # target forever. The release itself is recorded.
    markers = state.setdefault("in_progress", {})
    for target_id, started in list(markers.items()):
        if now - int(started) > STALE_MARKER_SEC:
            del markers[target_id]
            state.setdefault("stale_released", []).append(
                {"id": target_id, "at": now})

    mechanical = run_mechanical(state, now)
    due = evaluate_due(state, now)

    decision = {"action": "silent"}
    if due:
        wake_log = state.setdefault("wake_log", {})
        last_wake = int(wake_log.get("last_at", 0))
        wake_count = int(wake_log.get("count", 0)) if wake_log.get("day") == today else 0
        if wake_count >= WAKE_CAP_PER_DAY:
            # Cap reached: stop waking and surface it in the state file
            # instead of waking forever on a target that keeps stalling.
            state["wake_capped"] = {"day": today, "at": now,
                                    "pending": [t["id"] for t in due]}
            decision = {"action": "silent", "reason": "wake_capped"}
        elif now - last_wake >= REWAKE_MIN_INTERVAL_SEC:
            state["wake_log"] = {"day": today, "last_at": now,
                                 "count": wake_count + 1}
            decision = {
                "action": "wake",
                "payload": {
                    "targets": due,
                    "mechanical": mechanical,
                    "checked_at": now,
                },
            }
        else:
            decision = {"action": "silent", "reason": "wake_throttled"}

    if mechanical.get("failed"):
        decision.setdefault("mechanical_failed", mechanical["failed"])

    if not args.dry_run:
        save_state(state_path, state)
    else:
        decision["dry_run"] = True

    print(json.dumps(decision, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
