#!/usr/bin/env python3
"""Writes without clients: the hub's write path alone, past what a machine full of replicas can ask of it.

    send.py ids --rate 2000,4000,8000 --seconds 30 --tenants 200

Each process is ingress_load.py over some of the enrolled identities: it publishes as a client does (the same subject,
message ID and body, one connection per device) and waits for every verdict, with no replica and no outbox. With --ordered
a device sends a parent and its child at once, each naming the device's newest unanswered write and applied after it, as
the client libraries do by default; a foreign key refuses a child that comes first (storm/README.md). Without, a device's writes are independent. So it says what the hub holds, and nothing about exactness: that is ramp.py's. Ends at the first rate
not held: fewer writes answered than asked, a refusal, a missing verdict, or 99 % of the verdicts later than --max-verdict.
"""
import argparse, json, pathlib, subprocess, sys

HERE = pathlib.Path(__file__).resolve().parent


def total(parts, rate, max_verdict):
    """One rate's line from each process's result; `held` empty when it was, else why not."""
    one = [p["phase1"] for p in parts]
    verdicts = {}
    for p in one:
        for k, n in p["verdicts"].items():
            verdicts[k] = verdicts.get(k, 0) + n
    sent, answered = sum(p["sent"] for p in one), sum(verdicts.values())
    r = {"rate": rate, "sent": sent, "sent_s": round(sent / max(p["sent_s"] for p in parts)), "verdicts": verdicts,
         "answered_s": round(answered / max(max(p["answered_s"] for p in parts), 0.01)),
         # across processes the percentiles cannot be merged: the median one's median, the worst one's tail
         "p50_ms": sorted(p["ack_p50_ms"] or 0 for p in one)[len(one) // 2], "p99_ms": max(p["ack_p99_ms"] or 0 for p in one),
         "max_ms": max(p.get("ack_max_ms") or 0 for p in one), "resent": sum(p.get("resent", 0) for p in parts),
         "errors": sum(p["publish_errors"] for p in one), "unanswered": sum(p["unverdicted"] for p in parts)}
    why = [w for bad, w in (
        (r["sent_s"] < 0.95 * rate, "the senders did not reach the rate"), (r["answered_s"] < 0.95 * r["sent_s"], "answered slower than sent"),
        (set(verdicts) - {"accepted"}, "refused writes"), (r["errors"], "publish errors"), (r["unanswered"], "writes without a verdict"),
        (r["p99_ms"] > max_verdict * 1000, "late verdicts")) if bad]
    return {**r, "chained": sum(p.get("chained", 0) for p in parts), "not_held": why}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("ids", type=pathlib.Path)
    ap.add_argument("--rate", default="2000,4000,8000,12000,16000,20000")
    ap.add_argument("--seconds", type=float, default=30)
    ap.add_argument("--tenant", default="ramp"); ap.add_argument("--tenants", type=int, default=1)
    ap.add_argument("--processes", type=int, default=16)
    ap.add_argument("--max-verdict", type=float, default=2, help="seconds")
    ap.add_argument("--ordered", action="store_true")
    ap.add_argument("--late-parent", type=float, default=0, help="seconds: ingress_load.py's")
    ap.add_argument("--resend", type=float, default=0, help="for a run in which services are killed: ingress_load.py's")
    ap.add_argument("--devices", type=int, default=0, help="only the first ones: the others are left to follow.py")
    ap.add_argument("--keep-on", action="store_true", help="try the higher rates all the same")
    a = ap.parse_args()
    per = (a.devices or len(list(a.ids.glob("*.identity")))) // a.processes
    if not per:
        ap.error("fewer identities than processes")
    for rate in map(float, a.rate.split(",")):
        ps = [subprocess.Popen([sys.executable, str(HERE / "ingress_load.py"), "--identities", str(a.ids), "--variant", "zb1",
                                "--offset", str(k * per), "--count", str(per), "--tenant", a.tenant, "--tenants", str(a.tenants),
                                "--rate", str(rate / a.processes), "--seconds", str(a.seconds), "--resend", str(a.resend), "--late-parent", str(a.late_parent), *(["--ordered"] if a.ordered else [])], stdout=subprocess.PIPE, text=True) for k in range(a.processes)]
        outs = [p.communicate()[0] for p in ps]
        if any(p.returncode for p in ps):
            sys.exit("a sender failed: its error is above")
        r = total([json.loads(o.splitlines()[-1]) for o in outs], rate, a.max_verdict)
        print(json.dumps(r), flush=True)
        if r["not_held"] and not a.keep_on:
            sys.exit(f"not held: {rate:g}/s ({', '.join(r['not_held'])})")


if __name__ == "__main__":
    main()
