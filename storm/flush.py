"""How long the disk flushes of nats-server and PostgreSQL take. On the hub, as root, with bpftrace (compose-hub.sh flush):

  python3 -I -u - SECONDS < flush.py

Every 10 s, a line per program: flushes a second, how long each took, and how many were under way on average.
A message NATS acknowledged is safe after about sync_interval plus two flushes: CONFIRM_HOLD_MS must stay above that."""
import subprocess, sys, time

PROBE = r'''
tracepoint:syscalls:sys_enter_fsync, tracepoint:syscalls:sys_enter_fdatasync /comm == "nats-server" || comm == "postgres"/ { @t[tid] = nsecs; }
tracepoint:syscalls:sys_exit_fsync, tracepoint:syscalls:sys_exit_fdatasync /@t[tid]/ { printf("%s %d\n", comm, (nsecs - @t[tid]) / 1000); delete(@t[tid]); }
interval:s:1 { printf("tick 0\n"); }
END { clear(@t); }
'''


def line(took, seconds):
    if not took:
        return "none"
    took = sorted(took)
    p = [took[min(len(took) - 1, int(len(took) * q))] / 1000 for q in (.5, .95, .99, 1)]
    return (f"{len(took) / seconds:.0f}/s, median {p[0]:.1f} ms, p95 {p[1]:.1f}, p99 {p[2]:.1f}, slowest {p[3]:.1f}, "
            f"{sum(took) / 1e6 / seconds:.2f} at once")


def main(seconds):
    p = subprocess.Popen(["bpftrace", "-B", "line", "-e", PROBE], stdout=subprocess.PIPE, text=True)
    now, every = {"nats-server": [], "postgres": []}, {"nats-server": [], "postgres": []}
    ticks = 0
    for l in p.stdout:
        who, us = (l.split() + ["", ""])[:2]
        if who == "tick":
            ticks += 1
            if ticks % 10 == 0:
                print(time.strftime("%H:%M:%S", time.gmtime()), " · ".join(f"{k}: {line(v, 10)}" for k, v in now.items()), flush=True)
                for k, v in now.items():
                    every[k] += v
                    v.clear()
            if ticks >= seconds:
                p.terminate()
                break
        elif who in now:
            now[who].append(int(us))
    for k, v in now.items():
        every[k] += v
    if not ticks:
        sys.exit("bpftrace saw nothing (root? tracefs?)")
    print(f"all {ticks} s", " · ".join(f"{k}: {line(v, ticks)}" for k, v in every.items()))


main(int(sys.argv[1]))
