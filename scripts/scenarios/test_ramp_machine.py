"""storm/ramp.py's figures: of the load machine (which part is CPU, which is the disk; a made-up /proc), and the
delay of a write. No stack."""
import pathlib, sys, tempfile, unittest

import zb
sys.path.insert(0, str(zb.ROOT / "storm"))
import ramp


def proc(root, stat, cpu=None, io=None):
    root.mkdir(exist_ok=True)
    (root / "stat").write_text("cpu  " + " ".join(map(str, stat)) + " 0 0\ncpu0 1 1 1 1 1 1 1 1 0 0\n")
    (root / "meminfo").write_text("MemTotal: 64000000 kB\nMemAvailable:   20480000 kB\n")
    (root / "loadavg").write_text("104.00 90.00 80.00 3/900 1\n")
    if cpu is not None:
        (root / "pressure").mkdir(exist_ok=True)
        for name, total in (("cpu", cpu), ("io", io)):
            (root / "pressure" / name).write_text(f"some avg10=0.00 avg60=0.00 avg300=0.00 total={total}\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=7\n")
    return ramp.counters(root)


class DelayTests(unittest.TestCase):
    # ten writes a second, each 0.14 s on the way: the change seen first after a write is the previous one
    sent = [i / 10 for i in range(100)]

    def test_writes_closer_than_their_delay(self):
        got = ramp.delays(self.sent, self.sent[20:], [(w + .14, 1) for w in self.sent])
        self.assertEqual((len(got), {round(d, 2) for d in got}), (80, {.14}))

    def test_several_changes_at_once(self):
        got = ramp.delays(self.sent, self.sent, [(self.sent[i + 4] + .14, 5) for i in range(0, 100, 5)])
        self.assertEqual({round(d, 2) for d in got}, {.14, .24, .34, .44, .54})

    def test_a_client_that_joined_in_the_middle(self):
        got = ramp.delays(self.sent, self.sent, [(w + .14, 1) for w in self.sent[50:]])
        self.assertEqual((got.count(None), {round(d, 2) for d in got if d is not None}), (50, {.14}))


class MachineTests(unittest.TestCase):
    def test_disk_waits_are_not_cpu(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d) / "proc"
            # user nice system idle iowait irq softirq steal: of 1,000 ticks, 200 busy, 500 idle, 250 on the disk, 50 taken
            before = proc(root, [100, 0, 100, 1000, 100, 0, 0, 0], cpu=1_000_000, io=5_000_000)
            now = proc(root, [220, 0, 170, 1500, 350, 0, 10, 50], cpu=1_500_000, io=14_000_000)
            line = ramp.machine_line(root, before, now, 10)
        self.assertEqual(dict(zip(ramp.MACHINE[2:], line, strict=True)), {"cpu_pct": 20.0, "disk_idle_pct": 25.0, "steal_pct": 5.0, "cpu_wait_pct": 5.0,
                                                                         "disk_wait_pct": 90.0, "free_mb": 20000, "load": 104.0})

    def test_a_kernel_without_pressure_leaves_the_waits_empty(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d) / "proc"
            before = proc(root, [0] * 8)
            line = ramp.machine_line(root, before, proc(root, [10, 0, 0, 90, 0, 0, 0, 0]), 10)
        self.assertEqual((line[0], line[3], line[4]), (10.0, "", ""))
