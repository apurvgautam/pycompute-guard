import unittest
from datetime import datetime, timezone
from fractions import Fraction
from unittest.mock import patch

from pycompute_guard.config import GuardConfig
from pycompute_guard.errors import ConfigurationError
from pycompute_guard.resources import CPUReport, MemoryReport, ResourceReport, _budget, inspect_resources
from pycompute_guard._platform import _cpu_ids, _mask_count
from pycompute_guard._linux_resources import _quota, _members, _mounts


class ResourceTests(unittest.TestCase):
    def report(self, cpu, complete=True, platform="linux-x86_64", memory=1024):
        return ResourceReport(platform=platform, observed_at=datetime.now(timezone.utc),
                              cpu=CPUReport(effective_ceiling=cpu, complete=complete),
                              memory=MemoryReport(effective_bytes=memory))

    def test_policy(self):
        for cpu, complete, platform, expected in [
            (8, True, "linux-x86_64", 7), (3.5, True, "linux-x86_64", 2),
            (0.5, True, "linux-x86_64", 1), (8, False, "linux-x86_64", 1),
            (None, False, "linux-x86_64", 1), (2048, True, "linux-x86_64", 1024),
            (64, True, "windows-x86_64", 61)]:
            with self.subTest(cpu=cpu, complete=complete, platform=platform):
                budget = _budget(self.report(cpu, complete, platform), GuardConfig()).budget
                self.assertEqual((budget.max_workers, budget.max_queue), (expected, expected*2))

    def test_manual(self):
        report = self.report(3.5, False)
        result = _budget(report, GuardConfig(max_workers=3,max_queue=0))
        self.assertEqual(result.budget.max_queue, 0)
        self.assertTrue(any(w.code=="manual_incomplete_discovery" for w in result.warnings))
        for report, config in [(report, GuardConfig(max_workers=4)),
                               (self.report(1,memory=0), GuardConfig())]:
            with self.assertRaises(ConfigurationError) as ctx:
                _budget(report, config)
            self.assertIsNone(ctx.exception.report.budget)
            with self.assertRaises(AttributeError):
                ctx.exception.report = None

    def test_native_smoke(self):
        report = inspect_resources()
        self.assertGreaterEqual(report.budget.max_workers,1)
        ids = {obs.id for obs in report.observations}
        self.assertTrue(set(report.cpu.limiting_factors) <= ids)
        self.assertTrue(set(report.memory.limiting_factors) <= ids)
        self.assertEqual(report.context,"inspection")

    def test_cpuset_and_mask(self):
        self.assertEqual(_cpu_ids("1,3-5,4"), {1,3,4,5})
        for bad in ("", "3-1", "-2", "3,","0-999999"):
            self.assertIsNone(_cpu_ids(bad))
        self.assertEqual(_mask_count(1, 3, 15, 64, 4),2)
        for group in (0,2):
            self.assertIsNone(_mask_count(group, 3, 15, 64, 4))
        self.assertIsNone(_mask_count(1, 0, 15, 64, 4))

    def test_quota(self):
        maximum = 17592186044415
        for version in ("v1","v2"):
            def parse(q,p):
                return _quota(version, f"{q} {p}" if version=="v2" else q, p, maximum)
            unlimited = "max" if version=="v2" else "-1"
            for period in ("1000","100000","1000000"):
                self.assertEqual(parse(unlimited,period),("unlimited",None))
            for period in ("0","999","1000001","1.0"):
                self.assertEqual(parse(unlimited,period)[0],"invalid")
            for q in ("1","999","0","-2","150000.0", str(maximum+1)):
                self.assertEqual(parse(q,"100000")[0],"invalid")
            self.assertEqual(parse("150000","100000"),("known",Fraction(3,2)))
            self.assertEqual(parse("1000","100000"),("known",Fraction(1,100)))
            self.assertEqual(parse(str(maximum),"100000")[0],"known")
        self.assertEqual(_quota("v2","150000 100000"),("unknown",Fraction(3,2)))

    def test_membership(self):
        m = _members("0::/example\n4:cpu,cpuacct:/other\n5:memory:/ram\n")
        self.assertEqual(str(m["cpu"]),"/other")
        self.assertEqual(str(m["unified"]),"/example")
        self.assertEqual(_members("0::/../hidden"),{})
        mount = list(_mounts(r"1 2 0:1 /a /mnt\040example rw - cgroup cgroup rw,cpu,cpuacct"))
        self.assertEqual(str(mount[0][1]), "/mnt example")

class LinuxFixtureTests(unittest.TestCase):
    def fixture(self, version="v2", threaded=False, hybrid=False, hidden=False, duplicate=False,
                malformed=False, bad_device=False, bad_topology=False):
        import tempfile
        from pathlib import Path
        from contextlib import ExitStack
        from pycompute_guard._platform import Discovery
        from pycompute_guard._linux_resources import probe

        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            base = Path(tmp)
            cpu = base / "cpu"
            mem = base / "mem"
            cpuset = base / "cpuset"
            for parent in (cpu, mem, cpuset):
                (parent / "parent" / "leaf").mkdir(parents=True)
            def put(root, name, value):
                (root / name).write_text(value)
            import os
            if not hasattr(os, "major"):
                self.skipTest("POSIX device identity fixture")
            device = f"{os.major(base.stat().st_dev)}:{os.minor(base.stat().st_dev)}"
            unified = version == "v2"
            membership = "0::/parent/leaf\n" if unified else "1:cpu,cpuacct:/parent/leaf\n2:memory:/parent/leaf\n3:cpuset:/parent/leaf\n"
            if hybrid:
                membership += "2:memory:/parent/leaf\n"
            if malformed:
                membership += "broken membership\n"
            if unified:
                mount = f"1 2 {device} / {cpu} rw - cgroup2 cgroup rw\n"
                if hidden:
                    mount = f"1 2 {device} /parent {cpu / 'parent'} rw - cgroup2 cgroup rw\n"
                if duplicate:
                    alias = base / "alias"
                    alias.symlink_to(cpu / "parent", target_is_directory=True)
                    mount += f"3 2 {device} /parent {alias} rw - cgroup2 cgroup rw\n"
                if hybrid:
                    mount += f"2 2 {device} / {mem} rw - cgroup cgroup rw,memory\n"
                for group, topology, quota in [(cpu, "domain", None),
                    (cpu/"parent", "domain threaded" if threaded else "domain", "150000 100000"),
                    (cpu/"parent"/"leaf", "threaded" if threaded else "domain", "400000 100000")]:
                    put(group, "cgroup.type", topology)
                    if quota:
                        put(group, "cpu.max", quota)
                    if not threaded or group != cpu/"parent"/"leaf":
                        put(group, "memory.max", "512" if group==cpu/"parent" else "max")
                        put(group, "memory.current", "100")
                put(cpu/"parent"/"leaf", "cpuset.cpus.effective", "1,4,6")
            else:
                mount = "\n".join(f"{i} 2 {device} / {root} rw - cgroup cgroup rw,{ctrl}" for i,(root,ctrl) in enumerate(((cpu,"cpu,cpuacct"),(mem,"memory"),(cpuset,"cpuset")),1))
                for group, quota in [(cpu,"-1"),(cpu/"parent","150000"),(cpu/"parent"/"leaf","400000")]:
                    put(group,"cpu.cfs_quota_us",quota)
                    put(group,"cpu.cfs_period_us","100000")
                for group, ids in [(cpuset,"1,4,6"),(cpuset/"parent","1,4"),(cpuset/"parent"/"leaf","1,4,6")]:
                    put(group,"cpuset.cpus",ids)
            if not unified or hybrid:
                for group, limit in [(mem,"4096"),(mem/"parent","1024"),(mem/"parent"/"leaf","2048")]:
                    put(group,"memory.limit_in_bytes",limit)
                    put(group,"memory.use_hierarchy","1")
                    put(group,"memory.usage_in_bytes","100")
                put(mem/"parent"/"leaf","memory.stat","hierarchical_memory_limit 768\n")
            if bad_device:
                mount = mount.replace(device, "0:0" if device != "0:0" else "0:1")
            if bad_topology:
                put(cpu/"parent", "cgroup.type", "domain invalid")
            real_read = __import__("pycompute_guard._platform",fromlist=["_read"])._read
            def read(path):
                if str(path)=="/proc/thread-self/cgroup": return membership
                if str(path)=="/proc/thread-self/mountinfo": return mount
                return real_read(path)
            stack.enter_context(patch("pycompute_guard._linux_resources._read",side_effect=read))
            stack.enter_context(patch("pycompute_guard._linux_resources._scheduling_evidence",return_value=(0,"0","disabled")))
            stack.enter_context(patch("pycompute_guard._linux_resources.os.sched_getaffinity",return_value={1,4,6},create=True))
            stack.enter_context(patch("pycompute_guard._linux_resources.os.SCHED_OTHER",0,create=True))
            stack.enter_context(patch("pycompute_guard._linux_resources._quota_maximum",return_value=(1<<44)-1))
            data = Discovery(host_count=8, host_memory=8192, cpu_bounds=[Fraction(8)])
            probe(data)
            return data

    def test_v2_parent(self):
        data=self.fixture()
        self.assertEqual(min(data.quotas),Fraction(3,2))
        self.assertEqual(data.memory_limit,512)
        self.assertEqual(data.allowed_count,3)
        self.assertFalse(data.cpu_complete)
        self.assertFalse(data.memory_complete)
        self.assertEqual(data.memory_headroom,412)

    def test_duplicate_mount(self):
        data = self.fixture(duplicate=True)
        self.assertEqual(min(data.quotas), Fraction(3, 2))
        self.assertGreaterEqual(data.quotas.count(Fraction(3,2)), 2)
        self.assertFalse(data.cpu_complete)

    def test_v1_and_hybrid(self):
        data=self.fixture("v1")
        self.assertEqual(min(data.quotas),Fraction(3,2))
        self.assertEqual(data.allowed_count,2)
        self.assertEqual(data.memory_limit,768)
        self.assertTrue(any(o.reason=="hierarchical_limit_disagreement" for o in data.observations))
        self.assertEqual(self.fixture(hybrid=True).memory_limit,768)

    def test_threaded_and_hidden(self):
        data=self.fixture(threaded=True)
        self.assertEqual(data.memory_limit,512)
        self.assertEqual(data.memory_usage,100)
        self.assertFalse(data.cpu_complete)
        self.assertFalse(self.fixture(hidden=True).cpu_complete)

    def test_untrusted_mapping_and_topology(self):
        for kwargs, expected in [({"malformed":True},"malformed_membership"),
                                 ({"bad_device":True},"unresolved_controller"),
                                 ({"bad_topology":True},"invalid_or_unknown_topology")]:
            with self.subTest(kwargs=kwargs):
                data = self.fixture(**kwargs)
                self.assertFalse(data.quotas)
                self.assertIsNone(data.memory_limit)
                self.assertTrue(any(o.reason==expected for o in data.observations))

    def test_denied_directory(self):
        from pathlib import Path
        from pycompute_guard._linux_resources import _views
        members = _members("0::/leaf")
        mounts = list(_mounts("1 2 0:1 / /test rw - cgroup2 cgroup rw"))
        with patch.object(Path, "is_dir",side_effect=PermissionError):
            self.assertEqual(_views(members,mounts,"cpu"),("v2",[]))

    def test_scheduling(self):
        from pycompute_guard._linux_resources import _scheduling
        with patch("pycompute_guard._linux_resources.os.SCHED_OTHER",0,create=True):
            for ext, state, expected in [("1","enabled","inapplicable"),(None,"enabled","unknown"),(None,"","unknown"),("0","enabled","fair_verified"),(None,"disabled","fair_verified")]:
                self.assertEqual(_scheduling((0,ext,state)),expected)

    def test_retry(self):
        from pycompute_guard._linux_resources import probe
        from pycompute_guard._platform import Discovery
        data=Discovery(host_count=8)
        calls = []
        def fail_then_pass(value):
            calls.append(value.allowed_count)
            value.allowed_count = 2 if len(calls)==1 else 4
            return len(calls)==2
        with patch("pycompute_guard._linux_resources._attempt",side_effect=fail_then_pass) as attempt:
            probe(data)
            self.assertEqual(attempt.call_count,2)
        self.assertEqual(calls, [None,None])
        self.assertEqual(data.allowed_count,4)

class ObservationTests(unittest.TestCase):
    def test_tied_factors(self):
        from pycompute_guard._platform import Discovery
        raw = Discovery(host_count=4, allowed_count=4, cpu_bounds=[Fraction(4),Fraction(4)], host_memory=1024)
        raw.observe("cpu.host_logical_count","os",4,"guest_or_host","os_count")
        raw.observe("cpu.allowed_count","affinity",4,"caller_thread","allowed_cpu_set")
        raw.observe("memory.host_total_bytes","os",1024,"guest_or_host","physical_total")
        with patch("pycompute_guard._platform.discover",return_value=raw):
            report=inspect_resources()
        self.assertEqual(len(report.cpu.limiting_factors),2)
        self.assertEqual(report.cpu.limiting_factors,tuple(o.id for o in report.observations if o.key.startswith("cpu.")))
        self.assertEqual(report.budget.max_workers,1)

    def test_cpu_count_fallback_and_override(self):
        from pycompute_guard._platform import Discovery, _host_count
        with patch("pycompute_guard._platform.sys.platform","linux"), patch("pycompute_guard._platform._sysconf",return_value=None), patch("pycompute_guard._platform._read",return_value=None), patch("pycompute_guard._platform.os.cpu_count",return_value=8), patch("pycompute_guard._platform.sys._xoptions",{}), patch.dict("pycompute_guard._platform.os.environ",{},clear=True):
            raw=Discovery()
            _host_count(raw)
            self.assertEqual(raw.host_count,8)
            self.assertEqual(raw.cpu_bounds,[Fraction(8)])
            with patch.dict("pycompute_guard._platform.os.environ",{"PYTHON_CPU_COUNT":"1"}):
                raw=Discovery()
                _host_count(raw)
                self.assertIsNone(raw.host_count)
                self.assertEqual(raw.cpu_bounds,[])
                self.assertEqual(raw.observations[0].status,"unknown")
                self.assertEqual(raw.observations[0].value,8)

    def test_cpu_count_sysfs(self):
        from pycompute_guard._platform import Discovery, _host_count
        with patch("pycompute_guard._platform.sys.platform","linux"), patch("pycompute_guard._platform._sysconf",return_value=None), patch("pycompute_guard._platform._read",return_value="0,2-4"), patch("pycompute_guard._platform.os.cpu_count",return_value=99):
            raw=Discovery()
            _host_count(raw)
            self.assertEqual(raw.host_count,4)
            self.assertEqual(raw.observations[0].source,"sysfs")

    def test_direct_read_permission_failure(self):
        from pathlib import Path
        from pycompute_guard._platform import _read
        with patch.object(Path,"open",side_effect=PermissionError):
            self.assertIsNone(_read(Path("/unreadable")))
