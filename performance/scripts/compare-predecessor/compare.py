"""Compares the speed of `dfs` with the predecessor on Windows.

    python compare.py --dfs DFS.EXE --predecessor RELEASE_DIR --work DIR [--repo-base DIR]
                      --small COUNT --large COUNT --rounds N --out RESULTS.jsonl

The workloads and the procedure are described in
../../notes/2026-12-30-julius-comparison-with-predecessor-plan.md. --work must not exist: the script
creates it for the source, the mount points and the restored files, and deletes it at the end.
--repo-base is where the repositories go, by default below --work. It must not exist either.

Every measured step adds one JSON line to --out. "seconds" ends when the program is done, "durable"
when the written files are also flushed to the device.
"""
import argparse, ctypes, json, os, shutil, subprocess, sys, time
from ctypes import wintypes

SMALL, LARGE, BLOCK = 30_000, 10_485_760, 1 << 20
K = ctypes.WinDLL("kernel32", use_last_error=True)
K.CreateFileW.restype = wintypes.HANDLE
K.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
                          wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
K.CloseHandle.argtypes = K.FlushFileBuffers.argtypes = [wintypes.HANDLE]
GENERIC_READ, GENERIC_WRITE, NO_BUFFERING = 1 << 31, 1 << 30, 1 << 29
SHARE_ALL, OPEN_EXISTING = 7, 3
# Processes started from Git Bash can inherit "ignore Ctrl+C". The mounts are ended with Ctrl+C.
K.SetConsoleCtrlHandler(None, 0)
CTRL_C = ("import ctypes,sys,time;k=ctypes.windll.kernel32;k.FreeConsole();"
          "a=k.AttachConsole(int(sys.argv[1]));k.SetConsoleCtrlHandler(None,1);"
          "b=k.GenerateConsoleCtrlEvent(0,0);time.sleep(.2);sys.exit(0 if a and b else 9)")


def files(root):
    return [os.path.join(d, f) for d, _, names in os.walk(root) for f in names]


def with_handle(path, access, flags, action=None):
    handle = K.CreateFileW(path, access, SHARE_ALL, None, OPEN_EXISTING, flags, None)
    if handle == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        if action and not action(handle):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        K.CloseHandle(handle)


def flush(root):
    for f in files(root):
        with_handle(f, GENERIC_WRITE, 0, K.FlushFileBuffers)


def evict(root):
    """Opening a file unbuffered removes its pages from the Windows cache."""
    for f in files(root):
        with_handle(f, GENERIC_READ, NO_BUFFERING)


def read_all(root):
    count = size = 0
    for f in files(root):
        with open(f, "rb", buffering=0) as h:
            while block := h.read(BLOCK):
                size += len(block)
        count += 1
    return count, size


def make_source(root, count, size, per_dir):
    for i in range(count):
        d = os.path.join(root, f"d{i // per_dir:03}")
        if i % per_dir == 0:
            os.makedirs(d)
        with open(os.path.join(d, f"f{i:05}"), "wb") as h:
            h.write(os.urandom(size))
    flush(root)


class Program:
    def __init__(self, work):
        self.work, self.log = work, os.path.join(work, "log", self.name)
        os.makedirs(self.log)

    def run(self, *args):
        with open(os.path.join(self.log, "commands.txt"), "ab") as out:
            code = subprocess.run([*self.base, *args], stdin=subprocess.DEVNULL, stdout=out,
                                  stderr=out, cwd=self.work).returncode
        if code:
            raise RuntimeError(f"{self.name} {args}: exit code {code}, see {out.name}")

    def mount(self, repo, write):
        point, temp = os.path.join(self.work, "mnt"), os.path.join(self.work, "temp")
        os.makedirs(temp, exist_ok=True)
        self.mount_log = os.path.join(self.log, f"mount-{time.time_ns()}.txt")
        info = subprocess.STARTUPINFO()
        info.dwFlags, info.wShowWindow = subprocess.STARTF_USESHOWWINDOW, 0
        start = time.perf_counter()
        with open(self.mount_log, "wb") as out:
            self.process = subprocess.Popen(
                self.mount_command(repo, point, temp, write), stdin=subprocess.DEVNULL, stdout=out,
                stderr=out, cwd=self.work, startupinfo=info,
                creationflags=subprocess.CREATE_NEW_CONSOLE)
        while True:
            try:
                os.listdir(point)
                return point, time.perf_counter() - start
            except OSError:
                if self.process.poll() is not None or time.perf_counter() - start > 60:
                    self.process.kill()
                    raise RuntimeError(f"{self.name}: no mount, see {self.mount_log}")
                time.sleep(.05)

    def unmount(self):
        def ctrl_c():
            subprocess.Popen([sys.executable, "-c", CTRL_C, str(self.process.pid)])
        ctrl_c()
        start, again = time.perf_counter(), self.second_ctrl_c
        while self.process.poll() is None:
            if again and b"has been stopped" in open(self.mount_log, "rb").read():
                ctrl_c()
                again = False
            if time.perf_counter() - start > 900:
                self.process.kill()
                raise RuntimeError(f"{self.name}: the mount does not end, see {self.mount_log}")
            time.sleep(.05)


class Dfs(Program):
    name, second_ctrl_c = "dfs", False

    def __init__(self, work, exe):
        super().__init__(work)
        self.exe = self.base = [exe]

    def create(self, repo): self.run("create-repo", "--repository", repo)
    def list(self, repo): self.run("list", "--repository", repo, "/")
    def ingest(self, repo, src): self.run("ingest", "--repository", repo, src, "/+a")
    def again(self, repo, src):
        self.run("ingest", "--repository", repo, "--reference", "/a", src, "/+b")
    def restore(self, repo, out): self.run("restore", "--repository", repo, "/a", out)
    def mount_command(self, repo, point, temp, write):
        return [*self.exe, "mount", "--repository", repo,
                *(["--read-write", "--spill-directory", temp] if write else []), point]


class Predecessor(Program):
    # The first Ctrl+C only stops the file system. The second one ends Java, whose shutdown hook
    # stores what is still waiting and closes the database.
    name, second_ctrl_c = "predecessor", True

    def __init__(self, work, release):
        super().__init__(work)
        self.java = [os.path.join(release, r"jre\bin\java.exe"), f"-DLOG_BASE={self.log}"]
        self.path = ["-cp", rf"{release}\lib\*;{release}\lib-h2\*"]
        self.base = [*self.java, "-Xmx256m", *self.path, "dedup.fsc"]

    def create(self, repo):
        os.mkdir(repo)
        self.run(f"repo={repo}", "init")
    def list(self, repo): self.run(f"repo={repo}", "list", "/")
    def ingest(self, repo, src): self.run(f"repo={repo}", "backup", src, "/?a")
    def again(self, repo, src):
        self.run(f"repo={repo}", "backup", src, "/?b", "reference=/a")
    def restore(self, repo, out): self.run(f"repo={repo}", "restore", "/a", out)
    def mount_command(self, repo, point, temp, write):
        return [*self.java, "-Xmx512m", "-Dfile.encoding=UTF-8",
                "-Dlogback.configurationFile=logback-server.xml", *self.path, "dedup.mount",
                f"repo={repo}", f"mount={point}", f"temp={temp}", "dbBackup=false",
                f"readOnly={str(not write).lower()}"]


def walk(root):
    count, stack = 0, [root]
    while stack:
        with os.scandir(stack.pop()) as entries:
            for e in entries:
                if e.is_dir(): stack.append(e.path)
                else: count += e.stat().st_size > 0
    return count


def one_program(program, source, count, size, repo_base, work, record):
    repo, out = os.path.join(repo_base, "repo"), os.path.join(work, "out")
    total = count * size

    def timed(step, action, written):
        start = time.perf_counter()
        action()
        done = time.perf_counter()
        flush(written)
        record(program.name, step, done - start, time.perf_counter() - start)

    def expect(what, got, wanted):
        if got != wanted:
            raise RuntimeError(f"{program.name} {what}: {got} instead of {wanted}")

    os.makedirs(repo_base, exist_ok=True)
    program.create(repo)
    flush(repo)
    expect("source", read_all(source), (count, total))
    timed("0 command start, list an empty repository", lambda: program.list(repo), repo)
    timed("1 first import", lambda: program.ingest(repo, source), repo)
    timed("2 repeated import", lambda: program.again(repo, source), repo)

    evict(repo)
    os.mkdir(out)
    timed("5 restore", lambda: program.restore(repo, out), out)
    restored = {os.path.basename(f): f for f in files(out)}
    expect("restored files", len(restored), count)
    for f in files(source):
        with open(f, "rb") as a, open(restored[os.path.basename(f)], "rb") as b:
            expect(f"content of {f}", a.read() == b.read(), True)
    shutil.rmtree(out)

    evict(repo)
    point, started = program.mount(repo, False)
    try:
        record(program.name, "0 mount start, read-only", started)
        tree = os.path.join(point, "a")
        for step in ("4a browse, first time", "4b browse, again"):
            start = time.perf_counter()
            seen = walk(tree)
            record(program.name, step, time.perf_counter() - start)
            expect(step, seen, count)
        start = time.perf_counter()
        got = read_all(tree)
        record(program.name, "3b read through the mount", time.perf_counter() - start)
        expect("read through the mount", got, (count, total))
    finally:
        program.unmount()
    shutil.rmtree(repo)

    program.create(repo)
    flush(repo)
    read_all(source)
    point, started = program.mount(repo, True)
    try:
        start = time.perf_counter()
        for d in sorted(os.listdir(source)):
            os.mkdir(os.path.join(point, d))
            for f in sorted(os.listdir(os.path.join(source, d))):
                with (open(os.path.join(source, d, f), "rb", buffering=0) as a,
                      open(os.path.join(point, d, f), "wb", buffering=0) as b):
                    while block := a.read(BLOCK):
                        b.write(block)
        copied = time.perf_counter() - start
    finally:
        program.unmount()
    ended = time.perf_counter() - start
    flush(repo)
    durable = time.perf_counter() - start
    record(program.name, "3a write through the mount, copy only", copied)
    record(program.name, "3a write through the mount, with unmount", ended, durable)
    evict(repo)
    os.mkdir(out)
    if program.name == "dfs":
        program.run("restore", "--repository", repo, "/d000", out)
    else:
        program.run(f"repo={repo}", "restore", "/d000", out)
    first = os.path.join(source, "d000")
    got = {os.path.basename(f): open(f, "rb").read() for f in files(out)}
    expect("content written through the mount", got,
           {f: open(os.path.join(first, f), "rb").read() for f in os.listdir(first)})
    shutil.rmtree(out)
    shutil.rmtree(repo)


def main():
    p = argparse.ArgumentParser()
    for name in ("dfs", "predecessor", "work", "out"):
        p.add_argument(f"--{name}", required=True, type=os.path.abspath)
    p.add_argument("--repo-base", type=os.path.abspath)
    for name in ("small", "large", "rounds"):
        p.add_argument(f"--{name}", required=True, type=int)
    a = p.parse_args()
    repo_base = a.repo_base or os.path.join(a.work, "repos")
    for d in (a.work, repo_base):
        if os.path.exists(d):
            sys.exit(f"{d} exists already")
    os.makedirs(a.work)
    programs = [Dfs(a.work, a.dfs), Predecessor(a.work, a.predecessor)]
    sets = [s for s in (("small", a.small, SMALL, 100), ("large", a.large, LARGE, 10)) if s[1]]
    with open(a.out, "a", encoding="utf-8") as out:
        for name, count, size, per_dir in sets:
            source = os.path.join(a.work, f"src-{name}")
            make_source(source, count, size, per_dir)
            for round_ in range(1, a.rounds + 1):
                def record(program, step, seconds, durable=None):
                    line = dict(data=name, count=count, size=size, round=round_, program=program,
                                step=step, seconds=round(seconds, 3),
                                durable=durable and round(durable, 3))
                    out.write(json.dumps(line) + "\n")
                    out.flush()
                for program in programs if round_ % 2 else reversed(programs):
                    start = time.perf_counter()
                    one_program(program, source, count, size, repo_base, a.work, record)
                    print(f"{name} {round_} {program.name}: {time.perf_counter() - start:.0f} s",
                          flush=True)
            shutil.rmtree(source)
    # Only reached without an error: the logs and the state of a failed run stay for a look.
    shutil.rmtree(a.work)
    if os.path.exists(repo_base):
        os.rmdir(repo_base)


if __name__ == "__main__":
    main()
