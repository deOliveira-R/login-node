"""job_runner: the part of a job that runs on the machine doing the work.

`job` puts a spec beside the job root (ROOT.spec.json), runs this file there,
and collects ROOT.result.json and ROOT.out.tar.gz afterwards. On Colab it is
executed inside the session's kernel (`colab exec -f`), locally as a script.

The stages are: check the machine, restore the caches, clone the repository
at the revision, apply the patch, copy in the datasets, run the setup
commands, run the command or the script, save the caches. The first stage that fails ends
the job with its exit code. Whatever the commands write under $JOB_OUT comes
back to the node.

A cache is one archive of the paths a job named, kept between jobs: in the
job bucket when the node has one configured (the runtime then fetches and
stores it itself, at the speed of Google's network), otherwise on the node.
A job may use several, each with its own key: a small one for a toolchain,
one per build profile. Paths are relative to the work directory (the checkout
is `src`) or absolute, and are restored to the same absolute place. When the
checkout itself is cached, the clone stage becomes a fetch and a checkout in
the restored tree, which touches only the files that changed: build tools
that compare modification times (cargo, make) then rebuild exactly those, as
on a developer's machine. Caching a build directory without its checkout
pairs old build products with freshly dated sources and rebuilds everything.

A dataset is a named archive in the bucket, unpacked at a path after the
clone: input files a clone does not carry. Jobs only read it, except the one
asked to store it (`data_save`), which archives a directory after its command
succeeded.

Each setup command runs under `bash -e -o pipefail`, so it stops at a failing
command. Bash does not count a failure on the left of `&&` or `||`: a step
that must succeed belongs in a setup command of its own, or on its own line.
"""
import hashlib, json, os, platform, queue, re, resource, shutil, signal, subprocess, tarfile, threading, time, urllib.parse
from pathlib import Path

CHUNK = 64 << 20         # a cache kept on the node travels in pieces: one large transfer to or from a runtime times out
TIMED_OUT = 124          # the exit code `timeout` uses, for a job stopped by its time cap
WRONG_MACHINE = 75       # EX_TEMPFAIL: the machine is not the kind the job required
CAP_LOOK = float(os.environ.get("JOB_CAP_LOOK", 10))          # seconds between looks for a raised time cap
CLONE_PAUSES = [float(each) for each in os.environ.get("JOB_CLONE_PAUSES", "10,30,60").split(",") if each]      # seconds before each further try of a clone the network failed
# What git says when the network or the host failed, and what it says when the job asked for something that is not
# there or not allowed: the second is never tried again, whatever else is said with it.
NETWORK_FAULT = re.compile(r"unable to access|RPC failed|early EOF|unexpected disconnect|hung up unexpectedly|[Cc]onnection (reset|timed out|refused|closed)"
                           r"|Could not resolve host|[Tt]imed? ?out|returned error: (5\d\d|408|429)")
OWN_FAULT = re.compile(r"not found|could not read Username|Authentication failed|Permission denied|not our ref|couldn't find remote ref|returned error: 4(?!08|29)\d\d")
PULSE_MINUTES = float(os.environ.get("JOB_PULSE_MINUTES", 5))
POOL_LOOK = float(os.environ.get("JOB_POOL_LOOK", 60))         # seconds between two looks for tasks of a shared queue, when there was none
POOL_SILENT = float(os.environ.get("JOB_POOL_SILENT", 900))    # a bucket that says nothing for so long ends a runtime that has nothing to do
# What a notebook kernel sets for itself and a job's own Python must not inherit: a plotting
# backend that only exists in the kernel's environment, and the kernel's module path.
KERNEL_VARIABLES = re.compile(r"MPLBACKEND|PYTHONPATH|PYTHONWARNINGS|JPY_.*|PYDEVD_.*")


def text(path: str) -> str:
    try:
        return Path(path).read_text()
    except OSError:
        return ""


def machine() -> dict:
    cpuinfo, release = text("/proc/cpuinfo"), text("/etc/os-release")
    model = next((line.split(":", 1)[1].strip() for line in cpuinfo.splitlines() if line.startswith("model name")), platform.processor())
    name = next((line.split("=", 1)[1].strip('"') for line in release.splitlines() if line.startswith("PRETTY_NAME=")), platform.platform())
    memory = next((int(line.split()[1]) // 1024 for line in text("/proc/meminfo").splitlines() if line.startswith("MemTotal")), None)
    physical = {(block.split("physical id")[1].split("\n")[0], block.split("core id")[1].split("\n")[0])
                for block in cpuinfo.split("\n\n") if "physical id" in block and "core id" in block}
    facts = {"cpu_model": model, "cores": os.cpu_count(), "physical_cores": len(physical) or None,
             "threads_per_core": (os.cpu_count() or 0) // len(physical) if physical else None,
             "memory_mb": memory, "os": name, "kernel": platform.release(), "arch": platform.machine(),
             "python": platform.python_version()}
    if shutil.which("nvidia-smi"):
        listed = subprocess.run(["nvidia-smi", "--query-gpu=name,memory.total", "--format=csv,noheader"], capture_output=True, text=True)
        facts["gpus"] = [line.strip() for line in listed.stdout.splitlines() if line.strip()]
    return facts


class Sampler(threading.Thread):
    """How full the machine got while the job ran: the least memory left and the highest load."""

    def __init__(self, root: Path, out: Path):
        super().__init__(daemon=True)
        self.stop, self.least_available, self.highest_load = threading.Event(), None, 0.0
        self.root, self.out, self.rounds = root, out, 0

    def listing(self) -> None:
        """What the job has written so far, for `job peek`: one line per file, with its size and age."""
        lines = []
        for path in sorted(self.out.rglob("*")):
            try:
                if path.is_file():
                    lines.append(f"{path.stat().st_size:>12}  {time.strftime('%H:%M:%S', time.localtime(path.stat().st_mtime))}  {path.relative_to(self.out)}")
            except OSError:
                pass
        partial = Path(f"{self.root}.files.new")
        partial.write_text("\n".join(lines[:2000]) + "\n")
        partial.replace(f"{self.root}.files")

    def run(self) -> None:
        while not self.stop.wait(2):
            self.rounds += 1
            if self.rounds % 10 == 1:
                try:
                    self.listing()
                except OSError:
                    pass
            available = next((int(line.split()[1]) // 1024 for line in text("/proc/meminfo").splitlines() if line.startswith("MemAvailable")), None)
            if available is not None:
                self.least_available = available if self.least_available is None else min(self.least_available, available)
            self.highest_load = max(self.highest_load, os.getloadavg()[0])


class Cap(threading.Thread):
    """The job's time cap, which its owner may raise while it runs: the node then writes the new cap, in minutes, to
    ROOT.cap (`job extend`). At the cap itself nothing is stopped, the node tells the owner; what still runs when
    `cap_grace_minutes` more have passed is. In a shared queue the cap is a task's, and the runtime lives longer by as
    much as the cap was raised."""

    def __init__(self, root: Path, spec: dict, began: float):
        super().__init__(daemon=True)
        self.file, self.began, self.life, self.grace = Path(f"{root}.cap"), began, spec.get("time_cap_minutes"), spec.get("cap_grace_minutes") or 0
        self.pool = bool(spec.get("pool"))
        self.first = self.minutes = spec["pool"].get("task_cap_minutes") if self.pool else self.life
        self.told = None
        self.look()

    def look(self) -> None:
        try:
            minutes = float(self.file.read_text())
        except (OSError, ValueError):
            return
        if self.first and minutes != self.minutes:
            self.minutes = minutes
            show(f"[job] the time cap is now {minutes:g} minutes\n")

    def end(self) -> float | None:
        """When this run is stopped, on the monotonic clock."""
        return self.began + (self.life + (self.minutes - self.first if self.first else 0) + self.grace) * 60 if self.life else None

    def task_end(self, started: float) -> float:
        return min(self.end(), started + (self.minutes + self.grace) * 60) if self.minutes else self.end()

    def run(self) -> None:
        while True:
            time.sleep(CAP_LOOK)
            self.look()
            if self.grace and not self.pool and self.life and self.told != self.minutes and time.monotonic() > self.began + self.minutes * 60:
                self.told = self.minutes
                show(f"[job] the time cap of {self.minutes:g} minutes is reached: the job is stopped in {self.grace:g} minutes, unless `job extend` raises the cap\n")


class Pulse(threading.Thread):
    """Says in the log, every PULSE_MINUTES, what the machine is doing: the node sees the log of a job wherever it runs, so
    `job health` can tell one that works in silence from one that does nothing. `quiet` is for how long the job has
    neither written a line nor touched a file of its output."""
    spoke = time.time()
    over = staticmethod(lambda: {})         # a shared queue's tasks past their cap, and for how many minutes each has run

    def __init__(self, out: Path):
        super().__init__(daemon=True)
        self.out, self.stop, self.before, self.gpu = out, threading.Event(), self.ticks(), shutil.which("nvidia-smi")

    @staticmethod
    def ticks() -> tuple[int, int]:
        """Busy and total processor time since the machine started, in the kernel's units."""
        times = [int(word) for word in text("/proc/stat").partition("\n")[0].split()[1:9]] or [0] * 8
        return sum(times) - times[3] - times[4], sum(times)         # less idle and waiting for a disk

    def beat(self) -> str:
        now = self.ticks()
        busy, whole = now[0] - self.before[0], now[1] - self.before[1]
        self.before = now
        newest = Pulse.spoke
        for path in self.out.rglob("*"):
            try:
                newest = max(newest, path.stat().st_mtime)
            except OSError:
                pass
        said = {"time": round(time.time()), "busy": round(busy / whole * (os.cpu_count() or 1), 2) if whole else None, "cpus": os.cpu_count(),
                "memory_free_mb": memory_available(), "quiet": max(0, round(time.time() - newest))}
        if past := Pulse.over():
            said["over_cap"] = past
        if self.gpu:
            listed = subprocess.run([self.gpu, "--query-gpu=utilization.gpu", "--format=csv,noheader,nounits"], capture_output=True, text=True, timeout=60)
            said["gpu_percent"] = max((int(line) for line in listed.stdout.split() if line.isdigit()), default=None)
        return "[job] pulse " + json.dumps(said) + "\n"

    def run(self) -> None:
        while not self.stop.wait(PULSE_MINUTES * 60):
            try:
                print(self.beat(), end="", flush=True)
            except Exception:
                pass                # the next one may do better


def show(line: str) -> None:
    Pulse.spoke = time.time()
    print(line, end="", flush=True)


def shell(command: list[str] | str, cwd: Path, environment: dict, deadline, strict: bool = False, say=show, used: dict | None = None) -> tuple[int, bool]:
    """Run a shell command (or a program with its arguments), passing its output on line by line.
    Returns its exit code and whether the time cap stopped it; `used` is told the CPU time of the command
    and its children, and the memory of the largest one of those processes. `deadline` says when to stop it, on the
    monotonic clock (None: never), and is asked again and again: it may move."""
    words = command if isinstance(command, list) else ["bash", *(["-e", "-o", "pipefail"] if strict else []), "-c", command]
    process = subprocess.Popen(words, cwd=cwd, env=environment, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
                               start_new_session=True)       # its own process group, so the cap reaches every child
    if used is not None:
        used["session"] = process.pid
    timed_out = threading.Event()

    def stop() -> None:
        timed_out.set()
        for sign in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(process.pid, sign)
            except ProcessLookupError:
                return
            time.sleep(30)

    ended = threading.Event()

    def guard() -> None:
        while not ended.wait(0.5):
            end = deadline()
            if end is not None and time.monotonic() > end:
                return stop()
    threading.Thread(target=guard, daemon=True).start()
    for line in process.stdout:
        say(line)
    _, status, usage = os.wait4(process.pid, 0)
    code = process.returncode = os.waitstatus_to_exitcode(status)
    if used is not None:
        used.pop("session")
        used.update(cpu_seconds=round(usage.ru_utime + usage.ru_stime, 1), peak_process_mb=usage.ru_maxrss // 1024)
    ended.set()
    return (TIMED_OUT if timed_out.is_set() else code), timed_out.is_set()


def shell_pack(spec: dict, command: list[str] | str, cwd: Path, environment: dict, deadline, out: Path, result: dict) -> tuple[int, bool]:
    """A packed array: run the command once for each task of this run, all at the same time on this one machine.
    Each task has its own $JOB_TASK, its own output folder ($JOB_OUT is out/tN) and its own log in it; its lines
    also go to the run's log with [tN] before them. Returns the first failing task's exit code, or 0."""
    pack, lines, ended = spec["pack"], queue.Queue(), {}

    def one(task: int) -> None:
        folder = out / f"t{task}"
        folder.mkdir(exist_ok=True)
        started, used = time.monotonic(), {}
        with open(folder / "log", "w") as log:
            def say(line: str) -> None:
                log.write(line)
                log.flush()
                lines.put(f"[t{task}] {line}")
            try:
                code, timed_out = shell(command, cwd, dict(environment, JOB_TASK=str(task), JOB_TASKS=str(pack["of"]), JOB_ARRAY=pack["array"],
                                                             JOB_OUT=str(folder)), deadline, say=say, used=used)
            except Exception as error:
                code, timed_out = 1, False
                say(f"[job] task {task} could not be run: {error}\n")
        ended[task] = {"exit_code": code, "timed_out": timed_out, "seconds": round(time.monotonic() - started, 1), **used}
        Path(out / "tasks.json").write_text(json.dumps(dict(sorted(ended.items())), indent=1) + "\n")      # as tasks end, for `job peek`
        lines.put(f"[job] task {task}: exit {code} after {ended[task]['seconds']} s\n")

    workers = [threading.Thread(target=one, args=(task,)) for task in pack["tasks"]]
    for worker in workers:
        worker.start()
    while any(worker.is_alive() for worker in workers) or not lines.empty():
        try:
            show(lines.get(timeout=1))
        except queue.Empty:
            pass
    result["tasks"] = {str(task): ended[task] for task in sorted(ended)}
    return next((ended[task]["exit_code"] for task in sorted(ended) if ended[task]["exit_code"] != 0), 0), any(task["timed_out"] for task in ended.values())


class FolderStore:
    """What the runtimes of a shared queue tell each other, in a folder: for the local backend, whose runs share a disk."""

    def __init__(self, folder: str):
        self.folder = Path(folder)

    def names(self) -> set[str] | None:
        return {str(path.relative_to(self.folder)) for path in self.folder.rglob("*") if path.is_file()}

    def create(self, name: str, text: str) -> bool | None:
        path = self.folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with open(path, "x") as file:
                file.write(text)
            return True
        except FileExistsError:
            return False

    def put(self, name: str, local: Path) -> bool:
        path = self.folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local, path)
        return True


class BucketStore:
    """The same in the job bucket, under pools/ARRAY/, which is what Colab and Compute Engine runtimes both reach."""

    def __init__(self, root: Path, spec: dict):
        self.root, self.spec, self.prefix = root, spec, f"pools/{spec['pool']['array']}/"

    def scratch(self) -> Path:
        return Path(f"{self.root}.pool.{threading.get_ident()}")

    def names(self) -> set[str] | None:
        """Every name in it, a page of a thousand at a time; None when the bucket did not answer: that is not an empty one."""
        found, marker = set(), ""
        while True:
            page = self.scratch()
            query = urllib.parse.urlencode({"prefix": self.prefix, **({"marker": marker} if marker else {})})
            if bucket_transfer(self.root, self.spec, "GET", "?" + query, page) != 200:
                return None
            listed = page.read_text()
            page.unlink()
            keys = re.findall(r"<Key>([^<]+)</Key>", listed)
            found.update(key[len(self.prefix):] for key in keys)
            if not keys or "<IsTruncated>true" not in listed:
                return found
            marker = keys[-1]

    def create(self, name: str, text: str) -> bool | None:
        """Make an object only if there is none of that name: True if this made it, False if another did, None if nobody can tell."""
        file = self.scratch()
        file.write_text(text)
        status = bucket_transfer(self.root, self.spec, "PUT", self.prefix + name, file, headers=("x-goog-if-generation-match: 0",))
        if status == 412:       # or a first try of ours that did arrive, though its answer did not
            status = bucket_transfer(self.root, self.spec, "GET", self.prefix + name, file)
            made = None if status != 200 else file.read_text() == text
        else:
            made = True if status == 200 else None
        file.unlink(missing_ok=True)
        return made

    def put(self, name: str, local: Path) -> bool:
        return bucket_transfer(self.root, self.spec, "PUT", self.prefix + name, local) == 200


def memory_available() -> int | None:
    """MB that can still be used without swapping."""
    return next((int(line.split()[1]) // 1024 for line in text("/proc/meminfo").splitlines() if line.startswith("MemAvailable")), None)


def memory_kills() -> int | None:
    """How many processes the kernel has killed for want of memory since it started."""
    return next((int(line.split()[1]) for line in text("/proc/vmstat").splitlines() if line.startswith("oom_kill ")), None)


def memory_of(sessions: set[int]) -> dict[int, int]:
    """MB held now by the processes of each of these sessions (a task and all it started)."""
    held, page = dict.fromkeys(sessions, 0), os.sysconf("SC_PAGE_SIZE")
    for process in os.listdir("/proc") if Path("/proc").is_dir() else ():
        if process.isdigit():
            facts = text(f"/proc/{process}/stat").rpartition(")")[2].split()
            if len(facts) > 21 and int(facts[3]) in held:
                held[int(facts[3])] += int(facts[21]) * page >> 20
    return held


def shell_pool(root: Path, spec: dict, command: list[str] | str, cwd: Path, environment: dict, time_cap: Cap, out: Path, result: dict) -> tuple[int, bool]:
    """A shared queue: run the command for one task of the array after another, `at_once` of them at a time, until no
    runtime of the array finds a task nobody has taken. Folders, logs and $JOB_TASK are as in a pack.

    The store holds claim/T, made by the one runtime that took task T (its run's id is in it), then out/T.tar.gz, what
    the task wrote, then done/T.RUN, how it ended. The node gives the tasks of a lost runtime back by deleting their
    claims, so `done` is only said of a task whose output is safe.

    No task is taken that could meet the end of this runtime's own time: at its time cap, or without one in the second
    half of that time. A task the kernel killed for want of memory while others ran beside it is run once more, alone,
    when there is nothing else left to do here."""
    pool, lines = spec["pool"], queue.Queue()
    store = FolderStore(pool["folder"]) if pool.get("folder") else BucketStore(root, spec)
    need, half = pool.get("task_memory_mb"), (time.monotonic() + time_cap.end()) / 2

    def last_start() -> float:
        return time_cap.end() - (time_cap.minutes + time_cap.grace) * 60 if time_cap.minutes else half
    total = result["machine"].get("memory_mb")
    running: dict[int, dict] = {}       # task: its thread, its process's session, whether it had company
    ended: dict[int, dict] = {}
    again: list[int] = []               # killed for memory: to be run alone
    program = command if isinstance(command, list) else ["bash", "-c", command]
    # When memory runs out the kernel is to kill a task, not this runner.
    program = ["bash", "-c", 'echo 500 2>/dev/null > /proc/self/oom_score_adj; exec "$@"', "job", *program]

    def one(task: int, facts: dict) -> None:
        folder = out / f"t{task}"
        shutil.rmtree(folder, ignore_errors=True)
        folder.mkdir()
        started, kills = time.monotonic(), memory_kills()
        facts["started"] = started
        lines.put(f"[job] task {task}: began{' again, alone' if task in again else ''}\n")
        with open(folder / "log", "w") as log:
            def say(line: str) -> None:
                log.write(line)
                log.flush()
                lines.put(f"[t{task}] {line}")
            try:
                code, timed_out = shell(program, cwd, dict(environment, JOB_TASK=str(task), JOB_TASKS=str(pool["of"]), JOB_ARRAY=pool["array"],
                                                             JOB_OUT=str(folder)), lambda: time_cap.task_end(started), say=say, used=facts)
            except Exception as error:
                code, timed_out = 1, False
                say(f"[job] task {task} could not be run: {error}\n")
        seconds = round(time.monotonic() - started, 1)
        for_memory = code in (137, -9) and not timed_out and (kills is None or memory_kills() != kills)
        if for_memory and task not in again and facts["company"]:
            facts["again"] = True
            lines.put(f"[job] task {task}: killed for want of memory after {seconds} s; it runs once more, alone, when nothing else is left to do here\n")
            return
        entry = {"exit_code": code, "timed_out": timed_out, "seconds": seconds, **{key: facts[key] for key in ("cpu_seconds", "peak_process_mb") if key in facts}}
        if for_memory:
            entry["note"] = "killed for want of memory" + (", also when it ran alone" if task in again else " with the machine to itself")
        elif task in again:
            entry["note"] = "killed for want of memory beside others, then run alone"
        archive = Path(f"{root}.task.{task}.tar.gz")
        try:
            with tarfile.open(archive, "w:gz", compresslevel=1) as packed:
                packed.add(folder, arcname=".")
            if not (store.put(f"out/{task}.tar.gz", archive) and store.create(f"done/{task}.{spec['id']}", json.dumps(entry))):
                lines.put(f"[job] task {task}: its result could not be put in the bucket; it comes back with the run\n")
        except Exception as error:
            lines.put(f"[job] task {task}: its result could not be stored ({error}); it comes back with the run\n")
        archive.unlink(missing_ok=True)
        ended[task] = entry
        tasks = out / f"tasks.json.{task}"
        tasks.write_text(json.dumps(dict(sorted(ended.copy().items())), indent=1) + "\n")
        tasks.replace(out / "tasks.json")
        lines.put(f"[job] task {task}: exit {code} after {seconds} s\n")

    def over() -> dict[int, int]:
        ages = {task: (time.monotonic() - facts["started"]) / 60 for task, facts in sorted(running.copy().items()) if "started" in facts}
        return {task: round(age) for task, age in ages.items() if time_cap.minutes and age > time_cap.minutes}
    Pulse.over = staticmethod(over)

    def begin(task: int) -> None:
        facts = running[task] = {"company": bool(running)}
        for other in running.values():
            other["company"] = other["company"] or len(running) > 1
        facts["thread"] = threading.Thread(target=one, args=(task, facts))
        facts["thread"].start()

    def room() -> bool:
        """Is there memory for one more? Those that run may still grow to what a task needs."""
        available = memory_available()
        if not running or available is None:
            return True
        if not need:
            return not total or available >= total / 10
        held = memory_of({session for facts in running.values() if (session := facts.get("session"))})
        return available - sum(max(0, need - held.get(facts.get("session"), 0)) for facts in running.values()) >= need

    def take() -> int | None:
        """The first task nobody has taken, now ours; 0 if there is none; None if the store did not answer."""
        while True:
            names = store.names()
            if names is None:
                return None
            taken = {int(name.split("/")[1].split(".")[0]) for name in names if name.startswith(("claim/", "done/"))}
            task = next((task for task in range(1, pool["of"] + 1) if task not in taken), 0)
            if not task:
                return 0
            made = store.create(f"claim/{task}", spec["id"])
            if made is None:
                return None
            if made and task not in running and task not in ended and task not in again:
                return task

    look, silent_since, told = 0.0, None, False       # when to look in the store again; since when it has not answered
    while True:
        until = time.monotonic() + 1        # tasks that never stop talking must not keep the next ones from starting
        try:
            while time.monotonic() < until:
                show(lines.get(timeout=0.5))
        except queue.Empty:
            pass
        for task in [task for task, facts in running.items() if not facts["thread"].is_alive()]:
            if running.pop(task).get("again"):
                again.append(task)
            look = 0.0
        alone = any(task in again for task in running)
        now = time.monotonic()
        idle = not running      # nothing runs: what is found now decides whether this runtime ends
        if now < last_start() and not alone and len(running) < pool["at_once"] and (now >= look or idle and silent_since is None):
            if not room():
                if not told:
                    show(f"[job] {len(running)} tasks run and {memory_available()} MB of memory are free: the next one waits\n")
                told = True
                continue
            told, task = False, take()
            if task:
                silent_since = None
                begin(task)
                continue
            silent_since = None if task == 0 else silent_since or now
            look = now + (POOL_LOOK if task == 0 else POOL_LOOK / 4)       # a lost runtime's tasks may come back while ours still run
        if running or not lines.empty():
            continue
        left = [task for task in again if task not in ended]
        if silent_since and now < last_start() and now - silent_since < POOL_SILENT:
            continue
        if not left:
            break
        begin(left[0])
    if silent_since:
        show("[job] the bucket no longer says which tasks are left: this runtime ends\n")
    elif time.monotonic() >= last_start():
        show("[job] no task is begun so late in this runtime's time; another runtime goes on if any are left\n")
    show(f"[job] this runtime ran {len(ended)} of the {pool['of']} tasks\n")
    result["tasks"] = {str(task): ended[task] for task in sorted(ended)}
    return next((ended[task]["exit_code"] for task in sorted(ended) if ended[task]["exit_code"] != 0), 0), any(task["timed_out"] for task in ended.values())


def archive_tool() -> str:
    return "pigz -1" if shutil.which("pigz") else "gzip -1"


def bucket_transfer(root: Path, spec: dict, method: str, name: str, local: Path, notes: dict | None = None, headers: tuple = ()) -> int:
    """GET or PUT one object of the job bucket with curl; returns the HTTP status (0: no answer).
    The token is a short-lived one for an account that reaches this bucket only. The node
    renews the file during a long job, so it is read at the moment of use, and it goes to
    curl in a header file: never on a command line, in the environment or in the log."""
    header = Path(f"{root}.auth.{threading.get_ident()}")
    header.touch(mode=0o600)
    header.write_text("Authorization: Bearer " + Path(f"{root}.token").read_text().strip() + "\n")
    url = f"{spec.get('bucket_url') or 'https://storage.googleapis.com'}/{spec['bucket']}/{name}"
    transfer = ["--upload-file", str(local)] if method == "PUT" else ["--output", str(local)]
    for key, value in (notes or {}).items():        # kept with the object: who wrote it, from which revision
        transfer += ["--header", f"x-goog-meta-{key}: {value}"]
    for line in headers:
        transfer += ["--header", line]
    done = subprocess.run(["curl", "--silent", "--show-error", "--retry", "3", "--header", f"@{header}",
                           "--write-out", "%{http_code}", *transfer, url], capture_output=True, text=True)
    header.unlink(missing_ok=True)
    status = int(done.stdout[-3:]) if done.stdout[-3:].isdigit() else 0
    if status not in (200, 404, 412):      # 412: there is one already, and only a new one was wanted
        print(f"[job] bucket {method} {name}: HTTP {status} {done.stderr.strip()[:200]}", flush=True)
    if status != 200 and method == "GET":
        local.unlink(missing_ok=True)       # what was written is an error message, not the object
    return status


def absolute(work: Path, path: str) -> str:
    """A cache or dataset path as given (relative to the work directory, or absolute, ~ allowed), without its leading /."""
    return str((work / os.path.expanduser(path)).resolve()).lstrip("/")


def restore_caches(root: Path, spec: dict, caches: list[dict], result: dict) -> None:
    for cache in caches:
        file = Path(f"{root}.cache.{cache['key']}.tar.gz")
        stage = {}
        if spec.get("bucket"):
            started = time.monotonic()
            if bucket_transfer(root, spec, "GET", f"cache/{cache['key']}.tar.gz", file) == 200:
                stage["fetch_seconds"] = round(time.monotonic() - started, 1)
        parts = sorted(root.parent.glob(file.name + ".part*"))      # a cache kept on the node arrives in pieces
        if parts:
            with open(file, "wb") as whole:
                for part in parts:
                    with open(part, "rb") as piece:
                        shutil.copyfileobj(piece, whole, 1 << 20)
                    part.unlink()
        if file.exists():
            started = time.monotonic()
            size = file.stat().st_size
            done = subprocess.run(["tar", "-I", archive_tool().split()[0], "-xf", str(file), "-C", "/"])
            file.unlink()
            stage.update(exit_code=done.returncode, seconds=round(time.monotonic() - started, 1), bytes=size)
            print(f"[job] cache {cache['key']} restored: {size / 1e6:.0f} MB in {time.monotonic() - started:.0f} s", flush=True)
        else:
            print(f"[job] cache {cache['key']}: nothing saved yet", flush=True)
        result["caches"][cache["key"]] = {"restore": stage}


def save_caches(root: Path, spec: dict, work: Path, caches: list[dict], result: dict) -> None:
    for cache in caches:
        present = [path for path in (absolute(work, path) for path in cache["paths"]) if Path("/" + path).exists()]
        if not cache.get("save") or not present:
            continue
        file = Path(f"{root}.cache.{cache['key']}.tar.gz")
        started = time.monotonic()
        if subprocess.run(["tar", "-I", archive_tool(), "-cf", str(file), "-C", "/", *present]).returncode != 0:
            file.unlink(missing_ok=True)
            continue
        stage = {"seconds": round(time.monotonic() - started, 1), "bytes": file.stat().st_size}
        if spec.get("bucket"):
            started = time.monotonic()
            stage["http_status"] = bucket_transfer(root, spec, "PUT", f"cache/{cache['key']}.tar.gz", file,
                                                   {"job": spec["id"], "rev": result.get("rev", "")})
            stage["store_seconds"] = round(time.monotonic() - started, 1)
            file.unlink(missing_ok=True)
        else:                       # the node fetches it, in pieces
            stage["parts"] = 0
            with open(file, "rb") as whole:
                while piece := whole.read(CHUNK):
                    Path(f"{file}.part{stage['parts']:04d}").write_bytes(piece)
                    stage["parts"] += 1
            file.unlink()
        print(f"[job] cache {cache['key']} saved: {stage['bytes'] / 1e6:.0f} MB", flush=True)
        result["caches"][cache["key"]]["save"] = stage


def copy_datasets(root: Path, spec: dict, work: Path, result: dict) -> int:
    for data in spec.get("data") or []:
        file, target = Path(f"{root}.data.{data['name']}.tar.gz"), Path("/" + absolute(work, data["path"]))
        started = time.monotonic()
        status = bucket_transfer(root, spec, "GET", f"data/{data['name']}.tar.gz", file)
        if status != 200:
            print(f"[job] dataset {data['name']} is not in the bucket (HTTP {status})", flush=True)
            return 1
        target.mkdir(parents=True, exist_ok=True)
        size = file.stat().st_size
        done = subprocess.run(["tar", "-I", archive_tool().split()[0], "-xf", str(file), "-C", str(target)])
        file.unlink()
        result["data"][data["name"]] = {"bytes": size, "seconds": round(time.monotonic() - started, 1), "path": str(target)}
        print(f"[job] dataset {data['name']}: {size / 1e6:.0f} MB at {target}", flush=True)
        if done.returncode != 0:
            return done.returncode
    return 0


def store_datasets(root: Path, spec: dict, work: Path, result: dict) -> None:
    for data in spec.get("data_save") or []:
        source, file = Path("/" + absolute(work, data["path"])), Path(f"{root}.data.{data['name']}.tar.gz")
        if not source.is_dir():
            print(f"[job] dataset {data['name']}: {source} is not a directory; nothing stored", flush=True)
            continue
        started = time.monotonic()
        if subprocess.run(["tar", "-I", archive_tool(), "-cf", str(file), "-C", str(source), "."]).returncode == 0:
            status = bucket_transfer(root, spec, "PUT", f"data/{data['name']}.tar.gz", file, {"job": spec["id"], "rev": result.get("rev", "")})
            result["data"][data["name"]] = {"stored": True, "bytes": file.stat().st_size, "http_status": status,
                                            "seconds": round(time.monotonic() - started, 1)}
            print(f"[job] dataset {data['name']} stored: {file.stat().st_size / 1e6:.0f} MB, HTTP {status}", flush=True)
        file.unlink(missing_ok=True)


def pack_output(root: Path, out: Path, name: str) -> Path:
    file = Path(f"{root}.{name}")
    with tarfile.open(file, "w:gz", compresslevel=1) as archive:
        archive.add(out, arcname=".")
    return file


def checkpoints(root: Path, spec: dict, out: Path, done: threading.Event) -> None:
    """Every so often, put what the job has written so far in the bucket: a lost runtime then loses minutes, not the run."""
    while not done.wait(spec["checkpoint_minutes"] * 60):
        try:
            file = pack_output(root, out, "checkpoint.tar.gz")
            bucket_transfer(root, spec, "PUT", f"runs/{spec['id']}/out.tar.gz", file, {"job": spec["id"]})
            file.unlink(missing_ok=True)
        except Exception as error:      # a file changing under the archiver, a refused upload: the next round may do better
            print(f"[job] checkpoint not written: {error}", flush=True)


def heartbeat(root: Path) -> None:
    """Say that the runner lives, for a node that has lost its connection to it. Until the process ends:
    saving a cache or packing the output can take long too."""
    while True:
        try:
            Path(f"{root}.alive.new").write_text(f"{time.time():.0f}\n")
            Path(f"{root}.alive.new").replace(f"{root}.alive")
        except OSError:         # a full disk: the next round may do better
            pass
        time.sleep(20)


def main() -> None:
    root = Path(os.environ.get("JOB_ROOT", "/content/job"))
    threading.Thread(target=heartbeat, args=(root,), daemon=True).start()
    spec = json.loads(Path(f"{root}.spec.json").read_text())
    work, out = root / "work", root / "out"
    for directory in (work, out):
        directory.mkdir(parents=True, exist_ok=True)
    for name in spec.get("uploads", []):
        shutil.move(f"{root}.upload.{name}", work / name)

    began = time.monotonic()
    time_cap = Cap(root, spec, began)
    time_cap.start()
    inherited = {key: value for key, value in os.environ.items() if not KERNEL_VARIABLES.fullmatch(key)}
    environment = {**inherited, **spec.get("env", {}), "JOB_ID": spec["id"], "JOB_ROOT": str(root), "JOB_OUT": str(out)}
    if "task" in (spec.get("array") or {}):
        environment.update(JOB_TASK=str(spec["array"]["task"]), JOB_TASKS=str(spec["array"]["tasks"]), JOB_ARRAY=spec["array"]["id"])
    if spec.get("bucket"):      # the job's own commands may use the bucket too (gcloud reads the token file)
        environment.update(JOB_BUCKET=spec["bucket"], JOB_BUCKET_TOKEN_FILE=f"{root}.token",
                           CLOUDSDK_AUTH_ACCESS_TOKEN_FILE=f"{root}.token")
    result = {"id": spec["id"], "machine": machine(), "load_start": os.getloadavg(), "stages": {}, "records": {},
              "caches": {}, "data": {}, "environment_removed": sorted(set(os.environ) - set(inherited))}
    caches = spec.get("caches") or ([spec["cache"]] if spec.get("cache") else [])      # "cache": a spec written before there could be several

    def finish(code: int, timed_out: bool, failed_stage: str | None) -> None:
        result.update(exit_code=code, timed_out=timed_out, failed_stage=failed_stage,
                      seconds=round(time.monotonic() - began, 1), load_end=os.getloadavg())
        pack_output(root, out, "out.tar.gz")
        Path(f"{root}.result.json").write_text(json.dumps(result, indent=1) + "\n")
        print(f"[job] exit {code}" + (f" (time cap of {time_cap.minutes or time_cap.life:g} min reached)" if timed_out else "")
              + (f" in stage {failed_stage}" if failed_stage else ""), flush=True)

    found = result["machine"]
    print(f"[job] machine: {found['cpu_model']}, {found['cores']} CPUs, {found['physical_cores'] or '?'} cores, {(found['memory_mb'] or 0) // 1024} GB", flush=True)
    wanted = spec.get("require_cpu")
    if wanted and not re.search(wanted, result["machine"]["cpu_model"], re.IGNORECASE):
        print(f"[job] this machine's CPU is {result['machine']['cpu_model']!r}, not {wanted!r}: nothing was run", flush=True)
        return finish(WRONG_MACHINE, False, "require")

    sampler, checkpointing = Sampler(root, out), threading.Event()
    sampler.start()
    pulse = Pulse(out)
    pulse.start()
    if spec.get("checkpoint_minutes") and spec.get("bucket"):
        threading.Thread(target=checkpoints, args=(root, spec, out, checkpointing), daemon=True).start()
    restore_caches(root, spec, caches, result)

    # A stage is a name, what to run (a shell line, a program with arguments, or a function) and where.
    stages: list[tuple] = []
    source = work
    if spec.get("repo"):
        source = work / "src"
        # Every branch and tag is fetched, so a revision on any of them is found, by full or short hash.
        # A commit on none of them is asked for by its full hash, which hosts such as GitHub answer.
        checkout = ('{ git -C src checkout --quiet --force --detach $JOB_REV 2>/dev/null'
                    ' || { git -C src fetch --quiet --filter=blob:none origin "$JOB_REV" && git -C src checkout --quiet --force --detach FETCH_HEAD; }; }'
                    if spec.get("rev") else 'git -C src checkout --quiet --force --detach origin/HEAD')
        fetch = ('git -C src remote set-url origin "$JOB_REPO" && git -C src fetch --quiet --prune --tags --filter=blob:none origin'
                 ' "+refs/heads/*:refs/remotes/origin/*" && git -C src remote set-head origin --auto >/dev/null && ')

        def clone_line() -> str:            # by what is on the disk now: a try that failed half way has changed it
            if (source / ".git").exists():      # a restored checkout: move it to the revision, touching only what changed
                # (--force: a tracked file an earlier job modified goes back to what the revision says)
                return fetch + checkout
            if source.exists():             # restored files without a checkout (a build directory alone): make the checkout around them
                return 'git -C src init --quiet && git -C src remote add origin "$JOB_REPO" && ' + fetch + checkout
            return 'git clone --quiet --filter=blob:none --no-checkout "$JOB_REPO" src && ' + checkout

        def clone() -> tuple[int, bool]:
            """Clone, and again after a pause when the network failed: the caches are restored, and a new machine
            would cost that once more. What the job got wrong (no such repository or revision, no access) fails at once."""
            stalled = {"GIT_HTTP_LOW_SPEED_LIMIT": "1000", "GIT_HTTP_LOW_SPEED_TIME": "60"}     # a transfer that stands still for a minute has failed
            for attempt, pause in enumerate((*CLONE_PAUSES, None), 1):
                said: list[str] = []
                code, stopped = shell(clone_line(), work, environment | stalled, time_cap.end, say=lambda line: (said.append(line), show(line)))
                if code == 0 or stopped or OWN_FAULT.search("".join(said)) or not NETWORK_FAULT.search("".join(said)):
                    return code, stopped
                end = time_cap.end()
                if pause is None or (end is not None and time.monotonic() + pause > end):
                    result["infrastructure"] = True     # not the job's failure: --retry applies
                    print(f"[job] clone: the network failed in {attempt} of {attempt} tries: this is not the job's own failure", flush=True)
                    return code, False
                print(f"[job] clone: the network failed (try {attempt} of {len(CLONE_PAUSES) + 1}); again in {pause:g} s", flush=True)
                time.sleep(pause)
        environment.update(JOB_REPO=spec["repo"], JOB_REV=spec.get("rev") or "")
        stages.append(("clone", clone, work))
        if spec.get("patch"):
            patch = Path(f"{root}.patch")
            result["patch_sha256"] = hashlib.sha256(patch.read_bytes()).hexdigest()
            environment["JOB_PATCH"] = str(patch)
            stages.append(("patch", 'git apply --whitespace=nowarn "$JOB_PATCH"', source))
    if spec.get("data"):
        stages.append(("data", lambda: copy_datasets(root, spec, work, result), work))
    setups = spec.get("setup") or []
    for number, line in enumerate([setups] if isinstance(setups, str) else setups, 1):
        stages.append(("setup" if number == 1 else f"setup{number}", line, source))
    if spec.get("script"):
        script = Path(f"{root}.script")
        script.chmod(0o755)
        environment["JOB_SCRIPT"] = str(script)
        program = [str(script)] if script.read_bytes().startswith(b"#!") else ["bash", str(script)]
        stages.append(("command", program + list(spec.get("script_args") or []), source))
    else:
        stages.append(("command", spec["command"], source))

    code, timed_out, failed_stage = 0, False, None
    for name, what, cwd in stages:
        shown = spec["repo"] + " @ " + (spec.get("rev") or "HEAD") if name == "clone" else what if isinstance(what, str) else spec.get("command", "") if name == "command" else ""
        print(f"[job] {name}: {shown}".rstrip(": "), flush=True)
        started, before = time.monotonic(), resource.getrusage(resource.RUSAGE_CHILDREN)
        if name == "clone":
            code, timed_out = what()
        elif callable(what):
            code = int(what())
        elif name == "command" and spec.get("pack"):
            code, timed_out = shell_pack(spec, what, cwd, environment, time_cap.end, out, result)
        elif name == "command" and spec.get("pool"):
            code, timed_out = shell_pool(root, spec, what, cwd, environment, time_cap, out, result)
        else:           # setup stops at its first failing command: a tool that silently did not install costs a wrong run later
            code, timed_out = shell(what, cwd, environment, time_cap.end, strict=name.startswith("setup"))
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        seconds = time.monotonic() - started
        cpu = (after.ru_utime + after.ru_stime) - (before.ru_utime + before.ru_stime)
        result["stages"][name] = {"exit_code": code, "seconds": round(seconds, 1), "cpu_seconds": round(cpu, 1)}
        if name == "command" and seconds > 0:
            result["stages"][name]["cores_used"] = round(cpu / seconds, 2)      # CPU seconds per second: 8.0 fills eight cores
        if name == "clone" and code == 0:
            result["rev"] = subprocess.run(["git", "-C", str(source), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        if code != 0:
            failed_stage = name
            break
    for command in spec.get("record", []):      # tool versions and the like, kept with the result
        done = subprocess.run(["bash", "-c", command], cwd=source if source.exists() else work, env=environment,
                              capture_output=True, text=True, errors="replace", stdin=subprocess.DEVNULL)
        result["records"][command] = (done.stdout + done.stderr).strip()

    sampler.stop.set()
    pulse.stop.set()
    checkpointing.set()
    memory = result["machine"]["memory_mb"]
    result["peak"] = {"memory_used_mb": memory - sampler.least_available if memory and sampler.least_available is not None else None,
                      "load": round(sampler.highest_load, 2)}
    if not timed_out and failed_stage in (None, "command") and not spec.get("patch"):
        save_caches(root, spec, work, caches, result)
    if code == 0 and not spec.get("patch"):
        store_datasets(root, spec, work, result)
    if len(caches) == 1:        # the names these timings had when a job had one cache; kept for those who read them
        only = result["caches"].get(caches[0]["key"], {})
        restore, save = only.get("restore", {}), only.get("save", {})
        if "fetch_seconds" in restore:
            result["stages"]["cache_fetch"] = {"seconds": restore["fetch_seconds"], "bytes": restore.get("bytes")}
        if "exit_code" in restore:
            result["stages"]["cache_restore"] = {key: restore[key] for key in ("exit_code", "seconds", "bytes")}
        if save:
            result["stages"]["cache_save"] = {"exit_code": 0, "seconds": save["seconds"], "bytes": save["bytes"]}
        if "http_status" in save:
            result["stages"]["cache_store"] = {"http_status": save["http_status"], "seconds": save["store_seconds"]}
    finish(code, timed_out, failed_stage)


main()
