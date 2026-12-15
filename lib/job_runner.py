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
import hashlib, json, os, platform, queue, re, resource, shutil, signal, subprocess, tarfile, threading, time
from pathlib import Path

CHUNK = 64 << 20         # a cache kept on the node travels in pieces: one large transfer to or from a runtime times out
TIMED_OUT = 124          # the exit code `timeout` uses, for a job stopped by its time cap
WRONG_MACHINE = 75       # EX_TEMPFAIL: the machine is not the kind the job required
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


def show(line: str) -> None:
    print(line, end="", flush=True)


def shell(command: list[str] | str, cwd: Path, environment: dict, deadline: float | None, strict: bool = False, say=show, used: dict | None = None) -> tuple[int, bool]:
    """Run a shell command (or a program with its arguments), passing its output on line by line.
    Returns its exit code and whether the time cap stopped it; `used` is told the CPU time of the command
    and its children, and the memory of the largest one of those processes."""
    words = command if isinstance(command, list) else ["bash", *(["-e", "-o", "pipefail"] if strict else []), "-c", command]
    process = subprocess.Popen(words, cwd=cwd, env=environment, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
                               start_new_session=True)       # its own process group, so the cap reaches every child
    timed_out = threading.Event()

    def stop() -> None:
        timed_out.set()
        for sign in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(process.pid, sign)
            except ProcessLookupError:
                return
            time.sleep(30)

    timer = None
    if deadline is not None:
        timer = threading.Timer(max(deadline - time.monotonic(), 0), stop)
        timer.daemon = True
        timer.start()
    for line in process.stdout:
        say(line)
    _, status, usage = os.wait4(process.pid, 0)
    code = process.returncode = os.waitstatus_to_exitcode(status)
    if used is not None:
        used.update(cpu_seconds=round(usage.ru_utime + usage.ru_stime, 1), peak_process_mb=usage.ru_maxrss // 1024)
    if timer:
        timer.cancel()
    return (TIMED_OUT if timed_out.is_set() else code), timed_out.is_set()


def shell_pack(spec: dict, command: list[str] | str, cwd: Path, environment: dict, deadline: float | None, out: Path, result: dict) -> tuple[int, bool]:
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


def archive_tool() -> str:
    return "pigz -1" if shutil.which("pigz") else "gzip -1"


def bucket_transfer(root: Path, spec: dict, method: str, name: str, local: Path, notes: dict | None = None) -> int:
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
    done = subprocess.run(["curl", "--silent", "--show-error", "--retry", "3", "--header", f"@{header}",
                           "--write-out", "%{http_code}", *transfer, url], capture_output=True, text=True)
    header.unlink(missing_ok=True)
    status = int(done.stdout[-3:]) if done.stdout[-3:].isdigit() else 0
    if status not in (200, 404):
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
    deadline = began + spec["time_cap_minutes"] * 60 if spec.get("time_cap_minutes") else None
    inherited = {key: value for key, value in os.environ.items() if not KERNEL_VARIABLES.fullmatch(key)}
    environment = {**inherited, **spec.get("env", {}), "JOB_ID": spec["id"], "JOB_ROOT": str(root), "JOB_OUT": str(out)}
    if spec.get("array") and not spec.get("pack"):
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
        print(f"[job] exit {code}" + (f" (time cap of {spec['time_cap_minutes']} min reached)" if timed_out else "")
              + (f" in stage {failed_stage}" if failed_stage else ""), flush=True)

    found = result["machine"]
    print(f"[job] machine: {found['cpu_model']}, {found['cores']} CPUs, {found['physical_cores'] or '?'} cores, {(found['memory_mb'] or 0) // 1024} GB", flush=True)
    wanted = spec.get("require_cpu")
    if wanted and not re.search(wanted, result["machine"]["cpu_model"], re.IGNORECASE):
        print(f"[job] this machine's CPU is {result['machine']['cpu_model']!r}, not {wanted!r}: nothing was run", flush=True)
        return finish(WRONG_MACHINE, False, "require")

    sampler, checkpointing = Sampler(root, out), threading.Event()
    sampler.start()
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
        if (source / ".git").exists():      # a restored checkout: move it to the revision, touching only what changed
            # (--force: a tracked file an earlier job modified goes back to what the revision says)
            clone = fetch + checkout
        elif source.exists():               # restored files without a checkout (a build directory alone): make the checkout around them
            clone = 'git -C src init --quiet && git -C src remote add origin "$JOB_REPO" && ' + fetch + checkout
        else:
            clone = 'git clone --quiet --filter=blob:none --no-checkout "$JOB_REPO" src && ' + checkout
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
        if callable(what):
            code = int(what())
        elif name == "command" and spec.get("pack"):
            code, timed_out = shell_pack(spec, what, cwd, environment, deadline, out, result)
        else:           # setup stops at its first failing command: a tool that silently did not install costs a wrong run later
            code, timed_out = shell(what, cwd, environment, deadline, strict=name.startswith("setup"))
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
