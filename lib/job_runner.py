"""job_runner: the part of a job that runs on the machine doing the work.

`job` puts a spec beside the job root (ROOT.spec.json), runs this file there,
and collects ROOT.result.json and ROOT.out.tar.gz afterwards. On Colab it is
executed inside the session's kernel (`colab exec -f`), locally as a script.

The stages are: restore the cache, clone the repository at the revision, run
the setup command, run the command, save the cache. The first stage that fails
ends the job with its exit code. Whatever the commands write under $JOB_OUT
comes back to the node.

The cache is one archive of the paths the job named, kept between jobs: in
the job bucket when the node has one configured (the runtime then fetches and
stores it itself, at the speed of Google's network), otherwise on the node. Paths are relative to the work directory (the checkout is `src`) or
absolute, and are restored to the same absolute place. When the checkout itself
is cached, the clone stage becomes a fetch and a checkout in the restored tree,
which touches only the files that changed: build tools that compare
modification times (cargo, make) then rebuild exactly those, as on a
developer's machine. Caching a build directory without its checkout would pair
old build products with freshly dated sources and rebuild everything.
"""
import hashlib, json, os, platform, shutil, signal, subprocess, tarfile, threading, time
from pathlib import Path

CHUNK = 64 << 20         # the cache travels in pieces: one large transfer to or from a runtime times out
TIMED_OUT = 124          # the exit code `timeout` uses, for a job stopped by its time cap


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
    return {"cpu_model": model, "cores": os.cpu_count(), "memory_mb": memory, "os": name,
            "kernel": platform.release(), "arch": platform.machine(), "python": platform.python_version()}


def shell(command: str, cwd: Path, environment: dict, deadline: float | None) -> tuple[int, bool]:
    """Run a shell command, passing its output through line by line.
    Returns its exit code and whether the time cap stopped it."""
    process = subprocess.Popen(["bash", "-c", command], cwd=cwd, env=environment, stdin=subprocess.DEVNULL,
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
        print(line, end="", flush=True)
    code = process.wait()
    if timer:
        timer.cancel()
    return (TIMED_OUT if timed_out.is_set() else code), timed_out.is_set()


def archive_tool() -> str:
    return "pigz -1" if shutil.which("pigz") else "gzip -1"


def bucket_transfer(root: Path, spec: dict, method: str, name: str, local: Path, notes: dict | None = None) -> int:
    """GET or PUT one object of the job bucket with curl; returns the HTTP status (0: no answer).
    The token is a short-lived one for an account that reaches this bucket only. The node
    renews the file during a long job, so it is read at the moment of use, and it goes to
    curl in a header file: never on a command line, in the environment or in the log."""
    header = Path(f"{root}.auth")
    header.touch(mode=0o600)
    header.write_text("Authorization: Bearer " + Path(f"{root}.token").read_text().strip() + "\n")
    url = f"https://storage.googleapis.com/{spec['bucket']}/{name}"
    transfer = ["--upload-file", str(local)] if method == "PUT" else ["--output", str(local)]
    for key, value in (notes or {}).items():        # kept with the object: who wrote it, from which revision
        transfer += ["--header", f"x-goog-meta-{key}: {value}"]
    done = subprocess.run(["curl", "--silent", "--show-error", "--retry", "3", "--header", f"@{header}",
                           "--write-out", "%{http_code}", *transfer, url], capture_output=True, text=True)
    header.unlink(missing_ok=True)
    status = int(done.stdout[-3:]) if done.stdout[-3:].isdigit() else 0
    if status not in (200, 404):
        print(f"[job] bucket {method} {name}: HTTP {status} {done.stderr.strip()[:200]}", flush=True)
        if method == "GET":
            local.unlink(missing_ok=True)       # what was written is an error message, not the object
    return status


def main() -> None:
    root = Path(os.environ.get("JOB_ROOT", "/content/job"))
    spec = json.loads(Path(f"{root}.spec.json").read_text())
    work, out = root / "work", root / "out"
    for directory in (work, out):
        directory.mkdir(parents=True, exist_ok=True)
    for name in spec.get("uploads", []):
        shutil.move(f"{root}.upload.{name}", work / name)

    began = time.monotonic()
    deadline = began + spec["time_cap_minutes"] * 60 if spec.get("time_cap_minutes") else None
    environment = {**os.environ, **spec.get("env", {}), "JOB_ID": spec["id"], "JOB_ROOT": str(root), "JOB_OUT": str(out)}
    if spec.get("array"):
        environment.update(JOB_TASK=str(spec["array"]["task"]), JOB_TASKS=str(spec["array"]["tasks"]), JOB_ARRAY=spec["array"]["id"])
    if spec.get("bucket"):      # the job's own commands may use the bucket too (gcloud reads the token file)
        environment.update(JOB_BUCKET=spec["bucket"], JOB_BUCKET_TOKEN_FILE=f"{root}.token",
                           CLOUDSDK_AUTH_ACCESS_TOKEN_FILE=f"{root}.token")
    result = {"id": spec["id"], "machine": machine(), "load_start": os.getloadavg(), "stages": {}, "records": {}}
    cache_file = Path(f"{root}.cache.tar.gz")
    cache_paths = [str((work / os.path.expanduser(path)).resolve()).lstrip("/") for path in (spec.get("cache") or {}).get("paths", [])]
    cache_object = f"cache/{spec['cache']['key']}.tar.gz" if spec.get("cache") and spec.get("bucket") else None
    if cache_object:
        started = time.monotonic()
        if bucket_transfer(root, spec, "GET", cache_object, cache_file) == 200:
            result["stages"]["cache_fetch"] = {"seconds": round(time.monotonic() - started, 1), "bytes": cache_file.stat().st_size}
        else:
            cache_file.unlink(missing_ok=True)
    parts = sorted(root.parent.glob(cache_file.name + ".part*"))
    if parts:
        with open(cache_file, "wb") as whole:
            for part in parts:
                with open(part, "rb") as piece:
                    shutil.copyfileobj(piece, whole, 1 << 20)
                part.unlink()
    if cache_file.exists():
        started = time.monotonic()
        size = cache_file.stat().st_size
        done = subprocess.run(["tar", "-I", archive_tool().split()[0], "-xf", str(cache_file), "-C", "/"])
        cache_file.unlink()
        result["stages"]["cache_restore"] = {"exit_code": done.returncode, "seconds": round(time.monotonic() - started, 1), "bytes": size}
        print(f"[job] cache restored: {size / 1e6:.0f} MB in {time.monotonic() - started:.0f} s", flush=True)
    stages = []
    source = work
    if spec.get("repo"):
        source = work / "src"
        # Every branch and tag is fetched, so a revision on any of them is found, by full or short hash.
        # A commit on none of them is asked for by its full hash, which hosts such as GitHub answer.
        checkout = ('{ git -C src checkout --quiet --force --detach $JOB_REV 2>/dev/null'
                    ' || { git -C src fetch --quiet --filter=blob:none origin "$JOB_REV" && git -C src checkout --quiet --force --detach FETCH_HEAD; }; }')
        clone = 'git clone --quiet --filter=blob:none --no-checkout "$JOB_REPO" src && ' + checkout
        if (source / ".git").exists():       # a restored checkout: move it to the revision, touching only what changed
            # (--force: a tracked file an earlier job modified goes back to what the revision says)
            clone = ('git -C src remote set-url origin "$JOB_REPO" && git -C src fetch --quiet --prune --tags origin && '
                     + (checkout if spec.get("rev") else 'git -C src checkout --quiet --force --detach origin/HEAD'))
        environment.update(JOB_REPO=spec["repo"], JOB_REV=spec.get("rev") or "")
        stages.append(("clone", clone, work))
        patch = Path(f"{root}.patch")
        if spec.get("patch"):
            result["patch_sha256"] = hashlib.sha256(patch.read_bytes()).hexdigest()
            environment["JOB_PATCH"] = str(patch)
            stages.append(("patch", 'git apply --whitespace=nowarn "$JOB_PATCH"', source))
    if spec.get("setup"):
        stages.append(("setup", spec["setup"], source))
    stages.append(("command", spec["command"], source))

    code, timed_out, failed_stage = 0, False, None
    for name, command, cwd in stages:
        print(f"[job] {name}: {command if name != 'clone' else spec['repo'] + ' @ ' + (spec.get('rev') or 'HEAD')}", flush=True)
        started = time.monotonic()
        code, timed_out = shell(command, cwd, environment, deadline)
        result["stages"][name] = {"exit_code": code, "seconds": round(time.monotonic() - started, 1)}
        if name == "clone" and code == 0:
            result["rev"] = subprocess.run(["git", "-C", str(source), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        if code != 0:
            failed_stage = name
            break
    for command in spec.get("record", []):      # tool versions and the like, kept with the result
        done = subprocess.run(["bash", "-c", command], cwd=source if source.exists() else work, env=environment,
                              capture_output=True, text=True, errors="replace", stdin=subprocess.DEVNULL)
        result["records"][command] = (done.stdout + done.stderr).strip()

    present = [path for path in cache_paths if Path("/" + path).exists()]
    if (spec.get("cache") or {}).get("save") and present and not timed_out and failed_stage in (None, "command") and not spec.get("patch"):
        started = time.monotonic()
        done = subprocess.run(["tar", "-I", archive_tool(), "-cf", str(cache_file), "-C", "/", *present])
        if done.returncode == 0 and cache_object:
            result["stages"]["cache_save"] = {"exit_code": 0, "seconds": round(time.monotonic() - started, 1), "bytes": cache_file.stat().st_size}
            started = time.monotonic()
            status = bucket_transfer(root, spec, "PUT", cache_object, cache_file,
                                     {"job": spec["id"], "rev": result.get("rev", "")})
            result["stages"]["cache_store"] = {"http_status": status, "seconds": round(time.monotonic() - started, 1)}
            print(f"[job] cache saved to the bucket: {cache_file.stat().st_size / 1e6:.0f} MB, HTTP {status}", flush=True)
        elif done.returncode == 0:
            result["stages"]["cache_save"] = {"exit_code": 0, "seconds": round(time.monotonic() - started, 1), "bytes": cache_file.stat().st_size}
            result["cache_parts"] = 0
            with open(cache_file, "rb") as whole:
                while piece := whole.read(CHUNK):
                    Path(f"{cache_file}.part{result['cache_parts']:04d}").write_bytes(piece)
                    result["cache_parts"] += 1
            print(f"[job] cache saved: {cache_file.stat().st_size / 1e6:.0f} MB in {time.monotonic() - started:.0f} s", flush=True)
        else:
            cache_file.unlink(missing_ok=True)
    result.update(exit_code=code, timed_out=timed_out, failed_stage=failed_stage,
                  seconds=round(time.monotonic() - began, 1), load_end=os.getloadavg())
    with tarfile.open(f"{root}.out.tar.gz", "w:gz", compresslevel=1) as archive:
        archive.add(out, arcname=".")
    Path(f"{root}.result.json").write_text(json.dumps(result, indent=1) + "\n")
    print(f"[job] exit {code}" + (f" (time cap of {spec['time_cap_minutes']} min reached)" if timed_out else "")
          + (f" in stage {failed_stage}" if failed_stage else ""), flush=True)


main()
