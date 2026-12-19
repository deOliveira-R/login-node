"""Tests of `job` on the local backend, of the runner and of the workstation client.

Run on the login node (they queue through its pueue, group "default"), from a
copy of the repository: tests/on-node.sh does that for a working copy before it
is deployed. Nothing here asks Colab for a runtime, and the repository the
jobs clone is made on the spot, so no network is needed either.

    python3 -m unittest discover -s tests -v
"""
import hashlib, http.server, importlib.machinery, importlib.util, json, os, shutil, socket, subprocess, sys, tempfile, threading, time, types, unittest, urllib.parse
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parent.parent
JOB, RUNNER, CLIENT = REPO / "bin" / "job", REPO / "lib" / "job_runner.py", REPO / "client" / "job"


def sh(*command: str, cwd=None, env=None, check=True) -> str:
    done = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True)
    if check and done.returncode != 0:
        raise AssertionError(f"{command}: {done.stderr}")
    return done.stdout.strip()


def make_repository(root: Path) -> dict:
    """A remote with two commits on main and one more on a branch, and a clone of it."""
    remote, work = root / "remote.git", root / "work"
    sh("git", "init", "--quiet", "--bare", "--initial-branch=main", str(remote))
    sh("git", "-C", str(remote), "config", "uploadpack.allowFilter", "true")
    sh("git", "-C", str(remote), "config", "uploadpack.allowAnySHA1InWant", "true")
    sh("git", "clone", "--quiet", str(remote), str(work))
    identity = ["-c", "user.name=t", "-c", "user.email=t@example.invalid"]
    commits = {}
    for name, branch in (("first", "main"), ("second", "main"), ("side", "side")):
        if branch != "main":
            sh("git", "-C", str(work), "checkout", "--quiet", "-b", branch)
        (work / "tracked.txt").write_text(name + "\n")
        sh("git", "-C", str(work), "add", "-A")
        sh("git", "-C", str(work), *identity, "commit", "--quiet", "-m", name)
        sh("git", "-C", str(work), "push", "--quiet", "origin", branch)
        commits[name] = sh("git", "-C", str(work), "rev-parse", "HEAD")
    sh("git", "-C", str(work), "checkout", "--quiet", "main")
    return {"url": "file://" + str(remote), "work": work, **commits}


class JobCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Path(tempfile.mkdtemp(prefix="job-test-"))
        cls.jobs = cls.root / "jobs"
        cls.env = dict({key: value for key, value in os.environ.items() if not key.startswith("CLAUDE")},       # a person's jobs, also when an agent runs this
                       JOBS_DIR=str(cls.jobs), JOB_STORAGE="/nonexistent", JOB_REPORT_MAIL="/nonexistent", JOB_PROJECT="tester", JOB_CAP_GRACE="0.05,0.05", JOB_CAP_LOOK="0.5", JOB_CLONE_PAUSES="0.2,0.2",
                       PATH=f"{Path.home()}/.local/bin:{os.environ['PATH']}", XDG_RUNTIME_DIR=f"/run/user/{os.getuid()}")
        cls.repo = make_repository(cls.root)

    @classmethod
    def tearDownClass(cls):
        for run in (cls.jobs / "runs").glob("*"):       # a failed test must not leave a run in the queue for the next ones to wait behind
            if (run / "state.json").exists() and json.loads((run / "state.json").read_text())["state"] in ("submitted", "started"):
                subprocess.run([sys.executable, str(JOB), "cancel", "--force", run.name], env=cls.env, capture_output=True)
        shutil.rmtree(cls.root, ignore_errors=True)

    def job(self, *arguments: str) -> subprocess.CompletedProcess:
        return subprocess.run([sys.executable, str(JOB), *arguments], env=self.env, capture_output=True, text=True)

    def submit(self, *arguments: str) -> str:
        done = self.job("submit", "--backend", "local", *arguments)
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stdout.strip()

    def wait(self, run_id: str) -> dict:
        done = self.job("wait", "--timeout", "5", run_id)
        return json.loads(done.stdout.splitlines()[-1]) | {"wait_code": done.returncode}

    def run_job(self, *arguments: str) -> tuple[str, dict]:
        run_id = self.submit(*arguments)
        return run_id, self.wait(run_id)

    def folder(self, run_id: str) -> Path:
        return self.jobs / "runs" / run_id

    def log(self, run_id: str) -> str:
        return (self.folder(run_id) / "log").read_text()

    def result(self, run_id: str) -> dict:
        return json.loads((self.folder(run_id) / "result.json").read_text())

    def events(self, run_id: str) -> list[dict]:
        return [event for event in map(json.loads, (self.jobs / "events.jsonl").read_text().splitlines()) if event["id"] == run_id]


class Basics(JobCase):
    def test_plain_job_returns_output_metadata_and_records(self):
        run_id, state = self.run_job("--name", "plain", "--env", "GREETING=hello", "--record", "echo recorded", "--",
                                     "echo $GREETING task=[$JOB_TASK] bucket=[$JOB_BUCKET]; echo data > $JOB_OUT/file.txt")
        self.assertEqual((state["state"], state["exit_code"], state["wait_code"]), ("finished", 0, 0))
        self.assertIn("hello task=[] bucket=[]", self.log(run_id))
        self.assertEqual((self.folder(run_id) / "out" / "file.txt").read_text(), "data\n")
        result = self.result(run_id)
        self.assertEqual(result["records"], {"echo recorded": "recorded"})
        self.assertTrue({"cpu_model", "cores", "os", "arch"} <= set(result["machine"]))
        self.assertEqual([event["state"] for event in self.events(run_id)], ["submitted", "started", "finished"])

    def test_the_commands_exit_code_is_the_verdict(self):
        run_id, state = self.run_job("--", "exit 7")
        self.assertEqual((state["state"], state["exit_code"], state["failed_stage"], state["wait_code"]), ("failed", 7, "command", 7))
        self.assertNotIn("infrastructure", state)

    def test_a_failed_setup_stops_the_job(self):
        run_id, state = self.run_job("--setup", "exit 3", "--", "echo must-not-run")
        self.assertEqual((state["exit_code"], state["failed_stage"]), (3, "setup"))
        self.assertNotIn("must-not-run\n", self.log(run_id).split("[job] setup")[1])

    def test_the_time_cap_stops_the_command(self):
        run_id, state = self.run_job("--time-cap", "0.05", "--", "sleep 300")
        self.assertEqual((state["exit_code"], state["timed_out"]), (124, True))
        self.assertLess(state["seconds"], 60)

    def test_a_raised_time_cap_lets_the_job_finish(self):
        run_id = self.submit("--time-cap", "0.1", "--", "sleep 20; echo survived")
        while not (self.jobs / "runs" / run_id / "log").exists() or "[job] command" not in self.log(run_id):
            time.sleep(0.2)
        self.assertNotEqual(self.job("extend", run_id, "0").returncode, 0)
        done = self.job("extend", run_id, "2")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("2.1 minutes", done.stdout)
        self.assertEqual(self.wait(run_id)["state"], "finished")
        self.assertIn("survived", self.log(run_id))
        self.assertNotEqual(self.job("extend", run_id, "2").returncode, 0)      # it has ended

    def test_a_shared_queue_s_task_cap_can_be_raised(self):
        array_id = self.submit("--time-cap", "0.1", "--array", "2", "--pack", "1", "--workers", "1", "--", "sleep $((JOB_TASK == 1 ? 20 : 1))")
        run_id = array_id + "-w1"
        while not (self.jobs / "runs" / run_id / "log").exists() or "task 1: began" not in self.log(run_id):
            time.sleep(0.2)
        done = self.job("extend", array_id, "2")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(self.wait(array_id)["state"], "finished")

    def test_a_cap_raised_in_line_goes_with_the_run(self):
        first = self.submit("--time-cap", "1", "--", "sleep 8")
        run_id = self.submit("--time-cap", "0.05", "--", "sleep 12")
        self.job("extend", run_id, "1")
        self.assertEqual(self.wait(run_id)["state"], "finished")
        self.wait(first)

    def test_a_project_is_required_and_an_agent_s_time_cap(self):
        self.env = {key: value for key, value in self.env.items() if key not in ("JOB_PROJECT", "JOB_OWNER")}
        for project in ((), ("--project", "auto-git")):
            done = self.job("submit", "--backend", "local", *project, "--", "true")
            self.assertNotEqual(done.returncode, 0)
            self.assertIn("--project", done.stderr)
        self.env["JOB_CONTACT"] = json.dumps({"kind": "agent", "session": "S"})
        done = self.job("submit", "--backend", "colab", "--project", "p", "--", "true")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("--time-cap", done.stderr)

    def test_an_uploaded_file_is_beside_the_work(self):
        source = self.root / "payload.txt"
        source.write_text("payload\n")
        run_id, state = self.run_job("--upload", str(source), "--", "cat payload.txt")
        self.assertEqual(state["exit_code"], 0)
        self.assertIn("payload\n", self.log(run_id))

    def test_the_report_counts_a_days_runs_by_owner(self):
        self.run_job("--owner", "carol", "--", "true")
        self.run_job("--owner", "carol", "--", "exit 2")
        report = self.job("report", "--day", time.strftime("%Y-%m-%d", time.gmtime()), "--save")
        row = next(line.split() for line in report.stdout.splitlines() if line.strip().startswith("carol"))
        self.assertEqual(row[1:4], ["2", "1", "1"], report.stdout)
        self.assertTrue((self.jobs / "reports").glob("*.txt"))
        self.assertIn("No run ended", self.job("report", "--day", "2001-01-01").stdout)
        self.assertNotEqual(self.job("report", "--mail").returncode, 0)         # no mail settings on a test's node

    def test_two_submissions_in_one_second_get_two_ids(self):
        first, second, array = self.submit("--name", "twin", "--", "true"), self.submit("--name", "twin", "--", "true"), self.submit("--name", "twin", "--array", "2", "--", "true")
        self.assertEqual(len({first, second, array}), 3)
        self.assertEqual([self.wait(run_id)["state"] for run_id in (first, second)], ["finished", "finished"])
        self.assertEqual(self.job("wait", "--timeout", "5", array).returncode, 0)

    def test_status_hides_environment_values_and_ls_lists_the_run(self):
        run_id, _ = self.run_job("--name", "listed", "--env", "TOKEN=not-to-be-shown", "--", "true")
        status = self.job("status", run_id).stdout
        self.assertNotIn("not-to-be-shown", status)
        self.assertEqual(json.loads(status)["spec"]["env"], ["TOKEN"])
        self.assertIn(run_id, self.job("ls").stdout)

    def test_submit_refuses_bad_combinations(self):
        for arguments in (["--rev", "x", "--", "true"], ["--cache", "k", "--", "true"], ["--array", "0", "--", "true"],
                          ["--cache-path", "p", "--cache", "k", "--", "true"], ["--cache", "k", "--cache-path", "p", "--cache", "k", "--cache-path", "q", "--", "true"],
                          ["--data", "set:here", "--", "true"], ["--checkpoint", "5", "--", "true"], ["--data", "nopath", "--", "true"],
                          ["--require-cpu", "(", "--", "true"], ["--owner", "a/b", "--", "true"],
                          ["--repo", self.repo["url"], "--patch", __file__, "--cache", "k", "--cache-path", "src", "--cache-save", "--", "true"], []):
            self.assertNotEqual(self.job("submit", "--backend", "local", *arguments).returncode, 0, arguments)

    def test_setup_stops_at_its_first_failing_command(self):
        run_id, state = self.run_job("--setup", "false; echo after-the-failure", "--", "echo must-not-run")
        self.assertEqual(state["failed_stage"], "setup")
        self.assertNotIn("\nafter-the-failure\n", self.log(run_id))
        run_id, state = self.run_job("--setup", "false | cat", "--", "true")
        self.assertEqual(state["failed_stage"], "setup")

    def test_a_failure_on_the_left_of_and_is_not_seen_so_steps_go_in_setups_of_their_own(self):
        run_id, state = self.run_job("--setup", "false && echo never; echo carried-on", "--", "true")
        self.assertEqual(state["exit_code"], 0)                 # what bash -e does; the documented way is below
        run_id, state = self.run_job("--setup", "echo first-step", "--setup", "false && echo never", "--setup", "echo third", "--", "echo must-not-run")
        self.assertEqual((state["exit_code"], state["failed_stage"]), (1, "setup2"))
        self.assertIn("first-step\n", self.log(run_id))
        self.assertNotIn("third\n", self.log(run_id))

    def test_a_script_runs_in_place_of_a_command_with_its_arguments(self):
        script = self.root / "work.sh"
        script.write_text('echo "script got $1 and $2 in $(basename $PWD)"\nexit 5\n')
        run_id, state = self.run_job("--script", str(script), "--", "one", "two words")
        self.assertEqual((state["exit_code"], state["failed_stage"]), (5, "command"))
        self.assertIn("script got one and two words in work\n", self.log(run_id))
        python = self.root / "work.py"
        python.write_text("#!/usr/bin/env python3\nimport os\nprint('python script in job', os.environ['JOB_ID'])\n")
        run_id, state = self.run_job("--script", str(python))
        self.assertIn("python script in job " + run_id, self.log(run_id))

    def test_a_notebook_kernels_variables_do_not_reach_the_command(self):
        self.env["MPLBACKEND"] = "module://matplotlib_inline.backend_inline"
        try:
            run_id, state = self.run_job("--", "echo backend=[$MPLBACKEND]")
            self.assertIn("backend=[]", self.log(run_id))
            self.assertIn("MPLBACKEND", self.result(run_id)["environment_removed"])
            run_id, state = self.run_job("--env", "MPLBACKEND=Agg", "--", "echo backend=[$MPLBACKEND]")
            self.assertIn("backend=[Agg]", self.log(run_id))
        finally:
            del self.env["MPLBACKEND"]

    def test_the_result_says_what_the_machine_is_and_how_full_it_got(self):
        run_id, state = self.run_job("--", "timeout 3 sh -c 'while :; do :; done'; true")
        result = self.result(run_id)
        self.assertGreaterEqual(result["machine"]["physical_cores"], 1)
        self.assertGreaterEqual(result["machine"]["threads_per_core"], 1)
        self.assertGreater(result["stages"]["command"]["cpu_seconds"], 0.2)       # the node's CPUs are shared: a busy loop gets what is left
        self.assertGreater(result["stages"]["command"]["cores_used"], 0.05)
        self.assertGreater(result["peak"]["memory_used_mb"], 0)
        self.assertEqual(state["cpu_model"], result["machine"]["cpu_model"])

    def test_a_job_can_refuse_a_machine_it_was_not_meant_for(self):
        run_id, state = self.run_job("--require-cpu", "no-such-processor", "--setup", "echo must-not-run", "--", "true")
        self.assertEqual((state["exit_code"], state["failed_stage"], state["wrong_machine"]), (75, "require", True))
        self.assertNotIn("must-not-run\n", self.log(run_id))
        self.assertEqual(self.run_job("--require-cpu", ".", "--", "true")[1]["exit_code"], 0)

    def test_runs_have_owners_who_alone_cancel_them(self):
        run_id = self.submit("--owner", "alice", "--", "sleep 300")
        self.assertIn(run_id, self.job("ls", "--owner", "alice").stdout)
        self.assertNotIn(run_id, self.job("ls", "--owner", "bob").stdout)
        self.env = {key: value for key, value in self.env.items() if key != "JOB_PROJECT"} | {"JOB_OWNER": "bob"}
        try:
            self.assertNotIn(run_id, self.job("ls", "--mine").stdout)
            refused = self.job("cancel", run_id)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn("belongs to alice", refused.stderr)
            mine = self.submit("--", "true")                    # the owner comes from the environment
            self.assertEqual(self.events(mine)[0]["owner"], "bob")
            self.assertEqual(self.job("cancel", "--force", run_id).returncode, 0)
        finally:
            del self.env["JOB_OWNER"]
        self.assertEqual(self.wait(run_id)["state"], "cancelled")

    def test_the_session_that_submitted_a_run_needs_no_project_to_change_it(self):
        plain = self.env
        def session(name):
            return {key: value for key, value in plain.items() if key not in ("JOB_PROJECT", "JOB_OWNER")} | {"JOB_CONTACT": json.dumps({"kind": "agent", "session": name})}
        try:
            self.env = session("S")
            run_id = self.submit("--project", "alice", "--time-cap", "10", "--", "sleep 300")
            self.env = session("T")
            for verb in (["extend", run_id, "5"], ["cancel", run_id]):
                self.assertIn("belongs to alice", self.job(*verb).stderr)
            self.env = session("S")
            self.assertEqual(self.job("extend", run_id, "5").returncode, 0)
            self.assertEqual(self.job("cancel", run_id).returncode, 0)
        finally:
            self.env = plain
        self.assertEqual(self.wait(run_id)["state"], "cancelled")

    def test_the_end_of_a_failed_run_is_shown_to_whoever_waits(self):
        run_id = self.submit("--", "echo the-reason; exit 3")
        waited = self.job("wait", run_id)
        self.assertEqual((waited.returncode, json.loads(waited.stdout)["exit_code"]), (3, 3))     # stdout is the event and nothing else
        self.assertIn("failed (exit 3)", waited.stderr)
        self.assertIn("\nthe-reason\n", waited.stderr)
        self.assertEqual(self.job("status", run_id, "--field", "exit_code").stdout, "3\n")
        self.assertEqual(self.job("status", run_id, "--field", "state").stdout, "failed\n")
        self.assertIn("it has:", self.job("status", run_id, "--field", "nonsense").stderr)
        self.assertRegex(self.job("status", run_id, "--tasks").stdout, r"failed +exit=3 +\S+s +the-reason")
        self.assertIn(run_id, self.job("list").stdout)

    def test_the_credit_is_what_was_read_less_what_was_spent(self):
        self.assertIn("not known", self.job("credit").stdout)
        later = time.strftime("%Y-%m-%d", time.localtime(time.time() + 10 * 86400))
        self.assertIn("about $100 of credit left", self.job("credit", "set", "100", "--until", later).stdout)
        self.assertIn("use it freely", self.job("credit").stdout)
        kept = self.jobs / "credit.json"
        known = json.loads(kept.read_text())
        kept.write_text(json.dumps(dict(known, read=known["read"] - 36000, hourly=1)))
        self.assertIn("about $90 ", self.job("credit").stdout)
        self.assertIn("scarce", self.job("credit", "set", "40").stdout)                      # no date: it does not expire
        self.assertIn("expired", self.job("credit", "set", "40", "--until", "2020-01-01").stdout)
        kept.unlink()
        shown = self.job("where")
        self.assertEqual(shown.returncode, 0, shown.stderr)
        self.assertRegex(shown.stdout, r"colab  \d of 3 slots busy")
        self.assertEqual(json.loads(self.job("where", "--json").stdout)["colab"]["slots"], 3)

    def test_peek_shows_what_a_running_job_has_written(self):
        run_id = self.submit("--", "mkdir $JOB_OUT/sub; seq 1 100 > $JOB_OUT/sub/progress.txt; sleep 300")
        try:
            for _ in range(30):
                listing = self.job("peek", run_id)
                if "sub/progress.txt" in listing.stdout:
                    break
                time.sleep(1)
            self.assertIn("sub/progress.txt", listing.stdout, listing.stderr)
            self.assertEqual(self.job("peek", run_id, "sub/progress.txt", "-n", "2").stdout, "99\n100\n")
            self.assertNotEqual(self.job("peek", run_id, "no-such-file").returncode, 0)
            self.assertNotEqual(self.job("peek", run_id, "../spec.json").returncode, 0)
        finally:
            self.job("cancel", run_id)
        done, _ = self.run_job("--", "echo kept > $JOB_OUT/kept.txt")
        self.assertIn("kept.txt", self.job("peek", done).stdout)
        self.assertEqual(self.job("peek", done, "kept.txt").stdout, "kept\n")

    def test_a_job_may_use_several_caches_and_save_some(self):
        saved, read = self.jobs / "cache" / "tools.tar.gz", self.jobs / "cache" / "build.tar.gz"
        options = ["--cache", "tools", "--cache-path", "tools", "--cache-save", "--cache", "build", "--cache-path", "build"]
        run_id, state = self.run_job(*options, "--", "mkdir tools build; echo t > tools/t; echo b > build/b")
        self.assertEqual(state["exit_code"], 0, self.log(run_id))
        self.assertTrue(saved.exists())
        self.assertFalse(read.exists())
        run_id, state = self.run_job("--cache", "tools", "--cache-path", "tools", "--cache", "build", "--cache-path", "build", "--", "cat tools/t; ls build")
        self.assertEqual(state["exit_code"], 2)                 # tools came back, build was never saved
        self.assertIn("t\n", self.log(run_id))
        self.assertEqual(self.result(run_id)["caches"]["tools"]["restore"]["exit_code"], 0)


class Repositories(JobCase):
    def checked_out(self, *arguments: str) -> tuple[dict, str]:
        run_id, state = self.run_job("--repo", self.repo["url"], *arguments, "--", "cat tracked.txt")
        return state, self.result(run_id).get("rev", "")

    def test_a_revision_is_a_branch_a_hash_or_the_default(self):
        self.assertEqual(self.checked_out()[1], self.repo["second"])
        self.assertEqual(self.checked_out("--rev", "side")[1], self.repo["side"])
        self.assertEqual(self.checked_out("--rev", self.repo["first"][:10])[1], self.repo["first"])
        self.assertEqual(self.checked_out("--rev", self.repo["side"])[1], self.repo["side"])

    def test_an_unknown_revision_fails_in_the_clone_at_once(self):
        run_id, state = self.run_job("--retry", "--repo", self.repo["url"], "--rev", "0" * 40, "--", "true")
        self.assertEqual((state["id"], state["failed_stage"]), (run_id, "clone"))
        self.assertNotIn("infrastructure", state)
        self.assertNotIn("the network failed", self.log(run_id))

    def host_answering(self, status: int) -> str:
        """The address of a git host that answers every request with that status."""
        class Answer(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(status)
                self.end_headers()

            def log_message(self, *arguments):
                pass
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Answer)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_port}/r.git"

    def test_a_clone_the_network_fails_is_tried_again_and_is_not_the_jobs_failure(self):
        run_id = self.submit("--retry", "--repo", self.host_answering(503), "--", "true")
        state = self.wait(run_id)
        self.assertEqual((state["id"], state["state"], state["failed_stage"], state["infrastructure"]), (run_id + "-r1", "failed", "clone", True))
        first = self.events(run_id)[-1]
        self.assertEqual((first["infrastructure"], first["retried_as"], first["exit_code"]), (True, run_id + "-r1", 128))
        self.assertIn("network failed in stage clone", first["note"])
        log = self.log(run_id)
        self.assertIn("the network failed (try 1 of 3)", log)
        self.assertIn("the network failed (try 2 of 3)", log)
        self.assertIn("the network failed in 3 of 3 tries", log)
        self.assertNotIn("retried_as", state)           # once

    def test_a_repository_that_is_not_there_or_not_allowed_fails_at_once(self):
        for status in (404, 403):
            run_id, state = self.run_job("--retry", "--repo", self.host_answering(status), "--", "true")
            self.assertEqual((state["id"], state["failed_stage"]), (run_id, "clone"), status)
            self.assertNotIn("infrastructure", state)
            self.assertNotIn("the network failed", self.log(run_id))

    def test_a_clone_that_failed_half_way_goes_on_from_what_it_has(self):
        tools = self.root / "tools-half"
        tools.mkdir()
        real = shutil.which("git")
        # The first checkout finds nothing, and the fetch it then asks for is lost to the network, once.
        (tools / "git").write_text(f"""#!/bin/bash
case " $* " in
  *" checkout "*) [ -e {tools}/checkout ] || {{ touch {tools}/checkout; exit 1; }} ;;
  *" fetch "*) [ -e {tools}/fetch ] || {{ touch {tools}/fetch; echo "fatal: unable to access 'x': SSL connection timeout" >&2; exit 128; }} ;;
esac
exec {real} "$@"
""")
        (tools / "git").chmod(0o755)
        plain = self.env
        self.env = dict(plain, PATH=f"{tools}:{plain['PATH']}")
        try:
            run_id, state = self.run_job("--repo", self.repo["url"], "--rev", self.repo["side"], "--", "cat tracked.txt")
        finally:
            self.env = plain
        self.assertEqual(state["state"], "finished", self.log(run_id))
        self.assertEqual(self.result(run_id)["rev"], self.repo["side"])
        self.assertIn("the network failed (try 1 of 3)", self.log(run_id))
        self.assertNotIn("infrastructure", state)

    def test_a_patch_is_applied_and_its_hash_recorded(self):
        work = self.repo["work"]
        (work / "tracked.txt").write_text("patched\n")
        (work / "new.txt").write_text("new\n")
        index_env = dict(os.environ, GIT_INDEX_FILE=str(self.root / "index"))
        sh("git", "-C", str(work), "add", "-A", env=index_env)
        patch = self.root / "tree.patch"
        patch.write_text(sh("git", "-C", str(work), "diff", "--cached", "--binary", "HEAD", env=index_env) + "\n")
        sh("git", "-C", str(work), "checkout", "--quiet", "--", "tracked.txt")
        (work / "new.txt").unlink()
        run_id, state = self.run_job("--repo", self.repo["url"], "--rev", self.repo["second"], "--patch", str(patch), "--", "cat tracked.txt new.txt")
        self.assertEqual(state["exit_code"], 0, self.log(run_id))
        self.assertIn("patched\nnew\n", self.log(run_id))
        self.assertEqual(self.result(run_id)["patch_sha256"], hashlib.sha256(patch.read_bytes()).hexdigest())

    def test_a_patch_that_does_not_apply_stops_the_job(self):
        patch = self.root / "bad.patch"
        patch.write_text("not a patch\n")
        run_id, state = self.run_job("--repo", self.repo["url"], "--patch", str(patch), "--", "echo must-not-run")
        self.assertEqual(state["failed_stage"], "patch")

    def test_a_cache_is_written_only_when_asked(self):
        archive = self.jobs / "cache" / "kept.tar.gz"
        common = ["--repo", self.repo["url"], "--cache", "kept", "--cache-path", "src"]
        self.run_job(*common, "--", "true")
        self.assertFalse(archive.exists())
        self.run_job(*common, "--cache-save", "--", "true")
        self.assertTrue(archive.exists())
        written = archive.stat().st_mtime_ns
        run_id, state = self.run_job(*common, "--", "true")
        self.assertEqual(archive.stat().st_mtime_ns, written)
        self.assertEqual(self.result(run_id)["stages"]["cache_restore"]["exit_code"], 0)


class Runner(JobCase):
    """The runner by itself, twice on one job root: the second run finds the first one's checkout, as after a cache restore."""

    def runner(self, root: Path, rev: str, command: str) -> dict:
        Path(f"{root}.spec.json").write_text(json.dumps({"id": "t", "repo": self.repo["url"], "rev": rev, "command": command}))
        subprocess.run([sys.executable, str(RUNNER)], env=dict(os.environ, JOB_ROOT=str(root)), capture_output=True)
        return json.loads(Path(f"{root}.result.json").read_text())

    def test_a_kept_checkout_moves_to_the_revision_and_drops_changes_to_tracked_files(self):
        root = self.root / "kept" / "root"
        root.parent.mkdir()
        self.runner(root, self.repo["first"], "echo changed > tracked.txt; echo built > untracked.txt")
        result = self.runner(root, "side", "true")
        source = root / "work" / "src"
        self.assertEqual(result["rev"], self.repo["side"])
        self.assertEqual((source / "tracked.txt").read_text(), "side\n")
        self.assertEqual((source / "untracked.txt").read_text(), "built\n")

    def test_a_build_directory_kept_without_its_checkout_gets_the_checkout_around_it(self):
        root = self.root / "bare" / "root"
        (root / "work" / "src" / "target").mkdir(parents=True)
        (root / "work" / "src" / "target" / "product").write_text("built\n")
        for rev, expected in ((self.repo["first"][:10], "first"), (None, "second")):
            result = self.runner(root, rev, "cat tracked.txt target/product")
            self.assertEqual((result["exit_code"], result["rev"]), (0, self.repo[expected]), result)


class Bucket(http.server.BaseHTTPRequestHandler):
    """Stands for the job bucket: keeps what is PUT, gives it back on GET, and wants the token."""
    objects: dict[str, bytes] = {}

    lose_answers = 0        # so many times an object is made and the answer says the server failed

    def do_PUT(self):
        if self.headers.get("x-goog-if-generation-match") == "0" and self.path in self.objects:
            self.rfile.read(int(self.headers["Content-Length"]))
            return self.answer(412)
        if Bucket.lose_answers and "/claim/" in self.path:
            Bucket.lose_answers -= 1
            self.objects[self.path] = self.rfile.read(int(self.headers["Content-Length"]))
            return self.answer(503)
        self.objects[self.path] = self.rfile.read(int(self.headers["Content-Length"]))
        self.answer(200 if self.headers.get("Authorization") == "Bearer good-token" else 403)

    def do_GET(self):
        path, _, query = self.path.partition("?")
        if query:           # a listing, two names a page
            asked = {key: value[0] for key, value in urllib.parse.parse_qs(query).items()}
            names = sorted(name[len(path):] for name in self.objects if name.startswith(path + asked["prefix"]) and name[len(path):] > asked.get("marker", ""))
            return self.answer(200, (f"<R><IsTruncated>{str(len(names) > 2).lower()}</IsTruncated>" + "".join(f"<Key>{name}</Key>" for name in names[:2]) + "</R>").encode())
        self.answer(200 if self.path in self.objects else 404, self.objects.get(self.path, b"no such object"))

    def answer(self, status: int, body: bytes = b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *arguments):
        pass


class RunnerWithBucket(unittest.TestCase):
    """The runner by itself against a stand-in for the bucket: datasets, caches by key, checkpoints."""

    @classmethod
    def setUpClass(cls):
        cls.root = Path(tempfile.mkdtemp(prefix="job-bucket-test-"))
        cls.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Bucket)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        shutil.rmtree(cls.root, ignore_errors=True)

    def runner(self, name: str, **spec) -> dict:
        root = self.root / name / "root"
        root.parent.mkdir()
        Path(f"{root}.token").write_text("good-token\n")
        Path(f"{root}.spec.json").write_text(json.dumps({"id": name, "bucket": "b", "bucket_url": f"http://127.0.0.1:{self.server.server_port}", **spec}))
        done = subprocess.run([sys.executable, str(RUNNER)], env=dict(os.environ, JOB_ROOT=str(root)), capture_output=True, text=True)
        return json.loads(Path(f"{root}.result.json").read_text()) | {"log": done.stdout + done.stderr}

    def test_the_runner_says_what_its_machine_does(self):
        with mock.patch.dict(os.environ, {"JOB_PULSE_MINUTES": "0.03"}):
            log = self.runner("beats", command="echo hello; sleep 6")["log"]
        beats = [json.loads(line[len("[job] pulse "):]) for line in log.splitlines() if line.startswith("[job] pulse ")]
        self.assertGreater(len(beats), 1, log)
        self.assertEqual(beats[-1]["cpus"], os.cpu_count())
        self.assertGreaterEqual(beats[-1]["quiet"], 2)
        self.assertLess(beats[-1]["busy"], beats[-1]["cpus"])

    def test_a_dataset_is_stored_by_one_job_and_read_by_others(self):
        made = self.runner("maker", command="mkdir -p made/deep; echo numbers > made/deep/file", data_save=[{"name": "set", "path": "made"}])
        self.assertTrue(made["data"]["set"]["stored"], made["log"])
        used = self.runner("user", command="cat inputs/deep/file", data=[{"name": "set", "path": "inputs"}])
        self.assertEqual(used["exit_code"], 0, used["log"])
        self.assertIn("numbers\n", used["log"])
        missing = self.runner("unlucky", command="echo must-not-run", data=[{"name": "absent", "path": "inputs"}])
        self.assertEqual((missing["exit_code"], missing["failed_stage"]), (1, "data"))

    def test_caches_are_fetched_and_stored_by_key(self):
        caches = [{"key": "one", "paths": ["one"], "save": True}, {"key": "two", "paths": ["two"], "save": False}]
        first = self.runner("saver", command="mkdir one two; echo 1 > one/f; echo 2 > two/f", caches=caches)
        self.assertEqual(first["caches"]["one"]["save"]["http_status"], 200, first["log"])
        self.assertEqual(sorted(name for name in Bucket.objects if "/cache/" in name), ["/b/cache/one.tar.gz"])
        self.assertEqual(first["stages"].get("cache_save"), None)       # the old single-cache names appear for one cache only
        # restored to the same absolute place, so the reader shares the saver's job root
        again = subprocess.run([sys.executable, str(RUNNER)], env=dict(os.environ, JOB_ROOT=str(self.root / "saver" / "root")), capture_output=True, text=True)
        self.assertIn("cache one restored", again.stdout)
        self.assertIn("cache two: nothing saved yet", again.stdout)

    def test_runtimes_of_a_shared_queue_take_every_task_once(self):
        results = {}
        pool = {"array": "A", "of": 7, "at_once": 2}

        def work(name: str) -> None:
            results[name] = self.runner(name, command="echo $JOB_TASK > $JOB_OUT/answer; sleep 1", pool=pool, time_cap_minutes=10)
        Bucket.lose_answers = 1         # curl asks again, is told 412, and the claim is its own all the same
        workers = [threading.Thread(target=work, args=(name,)) for name in ("one", "two")]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()
        taken = [sorted(map(int, result["tasks"])) for result in results.values()]
        self.assertEqual(sorted(taken[0] + taken[1]), list(range(1, 8)), results)
        self.assertTrue(all(taken), "both took some")
        names = [name.split("/pools/A/")[1] for name in Bucket.objects if "/pools/A/" in name]
        self.assertEqual(sorted(name.split("/")[0] for name in names), ["claim"] * 7 + ["done"] * 7 + ["out"] * 7)

    def test_a_checkpoint_puts_the_output_so_far_in_the_bucket(self):
        result = self.runner("long", command="echo partial > $JOB_OUT/so-far.txt; sleep 4", checkpoint_minutes=0.02)
        archive = self.root / "checkpoint.tar.gz"
        archive.write_bytes(Bucket.objects["/b/runs/long/out.tar.gz"])
        self.assertIn("so-far.txt", sh("tar", "-tzf", str(archive)))


class Arrays(JobCase):
    def verdict(self, array_id: str) -> dict:
        self.job("wait", "--timeout", "5", array_id)
        return json.loads((self.jobs / "arrays" / f"{array_id}.state.json").read_text())

    def test_one_event_gives_the_verdict_and_names_the_failed_members(self):
        array_id = self.submit("--array", "3", "--", "echo task $JOB_TASK of $JOB_TASKS; [ $JOB_TASK != 2 ]")
        verdict = self.verdict(array_id)
        self.assertEqual((verdict["state"], verdict["tasks"], verdict["failed"]), ("failed", 3, [array_id + "-t2"]))
        self.assertEqual(len(self.events(array_id)), 1)
        self.assertIn("task 3 of 3", self.log(array_id + "-t3"))
        self.assertEqual(self.job("wait", array_id).returncode, 1)
        self.assertEqual(set(json.loads(self.job("status", array_id).stdout)["members"]), {f"{array_id}-t{n}" for n in (1, 2, 3)})

    def test_an_array_whose_members_all_pass_is_finished(self):
        array_id = self.submit("--array", "2", "--", "true")
        self.assertEqual(self.verdict(array_id)["state"], "finished")
        self.assertEqual(self.job("wait", array_id).returncode, 0)

    def test_a_packed_array_runs_its_tasks_together_and_judges_each(self):
        array_id = self.submit("--array", "5", "--pack", "2", "--setup", "echo once-per-runtime", "--",
                               "echo task $JOB_TASK of $JOB_TASKS; echo $JOB_TASK > $JOB_OUT/answer.txt; sleep 3; [ $JOB_TASK != 4 ]")
        verdict = self.verdict(array_id)
        self.assertEqual((verdict["state"], verdict["tasks"], verdict["runs"], verdict["failed"]), ("failed", 5, 3, [array_id + "-t4"]))
        second = self.folder(array_id + "-p2")
        self.assertEqual(((second / "out" / "t3" / "answer.txt").read_text(), (second / "out" / "t4" / "answer.txt").read_text()), ("3\n", "4\n"))
        self.assertEqual((second / "out" / "t3" / "log").read_text(), "task 3 of 5\n")
        self.assertIn("[t4] task 4 of 5\n", self.log(array_id + "-p2"))
        self.assertEqual(self.log(array_id + "-p2").count("once-per-runtime\n"), 2)       # the line that names the setup, and its output
        result = self.result(array_id + "-p2")
        self.assertEqual({task: ended["exit_code"] for task, ended in result["tasks"].items()}, {"3": 0, "4": 1})
        self.assertLess(result["stages"]["command"]["seconds"], 5.5)                      # two tasks of 3 s, side by side
        members = json.loads(self.job("status", array_id).stdout)["members"]
        self.assertEqual({task[-2:]: member["state"] for task, member in members.items()},
                         {"t1": "finished", "t2": "finished", "t3": "finished", "t4": "failed", "t5": "finished"})
        self.assertEqual(members[array_id + "-t5"]["run"], array_id + "-p3")
        self.assertNotEqual(self.job("submit", "--backend", "local", "--pack", "2", "--", "true").returncode, 0)

    def test_a_shared_queue_gives_a_free_place_the_next_task(self):
        array_id = self.submit("--array", "6", "--pack", "2", "--workers", "1", "--", "echo of $JOB_TASKS; [ $JOB_TASK != 1 ] || sleep 8; [ $JOB_TASK != 4 ]")
        time.sleep(6)
        going = {task["task"][-2:]: task["state"] for task in json.loads(self.job("status", array_id, "--tasks", "--json").stdout)}
        verdict = self.verdict(array_id)
        self.assertEqual((going["t1"], going["t2"]), ("started", "finished"), going)
        self.assertEqual((verdict["state"], verdict["tasks"], verdict["failed"]), ("failed", 6, [array_id + "-t4"]))
        result = self.result(array_id + "-w1")
        self.assertLess(result["stages"]["command"]["seconds"], 13)         # the other five went by while the first one ran
        self.assertEqual((self.folder(array_id + "-w1") / "out" / "t6" / "log").read_text(), "of 6\n")
        self.assertFalse((self.jobs / "arrays" / f"{array_id}.pool").exists())

    def test_a_shared_queue_outlives_a_lost_runtime_and_gives_up_what_kills_them(self):
        mark = self.root / "mark-pool"
        array_id = self.submit("--array", "4", "--pack", "1", "--workers", "1", "--",
                               f"echo $JOB_TASK >> {mark}; [ $JOB_TASK != 2 ] || [ $(grep -c 2 {mark}) -gt 1 ] || {CancelAndRetry.LOSE_THE_RUNNER}; [ $JOB_TASK != 3 ] || {CancelAndRetry.LOSE_THE_RUNNER}")
        self.job("wait", "--timeout", "5", array_id)
        verdict = self.verdict(array_id)
        self.assertEqual((verdict["state"], verdict["failed"]), ("failed", [array_id + "-t3"]))
        self.assertEqual(sorted(mark.read_text().split()), ["1", "2", "2", "3", "3", "3", "4"])      # what had ended was not run again
        members = json.loads(self.job("status", array_id).stdout)["members"]
        self.assertIn("given up", members[array_id + "-t3"]["note"])
        self.assertEqual(members[array_id + "-t1"]["run"], array_id + "-w1")
        self.assertTrue((self.folder(array_id + "-w1") / "out" / "t1" / "log").exists())            # saved, though the run was lost
        self.assertEqual(self.events(array_id + "-w1")[-1]["continued_as"], array_id + "-w1-s1")

    def test_a_shared_queue_whose_setup_fails_is_not_tried_for_ever(self):
        array_id = self.submit("--array", "3", "--pack", "1", "--workers", "1", "--setup", "false", "--", "true")
        verdict = self.verdict(array_id)
        self.assertEqual((verdict["state"], len(verdict["failed"]), verdict["runs"]), ("failed", 3, 1))

    def test_a_shared_queue_whose_clone_the_network_fails_gets_other_runtimes_but_not_for_ever(self):
        array_id = self.submit("--array", "3", "--pack", "1", "--workers", "1", "--repo", Repositories.host_answering(self, 503), "--", "true")
        verdict = self.verdict(array_id)
        self.assertEqual((verdict["state"], len(verdict["failed"]), verdict["runs"]), ("failed", 3, 3), verdict)
        tasks = json.loads(self.job("status", array_id, "--tasks", "--json").stdout)
        self.assertNotIn("lost while", json.dumps(tasks))           # no task was begun, so none was lost
        self.assertIn("network failed in stage clone", json.dumps(tasks))

    def test_cancelling_a_shared_queue_ends_it(self):
        array_id = self.submit("--array", "5", "--pack", "1", "--workers", "2", "--", "sleep 300")
        time.sleep(5)
        self.assertEqual(self.job("cancel", array_id).returncode, 0)
        verdict = self.verdict(array_id)
        self.assertEqual((verdict["state"], len(verdict["cancelled"]), verdict["runs"]), ("cancelled", 5, 2))

    def test_cancelling_an_array_cancels_every_member(self):
        array_id = self.submit("--array", "3", "--", "sleep 300")
        time.sleep(3)
        self.assertEqual(self.job("cancel", array_id).returncode, 0)
        verdict = self.verdict(array_id)
        self.assertEqual((verdict["state"], len(verdict["cancelled"])), ("cancelled", 3))

    def test_a_member_that_died_without_reporting_still_settles_the_array(self):
        array_id = self.submit("--array", "2", "--", "sleep 6")
        time.sleep(3)
        sh("pueue", "kill", (self.folder(array_id + "-t1") / "pueue-task").read_text().strip(), env=self.env)   # SIGKILL: no last event
        time.sleep(2)
        self.job("_died", array_id + "-t1", "Killed", "137")
        verdict = self.verdict(array_id)
        self.assertEqual((verdict["state"], verdict["failed"]), ("failed", [array_id + "-t1"]))
        self.assertTrue(self.events(array_id + "-t1")[-1]["infrastructure"])


class CancelAndRetry(JobCase):
    LOSE_THE_RUNNER = "kill -9 $PPID"       # the command's parent is the runner: no result comes back, as when a runtime is lost

    def test_cancel_a_running_and_a_queued_run(self):
        running = self.submit("--", "sleep 300")
        queued = self.submit("--", "sleep 300")
        time.sleep(3)
        self.assertEqual(self.job("cancel", queued).returncode, 0)
        self.assertEqual(self.job("cancel", running).returncode, 0)
        self.assertEqual((self.wait(running)["state"], self.wait(queued)["state"]), ("cancelled", "cancelled"))
        time.sleep(3)                                                       # the queue's callback has had its say by now
        self.job("_died", running, "Killed", "143")
        self.assertEqual([event["state"] for event in self.events(running)], ["submitted", "started", "cancelled"])
        self.assertNotEqual(self.job("cancel", running).returncode, 0)      # already ended

    def test_a_lost_runner_is_infrastructure_and_is_not_retried_unasked(self):
        run_id, state = self.run_job("--", self.LOSE_THE_RUNNER)
        self.assertTrue(state["infrastructure"])
        self.assertNotIn("retried_as", state)

    def test_retry_resubmits_once_and_wait_follows_it(self):
        mark = self.root / "mark"
        run_id = self.submit("--retry", "--", f"[ -e {mark} ] || {{ touch {mark}; {self.LOSE_THE_RUNNER}; }}")
        state = self.wait(run_id)
        self.assertEqual((state["id"], state["state"]), (run_id + "-r1", "finished"))
        self.assertEqual(self.events(run_id)[-1]["retried_as"], run_id + "-r1")

    def test_retry_never_happens_twice(self):
        run_id = self.submit("--retry", "--", self.LOSE_THE_RUNNER)
        state = self.wait(run_id)
        self.assertEqual(state["id"], run_id + "-r1")
        self.assertNotIn("retried_as", state)
        self.assertFalse(self.folder(run_id + "-r1-r1").exists())

    def test_a_retried_member_keeps_its_place_in_the_array(self):
        mark = self.root / "mark-array"
        array_id = self.submit("--array", "2", "--retry", "--", f"[ $JOB_TASK = 2 ] || [ -e {mark} ] || {{ touch {mark}; {self.LOSE_THE_RUNNER}; }}")
        self.job("wait", "--timeout", "5", array_id)
        verdict = json.loads((self.jobs / "arrays" / f"{array_id}.state.json").read_text())
        self.assertEqual((verdict["state"], verdict["tasks"]), ("finished", 2))


class ColabBackend(JobCase):
    """The Colab backend against tests/fake/colab, a stand-in for the CLI: no runtime is asked of Colab."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.colab = cls.root / "colab"
        cls.colab.mkdir()
        cls.env.update(FAKE_COLAB=str(cls.colab), PATH=f"{REPO / 'tests' / 'fake'}:{cls.env['PATH']}", JOB_GROUP="default",
                       JOB_ALLOCATE_COOLDOWN="1", JOB_ALLOCATE_ATTEMPTS="3", JOB_CROWDED_RECHECK="3",
                       JOB_LOST_GRACE="1", JOB_START_GRACE="3", JOB_SILENT_LIMIT="60", JOB_FOLLOW_POLL="1")

    def colab_job(self, *arguments: str) -> tuple[str, dict]:
        done = self.job("submit", "--backend", "colab", *arguments)
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stdout.strip(), self.wait(done.stdout.strip())

    def test_a_run_owns_a_session_from_creation_to_release(self):
        script = self.root / "s.sh"
        script.write_text("echo script-ran; echo out > $JOB_OUT/o.txt\n")
        run_id, state = self.colab_job("--machine", "t4-highmem", "--script", str(script))
        self.assertEqual((state["state"], state["exit_code"], state["machine"], state["balance"]), ("finished", 0, "t4-highmem", 500.0), self.log(run_id))
        self.assertNotIn("compute_units", state)                  # no rate has been measured for that machine
        self.assertIn("script-ran\n", self.log(run_id))
        self.assertEqual((self.folder(run_id) / "out" / "o.txt").read_text(), "out\n")
        self.assertFalse((self.colab / ("job-" + run_id)).exists())
        self.assertEqual(self.colab_job("--high-mem", "--", "true")[1]["machine"], "cpu-highmem")
        (self.colab / "rate").write_text("1.76")                  # now Colab says what the account is using
        run_id, state = self.colab_job("--machine", "t4-highmem", "--", "sleep 2")
        self.assertIn("uses 1.76 compute units per hour", self.log(run_id))
        self.assertGreater(state["compute_units"], 0)
        self.assertIn("1.76 CU/h", next(line for line in self.job("machines").stdout.splitlines() if line.split()[:1] == ["t4-highmem"]))
        (self.colab / "rate").unlink()

    def test_any_goes_to_colab_when_compute_engine_is_not_to_be_had(self):
        done = self.job("submit", "--backend", "any", "--", "true")
        self.assertEqual((done.returncode, len(done.stdout.split())), (0, 1), done.stderr)      # the id alone on stdout
        self.assertIn("on Colab (cpu-highmem)", done.stderr)
        self.assertEqual(self.wait(done.stdout.strip())["machine"], "cpu-highmem")
        self.assertNotEqual(self.job("submit", "--backend", "any", "--machine", "t4", "--", "true").returncode, 0)

    def test_a_packed_task_says_what_it_used(self):
        done = self.job("submit", "--backend", "colab", "--array", "2", "--pack", "2", "--",
                        "[ $JOB_TASK = 1 ] || python3 -c 'b = bytearray(200 << 20); x = sum(range(40000000))'")
        array_id = done.stdout.strip()
        self.job("wait", array_id)
        idle, busy = json.loads(self.job("status", array_id, "--tasks", "--json").stdout)
        self.assertLess(idle["cpu_seconds"], 0.3)
        self.assertGreater(busy["cpu_seconds"], 0.3)
        self.assertGreater(busy["peak_process_mb"], 190)
        self.assertEqual((idle["exit_code"], busy["exit_code"]), (0, 0))

    def test_fetching_from_a_running_job_brings_whole_files(self):
        done = self.job("submit", "--backend", "colab", "--array", "2", "--pack", "2", "--",
                        "seq 100000 > $JOB_OUT/big.txt; [ $JOB_TASK = 1 ] || sleep 45")
        array_id = done.stdout.strip()
        for _ in range(60):
            if self.job("status", array_id, "--tasks").stdout.split("\n")[0].split()[1:2] == ["finished"]:
                break
            time.sleep(1)
        tasks = [line.split() for line in self.job("status", array_id, "--tasks").stdout.splitlines()]
        self.assertEqual([task[:2] for task in tasks], [[array_id + "-t1", "finished"], [array_id + "-t2", "started"]])
        for _ in range(30):     # the runner lists its files every 20 s
            pulled = self.job("_pull", array_id + "-t1")
            if "\t" in pulled.stdout and (Path(pulled.stdout.split("\t")[0]) / "big.txt").exists():
                break
            time.sleep(1)
        source, place = pulled.stdout.strip().split("\t")
        self.assertEqual(place, f"{array_id}-p1/out/t1/")
        self.assertEqual((Path(source) / "big.txt").read_text().splitlines()[-1], "100000")
        self.assertIn("still running", pulled.stderr)
        self.assertFalse((Path(source).parent / "t2").exists())
        self.assertIn("only the end of", self.job("peek", array_id + "-p1", "t1/big.txt").stderr)
        self.job("wait", array_id)
        ended = self.job("_pull", array_id + "-t2").stdout.strip()
        self.assertEqual(ended, f"{self.folder(array_id + '-p1')}/out/t2/\t{array_id}-p1/out/t2/")
        self.assertFalse((self.folder(array_id + "-p1") / "live").exists())
        self.assertNotEqual(self.job("_pull", array_id + "-t9").returncode, 0)

    def test_a_full_account_is_waited_for_and_not_counted_as_refusals(self):
        (self.colab / "job-another-run").mkdir()
        (self.colab / "refuse").write_text("crowded\ncrowded\ncrowded\n")       # as many as the refusals of the other kind that fail a run
        try:
            run_id, state = self.colab_job("--", "true")
        finally:
            shutil.rmtree(self.colab / "job-another-run")
        self.assertEqual(state["state"], "finished", self.log(run_id))
        self.assertEqual(self.log(run_id).count("waiting for one to end"), 3)
        self.assertNotIn("no runtime (attempt", self.log(run_id))

    def test_a_connection_lost_before_the_job_began_sends_it_again(self):
        (self.colab / "drop").write_text("before\n")
        run_id, state = self.colab_job("--", "echo ran >> $JOB_OUT/o.txt")
        self.assertEqual(state["state"], "finished", self.log(run_id))
        self.assertIn("lost before the job began (attempt 1 of 3)", self.log(run_id))
        self.assertEqual((self.folder(run_id) / "out" / "o.txt").read_text(), "ran\n")
        (self.colab / "drop").write_text("before\nbefore\nbefore\n")
        run_id, state = self.colab_job("--", "true")
        self.assertEqual((state["state"], state["infrastructure"]), ("failed", True), self.log(run_id))

    def test_a_connection_lost_while_the_job_runs_does_not_lose_the_job(self):
        (self.colab / "drop").write_text("during\n")
        run_id, state = self.colab_job("--", "sleep 6; echo ran >> $JOB_OUT/o.txt; exit 3")
        self.assertEqual((state["state"], state["exit_code"]), ("failed", 3), self.log(run_id))
        self.assertNotIn("infrastructure", state)
        self.assertIn("the job is there", self.log(run_id))
        self.assertEqual((self.folder(run_id) / "out" / "o.txt").read_text(), "ran\n")       # once

    def test_a_pack_that_never_reported_fails_its_tasks_in_the_verdict(self):
        (self.colab / "drop").write_text("died\n")
        done = self.job("submit", "--backend", "colab", "--array", "4", "--pack", "2", "--", "true")
        self.assertEqual(done.returncode, 0, done.stderr)
        array_id = done.stdout.split()[0]
        waited = self.job("wait", array_id)
        verdict = json.loads(waited.stdout)
        self.assertEqual((waited.returncode, verdict["state"], verdict["tasks"], verdict["runs"]), (1, "failed", 4, 2))
        self.assertEqual(verdict["failed"], [f"{array_id}-t1", f"{array_id}-t2"])
        members = json.loads(self.job("status", array_id).stdout)["members"]
        self.assertEqual([members[f"{array_id}-t{task}"]["state"] for task in (1, 2, 3, 4)], ["failed", "failed", "finished", "finished"])

    def test_the_log_of_a_run_without_one_is_explained(self):
        for run_id, said in (("no-such-run", "no run"), ("waiting", "no log yet")):
            if run_id == "waiting":
                (self.folder("waiting")).mkdir(parents=True)
            done = self.job("log", run_id)
            self.assertEqual(done.returncode, 1)
            self.assertIn(said, done.stderr)
            self.assertNotIn("Traceback", done.stderr)

    def test_other_refusals_are_asked_again_a_number_of_times_and_then_fail_the_run(self):
        (self.colab / "refuse").write_text("busy\n")
        run_id, state = self.colab_job("--", "true")
        self.assertEqual(state["state"], "finished")
        self.assertEqual(self.log(run_id).count("no runtime (attempt"), 1)
        (self.colab / "refuse").write_text("busy\nbusy\nbusy\ncrowded\n")             # "crowded" with no session of ours open counts too
        run_id, state = self.colab_job("--retry", "--", "true")
        (self.colab / "refuse").unlink()
        self.assertEqual((state["state"], state["allocation_refused"]), ("failed", True))
        self.assertNotIn("retried_as", state)
        self.assertIn("refused", next(line for line in self.job("machines").stdout.splitlines() if line.split()[:1] == ["cpu"]))


class Machines(unittest.TestCase):
    """Names: what a job may ask of Colab, and what a Compute Engine machine is called."""

    @classmethod
    def setUpClass(cls):
        loader = importlib.machinery.SourceFileLoader("job_node", str(JOB))
        cls.job = importlib.util.module_from_spec(importlib.util.spec_from_loader("job_node", loader))
        loader.exec_module(cls.job)

    def test_a_machine_costs_its_cpus_its_memory_and_its_disk(self):
        known = {"series": {"e2": {"spot": {"core": 0.01, "ram": 0.001}, "on_demand": {"core": 0.02, "ram": 0.003}}, "c3": {"spot": {"core": 0.01}}},
                 "shapes": {"e2-standard-8": [8, 32], "c3-standard-4": [4, 16]}, "disk_gb_month": 0.073}
        self.assertAlmostEqual(self.job.dollars_an_hour("e2-standard-8", True, known=known), 0.112)
        self.assertAlmostEqual(self.job.dollars_an_hour("e2-standard-8", False, 100, known=known), 0.266)
        for unknown in ("c3-standard-4", "e2-standard-2", "n2-standard-8", None):      # no price is better than a wrong one
            self.assertIsNone(self.job.dollars_an_hour(unknown, True, known=known))
        self.assertIsNone(self.job.dollars_an_hour("e2-standard-8", True, known={}))

    def test_a_machine_is_advised_only_if_its_own_quota_has_room(self):
        quotas = (9, {"C3_CPUS": 2, "SSD_TOTAL_GB": 300}, {})
        self.assertEqual((self.job.cpus_left("c3-standard-8", quotas), self.job.cpus_left("c3d-standard-8", quotas)), (2, 9))
        self.assertEqual(self.job.fits_now(quotas), "c3d-standard-8")
        self.assertEqual(self.job.fits_now((31, {"C3_CPUS": 24}, {})), "c3-standard-8")
        self.assertEqual(self.job.fits_now((5, {"C3_CPUS": 2}, {})), "c3d-standard-4")
        self.assertIsNone(self.job.fits_now((2, {}, {})))
        self.assertIsNone(self.job.fits_now((31, {"SSD_TOTAL_GB": 20}, {})))
        self.assertIn("--machine c3d-standard-8", self.job.advice(False, "c3d-standard-8", {"plenty": True}))
        self.assertIn("both are full", self.job.advice(False, None, {"plenty": True}))

    def test_a_run_waits_for_room_in_the_quota_without_asking_again_and_again(self):
        job, asked, said = self.job, [], []
        refusal = "Quota 'C3_CPUS' exceeded.  Limit: 24.0 in region x."
        answers = [subprocess.CompletedProcess([], 1, "", refusal), subprocess.CompletedProcess([], 0, "made", "")]
        rooms = iter([2, 2, 2, 24])         # said once, then looked at until there is room
        with tempfile.TemporaryDirectory() as folder, open(Path(folder) / "log", "wb") as log:
            meta = {"id": "r", "bucket": "b", "machine": "c3-standard-8", "spot": True}
            with mock.patch.multiple(job, storage=lambda: {"JOB_BUCKET_ACCOUNT": "a"}, project=lambda: "p", gce_zones=lambda: ["x-a"], ALLOCATE_COOLDOWN=0,
                                     ALLOCATE_ATTEMPTS=1, gce_free=lambda: (31, {"C3_CPUS": next(rooms)}, {})), \
                 mock.patch.object(job.subprocess, "run", lambda *a, **k: asked.append(a) or answers.pop(0)):
                run = job.Gce(meta, Path(folder), log)
                run.say = said.append
                run.create()
                self.assertEqual((run.zone, len(asked), len(said)), ("x-a", 2, 1))
                self.assertIn("waiting for room in the quota", said[0])
                answers.append(subprocess.CompletedProcess([], 1, "", refusal))
                with self.assertRaises(job.AllocationRefused) as never:         # 44 CPUs never fit in 24
                    job.Gce(dict(meta, machine="c3-standard-44"), Path(folder), log).create()
                self.assertIn("can never hold", str(never.exception))

    def line(self, machines: dict[str, str], free: int, regional: dict, stamps: dict[str, float] | None = None) -> list[str]:
        """Which of these waiting runs (id: machine, in their order) `dispatch` starts."""
        job, started = self.job, []
        with tempfile.TemporaryDirectory() as folder:
            for run_id, machine in machines.items():
                (Path(folder) / run_id).mkdir()
                (Path(folder) / run_id / "meta.json").write_text(json.dumps({"machine": machine}))
                if run_id in (stamps or {}):
                    stamp = Path(folder) / run_id / ("dispatched" if run_id.startswith("on") else "passed")
                    stamp.touch()
                    os.utime(stamp, (time.time() - stamps[run_id],) * 2)
            tasks = {str(number): {"group": "gce", "label": "job:" + run_id, "status": {"Running": {}} if run_id.startswith("on") else {"Stashed": {"enqueue_at": None}}}
                     for number, run_id in enumerate(machines, 8)}         # 8, 9, 10: in the order of numbers, not of their texts
            names = {str(number): run_id for number, run_id in enumerate(machines, 8)}
            with mock.patch.multiple(job, JOBS=Path(folder), RUNS=Path(folder), pueue_tasks=lambda: tasks, gce_free=lambda: (free, regional, {}),
                                     pueue=lambda verb, number: started.append(names[number])), mock.patch.dict(job._cached, {"limits": {"": 32, "C3_CPUS": 24}}):
                job.dispatch(options=True)
        return started

    def test_the_line_for_cpus_starts_what_fits_in_order(self):
        big, small = "c3-standard-8", "c3d-standard-4"
        self.assertEqual(self.line({"a": big, "b": small, "c": small}, 7, {"C3_CPUS": 0}), ["b"])                 # 7 - 4 leaves 3
        self.assertEqual(self.line({"a": big, "b": big, "c": small}, 12, {"C3_CPUS": 24}), ["a", "c"])
        self.assertEqual(self.line({"a": big, "b": big, "c": big, "d": big}, 31, {"C3_CPUS": 8}), ["a"])           # the family's own quota
        self.assertEqual(self.line({"a": small, "b": small}, 31, {"SSD_TOTAL_GB": 60}), ["a"])
        self.assertEqual(self.line({"on1": big, "a": small}, 8, {"C3_CPUS": 24}, {"on1": 30}), [])                 # its machine is being made
        self.assertEqual(self.line({"on1": big, "a": small}, 8, {"C3_CPUS": 24}, {"on1": 9000}), ["a"])
        self.assertEqual(self.line({"a": big, "b": small}, 7, {}), [])                                             # Google did not answer
        self.assertEqual(self.line({"a": big, "b": small}, 7, {"C3_CPUS": 24}, {"a": 3600}), ["b"])
        self.assertEqual(self.line({"a": big, "b": small}, 7, {"C3_CPUS": 24}, {"a": 5 * 3600}), [])               # passed for long enough
        self.assertEqual(self.line({"a": "c3-standard-44", "b": small}, 7, {"C3_CPUS": 24}), ["a", "b"])           # never fits: it starts, to fail
        self.assertEqual([self.job.cpus_of(name) for name in ("e2-micro", "c3-highcpu-22", "c3-standard-22-lssd", "e2-custom-4-8192")], [2, 22, 22, 4])

    def test_a_task_killed_for_memory_runs_once_more_alone(self):
        source = RUNNER.read_text()
        runner = types.ModuleType("runner")
        exec(compile(source[:source.rindex("main()")], str(RUNNER), "exec"), runner.__dict__)
        kills = iter(range(1000))
        runner.memory_kills, runner.memory_available, runner.POOL_LOOK = lambda: next(kills), lambda: None, 1
        with tempfile.TemporaryDirectory() as folder, open(os.devnull, "w") as nowhere, mock.patch("sys.stdout", nowhere):
            out, marks = Path(folder) / "out", Path(folder) / "marks"
            out.mkdir()
            command = f"echo $JOB_TASK $(ls {folder}/on 2>/dev/null | wc -l) >> {marks}; mkdir -p {folder}/on; touch {folder}/on/$JOB_TASK; sleep 1; rm {folder}/on/$JOB_TASK; [ $JOB_TASK != 1 ] || [ $(grep -c '^1 ' {marks}) -gt 1 ] || exit 137; [ $JOB_TASK != 2 ] || exit 137"
            spec = {"id": "r", "command": command, "pool": {"array": "a", "of": 4, "at_once": 2, "folder": folder + "/store"}}
            (Path(folder) / "store").mkdir()
            result = {"machine": {"memory_mb": 1000}}
            runner.shell_pool(Path(folder) / "root", spec, command, Path(folder), dict(os.environ), runner.Cap(Path(folder) / "root", spec | {"time_cap_minutes": 10}, time.monotonic()), out, result)
            tasks = result["tasks"]
            self.assertEqual([tasks[str(number)]["exit_code"] for number in range(1, 5)], [0, 137, 0, 0])
            self.assertIn("then run alone", tasks["1"]["note"])
            self.assertIn("also when it ran alone", tasks["2"]["note"])
            self.assertEqual([line.split()[1] for line in marks.read_text().splitlines()[-2:]], ["0", "0"])      # nobody beside them

    def test_a_machine_that_could_not_be_prepared_is_replaced_within_the_run(self):
        job = self.job
        for bad, made in ((1, 2), (9, 3)):
            machines, deleted, present = [], [], set()
            with tempfile.TemporaryDirectory() as folder, open(Path(folder) / "log", "wb") as log:
                run = job.Gce({"id": "r", "bucket": "b", "machine": "e2-standard-2"}, Path(folder), log)

                def create():
                    machines.append(1)
                    (Path(folder) / "instance").write_text("{}")
                    present.update({"runs/r/vm/done"} | ({"runs/r/vm/unprepared"} if len(machines) <= bad else set()))
                run.create, run.follow = create, lambda limit: 0
                with mock.patch.multiple(job, instance_delete=lambda *a: deleted.append(1) or True, bucket_url=lambda bucket, name: name,
                                         bucket_names=lambda bucket, prefix: sorted(name for name in present if name.startswith(prefix)),
                                         cloud=lambda method, name: present.discard(name)):
                    if made == 2:
                        self.assertEqual(run.execute(None), 0)
                        self.assertEqual(present, {"runs/r/vm/done"})       # what the first one left is gone
                    else:
                        with self.assertRaisesRegex(RuntimeError, "never began"):
                            run.execute(None)
            self.assertEqual((len(machines), len(deleted)), (made, min(bad, made)))

    def test_colab_machines_become_the_cli_options(self):
        self.assertEqual(self.job.colab_flags("cpu"), [])
        self.assertEqual(self.job.colab_flags("cpu-highmem"), ["--high-mem"])
        self.assertEqual(self.job.colab_flags("a100-highmem"), ["--gpu", "A100", "--high-mem"])
        self.assertEqual(self.job.colab_flags("v5e1"), ["--tpu", "V5E1"])
        for name in ("l4-highmem", "e2-standard-8", "gpu", ""):
            self.assertIsNone(self.job.colab_flags(name), name)
        self.assertEqual(self.job.machine_of({"backend": "colab", "high_mem": True}), "cpu-highmem")     # a run from before --machine

    def test_a_machine_is_named_after_its_run_within_what_names_allow(self):
        for run_id in ("20261214-113545-smoke-a", "20261214-113545-Odd_Name.With.Dots-t12-r1", "20261214-113545-" + "x" * 80):
            name = self.job.instance_name(run_id)
            self.assertRegex(name, r"^job-[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
            self.assertLessEqual(len(name), 63)
        self.assertNotEqual(self.job.instance_name("20261214-113545-" + "x" * 80), self.job.instance_name("20261214-113545-" + "x" * 81))

    def test_submit_checks_the_machine(self):
        with tempfile.TemporaryDirectory() as scratch:
            environment = dict(os.environ, JOBS_DIR=scratch, JOB_STORAGE="/nonexistent")
            for arguments in (["--backend", "colab", "--machine", "e2-standard-8"], ["--backend", "gce", "--machine", "e2-standard-8"],
                              ["--backend", "local", "--on-demand"], ["--backend", "colab", "--disk", "50"]):
                done = subprocess.run([sys.executable, str(JOB), "submit", *arguments, "--", "true"], env=environment, capture_output=True, text=True)
                self.assertNotEqual(done.returncode, 0, arguments)
                self.assertIn("job submit:", done.stderr)


class Health(unittest.TestCase):
    """What `job health` calls trouble, and who is told."""

    @classmethod
    def setUpClass(cls):
        loader = importlib.machinery.SourceFileLoader("job_health", str(JOB))
        cls.job = importlib.util.module_from_spec(importlib.util.spec_from_loader("job_health", loader))
        loader.exec_module(cls.job)

    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="jh-", dir="/tmp"))         # a socket's path must be short
        self.addCleanup(shutil.rmtree, self.root, True)
        for name in ("runs", "arrays", "home/.claude/sessions"):
            (self.root / name).mkdir(parents=True)
        patches = mock.patch.multiple(self.job, JOBS=self.root, RUNS=self.root / "runs", ARRAYS=self.root / "arrays", EVENTS=self.root / "events.jsonl")
        patches.start()
        self.addCleanup(patches.stop)

    def run_of(self, name: str, pulses: list[dict], up: float = 60, backend: str = "gce", **meta) -> dict:
        """A run whose machine has been up for so many minutes, with these reports, five minutes apart, the last one now."""
        folder = self.root / "runs" / name
        folder.mkdir()
        spec = {"id": name, "backend": backend, "machine": "c3-standard-8", "owner": "me", **meta}
        (folder / "meta.json").write_text(json.dumps(spec))
        for stamp in ("pid", "instance"):
            (folder / stamp).write_text("{}")
            os.utime(folder / stamp, (time.time() - up * 60,) * 2)
        last = meta.get("heard", 0)
        (folder / "log").write_text("".join("[job] pulse " + json.dumps({"time": time.time() - 60 * (last + 5 * (len(pulses) - 1 - number)), "cpus": 8, "quiet": 0, **pulse}) + "\n"
                                            for number, pulse in enumerate(pulses)))
        return spec

    def verdict(self, *arguments, waiting: bool = False, **more) -> str | None:
        spec = self.run_of(*arguments, **more)
        found = self.job.trouble_of(spec["id"], spec, waiting)
        return found and found[0]

    def test_a_machine_that_does_nothing_is_told_from_one_that_works(self):
        idle, works = {"busy": 0.02, "quiet": 1500}, {"busy": 1.0, "quiet": 9000}
        self.assertEqual(self.verdict("a", [works, idle, idle, idle]), "idle")
        self.assertIsNone(self.verdict("b", [works] * 12))                                  # one core, in silence: it works
        self.assertIsNone(self.verdict("c", [idle, idle, works]))
        self.assertIsNone(self.verdict("d", [idle] * 2))                                    # too early to say
        self.assertIsNone(self.verdict("e", [{"busy": 0.02, "quiet": 5}] * 4))              # it still writes
        self.assertEqual(self.verdict("f", [{"busy": 0.02, "quiet": 5}] * 6), "idle")       # but not for ever
        self.assertIsNone(self.verdict("g", [idle | {"gpu_percent": 90}] * 6))
        self.assertIsNone(self.verdict("k", [{"busy": 1.0, "cpus": 22, "quiet": 5000}] * 8))        # one process on a large machine
        self.assertEqual(self.verdict("h", [works], heard=40), "silent")
        self.assertIsNone(self.verdict("l", [idle] * 8, heard=40, backend="colab"))         # a lost connection is not a lost job
        self.assertIsNone(self.verdict("n", [], up=300, backend="colab", contact={"kind": "user"}))
        self.assertEqual(self.verdict("m", [works], up=500, time_cap_minutes=240, backend="colab", contact={"kind": "user"}), "no-machine")
        self.assertEqual(self.verdict("i", [works], up=200, time_cap_minutes=120), "over-cap")
        self.assertIsNone(self.verdict("j", [], up=200))                                    # of before runs said whom to tell: no report is no sign

    def test_at_its_cap_a_job_is_told_of_and_again_at_the_next(self):
        works, posts = {"busy": 1.0, "quiet": 60}, []
        spec = self.run_of("cap", [works], up=130, time_cap_minutes=120, cap_grace_minutes=60, contact={"kind": "user"})
        what, why = self.job.trouble_of("cap", spec, False)
        self.assertEqual(what, "over-cap")
        self.assertIn("job extend cap MINUTES", why)
        self.assertIn("1.0 of 8 CPUs", why)

        def check() -> None:
            found = self.job.trouble_of("cap", spec, False)
            with mock.patch.multiple(self.job, troubles=lambda: [{"id": "cap", "what": found[0], "why": found[1], "contact": {"kind": "agent", "session": "gone"}, "cap": self.job.cap_of(spec)}] if found else [],
                                     send_mail=lambda subject, *rest: posts.append(subject)):
                self.job.check(None)
        check()
        check()
        self.assertEqual(len(posts), 1)                 # at once, though it is an agent's: it is urgent
        (self.root / "runs" / "cap" / "cap").write_text("240\n")
        self.assertIsNone(self.job.trouble_of("cap", spec, False))
        check()
        (self.root / "runs" / "cap" / "cap").write_text("125\n")
        check()
        self.assertEqual(len(posts), 2)
        self.assertEqual(self.job.limit_of(spec), (125 + 60 + self.job.GUARD_MINUTES) * 60)
        pool = self.run_of("pool", [works | {"over_cap": {"7": 70}}], up=300, time_cap_minutes=720, cap_grace_minutes=60, pool={"task_cap_minutes": 60, "array": "a"}, contact={"kind": "user"})
        self.assertIn("t7 (70 min)", self.job.trouble_of("pool", pool, False)[1])

    def test_a_long_wait_is_trouble(self):
        spec = self.run_of("w", [])
        self.assertIsNone(self.job.trouble_of("w", spec, True))
        os.utime(self.root / "runs" / "w" / "meta.json", (time.time() - 9 * 3600,) * 2)
        self.assertEqual(self.job.trouble_of("w", spec, True)[0], "waits")
        (self.root / "runs" / "w" / "instance").unlink()
        os.utime(self.root / "runs" / "w" / "pid", (time.time() - 2 * 3600,) * 2)
        self.assertEqual(self.job.trouble_of("w", spec, False)[0], "no-machine")

    def test_an_agent_is_written_to_in_its_inbox_and_once(self):
        path, heard, mails = str(self.root / "s.sock"), [], []
        inbox = socket.socket(socket.AF_UNIX)
        inbox.bind(path)
        inbox.listen()

        def listen() -> None:
            while True:
                try:
                    connection, _ = inbox.accept()
                except OSError:
                    return
                heard.append(json.loads(connection.makefile().readline()))
        threading.Thread(target=listen, daemon=True).start()
        self.addCleanup(inbox.close)
        (self.root / "home/.claude/sessions/1.json").write_text(json.dumps({"sessionId": "S", "messagingSocketPath": path}))
        agent, gone = {"kind": "agent", "session": "S", "name": "Ann", "host": "h"}, {"kind": "agent", "session": "T", "name": "Bob", "host": "h"}
        for name, contact in (("bad", agent), ("lost", gone), ("seen", agent), ("again", agent)):
            self.run_of(name, [], contact=contact)
        stuck = [{"id": "bad", "what": "idle", "why": "it sleeps", "owner": "me", "contact": agent}, {"id": "lost", "what": "idle", "why": "it sleeps", "owner": "me", "contact": gone}]
        for number in (1, 2):       # an array's runs, for the same agent, go in the same message
            self.run_of(f"many-p{number}", [], contact=agent, array={"id": "many"})
            stuck.append({"id": f"many-p{number}", "what": "waits", "why": "it waits", "owner": "me", "contact": agent})
        with mock.patch.multiple(self.job, troubles=lambda: list(stuck), send_mail=lambda subject, *rest: mails.append(subject)), mock.patch.object(Path, "home", lambda: self.root / "home"):
            self.job.check(None)
            back, stuck[:] = stuck[:], []
            self.job.check(None)                                                            # it works again, then sleeps again: told already
            stuck[:] = back
            stamp = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            (self.root / "runs" / "seen" / "waited").touch()
            (self.root / "events.jsonl").write_text("".join(json.dumps(event) + "\n" for event in (
                {"id": "bad", "state": "failed", "time": stamp, "exit_code": 3}, {"id": "seen", "state": "failed", "time": stamp, "exit_code": 3},
                {"id": "again", "state": "failed", "time": stamp, "retried_as": "again-r1"}, {"id": "bad", "state": "finished", "time": stamp})))
            self.job.check(None)
            self.job.check(None)
            time.sleep(0.5)
            said = [message["message"]["content"] for message in heard]
            self.assertEqual(len(said), 2, said)
            self.assertIn("it sleeps", said[0])
            self.assertIn("many-p1 and 1 more of its array", said[0])
            self.assertIn("exit 3", said[1])
            self.assertEqual(mails, [])                                                     # Bob's agent may still come back
            with mock.patch.object(self.job, "NOTICE_PATIENCE", 0):
                self.job.check(None)
            self.assertEqual(len(mails), 1)
            self.assertIn("lost", mails[0])
        self.assertEqual(list((self.root / "notices").glob("*.json")), [])

    def test_an_agent_elsewhere_is_reached_through_remote_control(self):
        agent = {"kind": "agent", "session": "gone", "remote": "session_X", "name": "Ann", "host": "h"}
        notice = {"made": time.time(), "subject": "s", "stuck": True, "owner": "me", "contact": agent, "text": "[automatic] it sleeps"}
        sent = []

        def claude(answer: str):
            return lambda command, **_: sent.append(command) or subprocess.CompletedProcess(command, 0, answer, "")
        with mock.patch.object(Path, "home", lambda: self.root / "home"):
            with mock.patch.object(self.job.subprocess, "run", claude('{"ok":true}\n')):
                self.assertTrue(self.job.tell(notice))
            self.assertEqual(sent[0][:5], ["claude", "-p", "[automatic] it sleeps", "--cloud", "session_X"])
            self.assertIsNone(self.job.claude_login())
            with mock.patch.object(self.job.subprocess, "run", claude('{"ok":false,"error":"OAuth access token has been revoked. (HTTP 401)"}\n')):
                self.assertFalse(self.job.tell(notice))
            self.assertIn("login fails", self.job.claude_login())
            (self.root / "push.json").unlink()
            (self.root / "home/.claude/.credentials.json").write_text(json.dumps({"claudeAiOauth": {"refreshTokenExpiresAt": (time.time() + 86400) * 1000}}))
            self.assertIn("login ends", self.job.claude_login())

    def test_a_report_has_one_set_of_figures_for_text_and_mail(self):
        blocks = [("title", "Day"), ("table", ("run", "cost"), [("2026-a", "$1.50"), ("b<c", "$10.00")], ("all", "$11.50"))]
        self.assertIn("  2026-a   $1.50\n  b<c     $10.00\n  all     $11.50", self.job.as_text(blocks))
        page = self.job.as_html(blocks)
        self.assertIn("b&lt;c", page)
        self.assertEqual(page.count("<tr>"), 4)


class Preparation(unittest.TestCase):
    """lib/gce-startup.sh: the part that prepares a machine, run with stand-ins for what it calls."""

    def prepare(self, stalls: int, uv: bool = True) -> tuple[str, list[str]]:
        text = (REPO / "lib" / "gce-startup.sh").read_text()
        part = text[text.index('  steps=""'):text.index('  echo "[job] prepared:')]
        with tempfile.TemporaryDirectory() as folder:
            part = part.replace("/var/log/job-prepare.log", folder + "/prepare.log")
            stubs = f"""set -u
            updates=none; fuser() {{ :; }}; ps() {{ :; }}; systemctl() {{ :; }}; dpkg() {{ :; }}; sed() {{ :; }}; sleep() {{ :; }}
            curl() {{ echo "echo installer"; }}
            uv() {{ {'true' if uv else 'false'}; }}
            timeout() {{
              case "$*" in
                *--download-only*) echo "$1" >> {folder}/limits; [ "$(wc -l < {folder}/limits)" -gt {stalls} ];;
                *) true;;
              esac
            }}
            """
            done = subprocess.run(["bash", "-c", stubs + part + '\necho "prepared=$prepared steps:$steps"'], capture_output=True, text=True)
            limits = Path(folder, "limits")
            return done.stdout + done.stderr, limits.read_text().split() if limits.exists() else []

    def test_a_slow_mirror_is_given_more_time_at_each_attempt(self):
        said, limits = self.prepare(stalls=2)
        self.assertIn("prepared=yes", said)
        self.assertEqual(limits, ["25", "90", "400"])
        self.assertLess(said.index(" uv "), said.index(" package lists "))       # uv does not wait for the packages

    def test_a_machine_that_was_not_prepared_runs_nothing(self):
        for case in (dict(stalls=9), dict(stalls=0, uv=False)):
            said, _ = self.prepare(**case)
            self.assertIn("prepared= ", said)
            self.assertIn("nothing was run on it", said)
        script = (REPO / "lib" / "gce-startup.sh").read_text()
        self.assertRegex(script, r'if \[ "\$prepared" \]; then\n  JOB_ROOT=\$ROOT python3 /content/job_runner.py')


class Client(unittest.TestCase):
    """The workstation command's --worktree: which revision and which patch stand for a working tree. No node is contacted."""

    @classmethod
    def setUpClass(cls):
        loader = importlib.machinery.SourceFileLoader("job_client", str(CLIENT))
        cls.client = importlib.util.module_from_spec(importlib.util.spec_from_loader("job_client", loader))
        loader.exec_module(cls.client)
        cls.root = Path(tempfile.mkdtemp(prefix="job-client-test-"))
        cls.repo = make_repository(cls.root)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.root, ignore_errors=True)

    def test_a_tree_is_its_newest_pushed_commit_plus_a_patch_of_everything_after(self):
        work = self.repo["work"]
        (work / "tracked.txt").write_text("local commit\n")
        sh("git", "-C", str(work), "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "--quiet", "-am", "local only")
        (work / "tracked.txt").write_text("uncommitted\n")
        (work / "untracked.txt").write_text("untracked\n")
        before = sh("git", "-C", str(work), "status", "--porcelain")
        repo, rev, patch = self.client.worktree(work, None, None)
        self.assertEqual(sh("git", "-C", str(work), "status", "--porcelain"), before)      # the tree's index is as it was
        self.assertEqual(rev, self.repo["second"])
        fresh = self.root / "fresh"
        sh("git", "clone", "--quiet", repo, str(fresh))
        sh("git", "-C", str(fresh), "checkout", "--quiet", "--detach", rev)
        subprocess.run(["git", "-C", str(fresh), "apply"], input=patch, check=True)
        self.assertEqual((fresh / "tracked.txt").read_text(), "uncommitted\n")
        self.assertEqual((fresh / "untracked.txt").read_text(), "untracked\n")

    def test_a_profile_stands_for_its_options(self):
        folder = self.root / "profiled" / "deep"
        folder.mkdir(parents=True)
        (folder.parent / ".job-profiles").write_text("# ours\n[gate]\n--backend gce --retry   # spot\n--setup 'uv venv && echo \"a b\"'\n--time-cap 60\n\n[other]\n--high-mem\n")
        before = os.getcwd()
        os.chdir(folder)
        try:
            expanded = self.client.with_profiles(["--name", "x", "--profile", "gate", "--time-cap", "90"])
            self.assertEqual(expanded, ["--name", "x", "--backend", "gce", "--retry", "--setup", 'uv venv && echo "a b"', "--time-cap", "60", "--time-cap", "90"])
            self.assertEqual(self.client.with_profiles(["--profile=other"]), ["--high-mem"])
            with self.assertRaises(SystemExit) as missing:
                self.client.with_profiles(["--profile", "absent"])
            self.assertIn("it has: gate other", str(missing.exception))
            (folder / ".job-profiles").write_text("[bad]\n--retry -- rm\n")
            with self.assertRaises(SystemExit):
                self.client.with_profiles(["--profile", "bad"])
        finally:
            os.chdir(before)

    def test_project_git_is_the_repository_s_name(self):
        for address, name in (("git@github.com:me/My_Tool.git", "my_tool"), ("https://example.invalid/me/Some%20Thing/", "some-20thing"), ("https://example.invalid/me/login-node", "login-node")):
            with mock.patch.object(self.client.subprocess, "run", return_value=mock.Mock(stdout=address + "\n")):
                self.assertEqual(self.client.project_here(Path("/x")), name)
        with mock.patch.object(self.client.subprocess, "run", return_value=mock.Mock(stdout="")):
            self.assertRaises(SystemExit, self.client.project_here, Path("/x"))

    def test_fetch_copies_nothing_but_a_runs_folder(self):
        with mock.patch.object(self.client, "ssh") as ssh, mock.patch.object(self.client.subprocess, "run") as copied:
            for word in ("--help", "-h"):
                self.assertRaises(SystemExit, self.client.fetch, [word])
            ssh.assert_not_called()
            for answer in ("usage: job\n\noptions:\n", "\n", "/home/me/\tx/\n", "/home/me/jobs/runs/../../\tx/\n", "/home/me/jobs/runs/a/\t../x/\n", "/home/me/jobs/runs/a/\t\n"):
                ssh.return_value = mock.Mock(stdout=answer, stderr="", returncode=0)
                self.assertRaises(SystemExit, self.client.fetch, ["20260101-000000-a", "/nonexistent/x"])
            copied.assert_not_called()

    def test_a_private_file_does_not_travel_unasked(self):
        for name in (".env", "a/.bash_history", "job-results/.claude.json", ".claude/x", "id_ed25519", "k.pem", "x/.config/gh/hosts.yml"):
            self.assertTrue(self.client.PRIVATE.search(name), name)
        for name in ("environment.py", "history.csv", "src/profile.py", "credentials_test.py", ".job-profiles", "pem.txt", ".github/workflows/ci.yml"):
            self.assertFalse(self.client.PRIVATE.search(name), name)

    def test_a_job_says_whom_to_tell(self):
        with mock.patch.dict(os.environ, {"CLAUDE_CODE_SESSION_ID": "S1", "CLAUDE_PID": "1", "CLAUDE_CODE_MESSAGING_TOKEN": "secret"}):
            said = self.client.asking()
            self.assertIn('"session": "S1"', said)
            self.assertNotIn("secret", said)
        with mock.patch.dict(os.environ, {"JOB_MAIL": "a@example.invalid"}):
            os.environ.pop("CLAUDE_CODE_SESSION_ID", None)
            said = self.client.asking()
        self.assertIn('"kind": "user"', said)
        self.assertIn("a@example.invalid", said)

    def test_a_loop_around_the_command_keeps_its_input(self):
        tools = self.root / "tools"
        tools.mkdir()
        (tools / "ssh").write_text("#!/bin/sh\ncat > /dev/null\necho asked\n")       # as ssh does, it reads all it is given
        (tools / "ssh").chmod(0o755)
        environment = dict(os.environ, PATH=f"{tools}:{os.environ['PATH']}", JOB_NODE="u@h")
        loop = f'while read -r line; do {sys.executable} {CLIENT} status "$line"; done'
        done = subprocess.run(["bash", "-c", loop], input="a\nb\nc\n", env=environment, capture_output=True, text=True)
        self.assertEqual(done.stdout.split(), ["asked"] * 3, done.stderr)

    def test_untracked_links_to_outside_the_tree_stay_behind(self):
        work = self.root / "linked"
        sh("git", "clone", "--quiet", str(self.root / "remote.git"), str(work))
        (self.root / "elsewhere").mkdir()
        (work / ".venv").symlink_to(self.root / "elsewhere")
        (work / "inside").symlink_to("tracked.txt")
        patch = self.client.worktree(work, None, None)[2].decode()
        self.assertNotIn(".venv", patch)
        self.assertIn("inside", patch)

    def test_a_git_at_address_becomes_the_public_one(self):
        work = self.root / "addressed"
        sh("git", "clone", "--quiet", str(self.root / "remote.git"), str(work))
        sh("git", "-C", str(work), "remote", "set-url", "origin", "git@example.invalid:owner/name.git")
        self.assertEqual(self.client.worktree(work, None, "HEAD")[0], "https://example.invalid/owner/name")


if __name__ == "__main__":
    unittest.main()
