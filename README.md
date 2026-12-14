# login-node

Setup for a small persistent cloud instance used as a login node: the place
where jobs are launched and watched, and where development sessions run. Heavy
computation runs elsewhere (Colab runtimes, GCE workers).

- `bootstrap.sh` is the base skeleton: disk, swap, security upgrades, git, uv,
  the Colab CLI, Claude Code, and the `~/jobs` directories. It is idempotent;
  run it as the login user with `bash bootstrap.sh`.
- `modules/` holds optional parts added on top (Tailscale, Rex server, job
  dispatcher, per-project setup). Nothing project-specific goes in `bootstrap.sh`.

- `bin/job` runs a command on a compute runtime and records what happens to it:

  ```
  job submit --repo URL --rev REV [--setup CMD] [--env K=V] [--high-mem]
             [--time-cap MINUTES] [--cache KEY --cache-path PATH [--cache-save]]
             [--patch FILE] [--array N] [--retry] -- COMMAND
  job ls | status ID | log [-f] ID | cancel ID | watch | sweep | cache ls
  ```

  A job clones the repository at the revision, runs the setup command and
  then the command in the checkout. Files written under `$JOB_OUT` come back
  to `~/jobs/runs/ID/out/`; `result.json` beside it holds the exit code, the
  time of each stage, the machine (CPU model, cores, load average at start
  and end) and the output of every `--record` command. `--cache` restores the
  named paths from an archive kept between jobs (in the job bucket when one
  is configured, otherwise in `~/jobs/cache/`); only a job given
  `--cache-save` writes it back. `job cache ls` and `job cache rm KEY`
  manage the archives. `--patch` applies a diff on top of the revision, to
  run a tree that is not committed. `--array N` queues N runs told apart by
  `$JOB_TASK` and writes one more event, under the array's id, when the last
  one ends: the single verdict, with the members that failed. `--retry`
  queues a job once more if the runtime or a transfer was lost, never when
  the command itself failed. Every state
  change is one JSON line in `~/jobs/events.jsonl`, the single place a person
  or an agent watches. `job --help` has the details; `lib/job_runner.py` is
  the part that runs on the runtime. `modules/job.sh` installs it.

  On Colab a run owns one session from creation to release. The release is
  in a `finally`, `job cancel` goes through the same path, a refused
  allocation is asked for again after a minute's cooldown (30 times at
  most), and after every run a sweep stops any session of
  ours whose run has ended.
  `job wait ID` blocks until a run or an array has ended and exits with its
  exit code. Each final event of a Colab run carries the account's
  compute-unit balance, with a warning under 100 units (`JOB_BALANCE_WARNING`);
  `job usage` shows the balance and what runs used per day.
- `client/job` is the same command for a workstation: link it into a
  directory on the PATH and name the node in
  `~/.config/login-node/client.env` (`JOB_NODE=user@host`). It runs `job` on
  the node over ssh, copies `--patch` and `--upload` files there first, and
  adds two things: `job fetch ID [DEST]` brings a run's log, result and
  output back, and `job submit --worktree DIR` runs a working tree as it is,
  local commits and uncommitted files included, by sending the newest pushed
  commit as the revision and everything after it as a patch.
- `tests/` is the suite: `job` on the local backend (no Colab runtime is
  asked for), the runner, and the client's worktree logic.
  `tests/on-node.sh user@host` runs it on the node from a working copy,
  before that copy is deployed.
- `modules/pueue.sh` installs [pueue](https://github.com/Nukesor/pueue), the
  node's command queue, which `job` submits through: the `colab` group caps
  how many runtimes are open at once (`pueue parallel N -g colab`). Use
  `job cancel`, not `pueue kill`, to stop a run: `pueue kill` is SIGKILL and
  leaves the session to the sweep. `bin/pueue-event` is pueue's completion
  callback: it writes the `~/jobs/events.jsonl` line for tasks queued by
  hand, and for a run that died without reporting.
- `bin/ts-runner-key` prints one fresh Tailscale auth key for a runner
  (single-use, ephemeral, tagged `tag:runner`, minutes of validity), minted
  with an OAuth client whose secret stays on the node in
  `~/.config/login-node/tailscale-oauth.env`.
- `gce/job-storage.sh`, also run from a workstation, makes the job bucket
  and a service account that reaches only its objects. Runtimes act as that
  account through one-hour tokens the node mints and renews for each run; no
  key exists. With `~/.config/login-node/job-storage.env` naming the bucket
  and the account, every job gets `$JOB_BUCKET` and `$JOB_BUCKET_TOKEN_FILE`
  (`gcloud storage` on the runtime uses the token without more setup), and
  caches move between runtime and bucket directly.
- `gce/project-setup.sh` is the cloud side, run from a workstation: the
  firewall rules and the instance's dedicated service account.

No credential is stored in this repository. Sign-ins (Claude Code, Antigravity,
Colab, Tailscale) are done interactively on the node and stay there.

## Access

The node is reached over Tailscale only (`ssh USER@HOSTNAME`, Tailscale SSH).
The project firewall admits SSH from Google's Identity-Aware Proxy range
(`35.235.240.0/20`) as a fallback: `gcloud compute ssh --tunnel-through-iap`.
There is no public SSH rule.
