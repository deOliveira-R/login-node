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
  job submit --repo URL --rev REV [--setup CMD]... [--env K=V] [--high-mem]
             [--cache KEY --cache-path PATH [--cache-save]]... [--data NAME:PATH]
             [--time-cap MINUTES] [--checkpoint MINUTES] [--require-cpu PATTERN]
             [--patch FILE] [--array N [--pack K [--workers M]]] [--retry] --project NAME
             [--backend colab|gce] [--machine NAME] [--on-demand]
             (-- COMMAND | --script FILE [-- ARGUMENTS])
  job ls | status ID | log [-f] ID | peek ID [PATH] | wait ID | cancel ID | extend ID MINUTES
  job watch | usage | machines | sweep | cache ls | data ls | data put NAME DIR
  ```

  A job clones the repository at the revision, runs the setup commands and
  then the command (or a script file) in the checkout. Files written under
  `$JOB_OUT` come back to `~/jobs/runs/ID/out/`; `result.json` beside it holds
  the exit code, the time and CPU seconds of each stage, the machine (CPU
  model, logical and physical cores, memory, GPUs), how full the job made it
  (cores used, peak memory) and the output of every `--record` command.

  - Each `--setup` is one step and stops at its first failing command.
  - `--cache` restores the paths that follow it from an archive kept between
    jobs (in the job bucket when one is configured, otherwise in
    `~/jobs/cache/`); a job may name several, and only a cache followed by
    `--cache-save` is written back. `job cache ls` and `job cache rm KEY`
    manage them.
  - `--data NAME:PATH` unpacks a named dataset from the bucket: input files
    the repository does not carry. `job data put NAME DIR` stores one.
  - `--patch` applies a diff on top of the revision, to run a tree that is
    not committed.
  - `--array N` queues N runs told apart by `$JOB_TASK` and writes one more
    event, under the array's id, when the last one ends: the single verdict,
    with the members that failed. With `--pack K`, K tasks at a time share
    one runtime, each with its own exit code, log and output folder: for
    many small single-core tasks. With `--workers M` as well, M runtimes take
    the tasks from one shared list, K at a time each: for tasks of unequal
    length, where fixed packs leave most cores idle. The tasks of a lost
    runtime go back on the list, so a task must bear being run again.
  - `--retry` queues a job once more if the runtime or a transfer was lost,
    never when the command itself failed. `--checkpoint MINUTES` copies the
    output to the bucket while the job runs, so that a lost runtime leaves
    what it had written.
  - A clone that the network fails (a timeout, a reset connection, a server
    error) is tried again on the same runtime, three times in all; if it still
    fails the job's failure is marked `infrastructure`, and `--retry` applies. A
    missing repository or revision, and a refused one, fail at once.
  - `--require-cpu PATTERN` ends a job at once on a runtime with another
    processor: runtimes of one kind are not all the same machine.
  - `job peek ID [PATH]` shows what a running job has written so far.
  - `--backend colab|gce` and `--machine NAME` choose where and on what: a
    Colab runtime (CPU, high memory, or a GPU), or a Compute Engine machine
    of any type the project's quota allows, made for the run and deleted
    after it, spot unless `--on-demand`. `job machines` lists what can be
    asked for, with the list price of each machine type an hour; a run on
    Compute Engine says in its final event what it cost (`dollars`).
  - `job where` says in one screen which backend to use now: free slots and
    CPUs, who is in line, the price, the credit left (an estimate: Google tells
    no program the balance, so `job credit set` takes what the console shows).
    `job submit` says on stderr a job's place in line and the most it can cost,
    and `--backend any` lets it choose.
  - `.job-profiles` in a repository names sets of options
    (`job submit --profile gate -- ...`), so nobody pastes them.
  - A job keeps whom to tell about it: the Claude Code session that sent it, or
    a person. `job health` says what looks wrong (a machine that does nothing,
    one not heard of, a long wait, a leftover machine, the queue itself) and how
    many CPUs each job uses. Every five minutes the node looks, and tells them
    once: a person by mail, an agent in its Claude Code session, which wakes it
    (on another machine it needs Remote Control on; the node needs a login to
    Claude Code). An agent not reached within half an hour: a mail to the user.
  - `job status ID --tasks` is a line per task, `job status ID --field NAME` one
    fact; `job fetch ID-tN` brings one task while the rest still run.
  - The time cap is not a guillotine: at the cap the job's agent or person is told
    what it is doing, and it is stopped only when as long again has passed (15 to
    60 minutes) and nobody raised the cap with `job extend ID MINUTES`. An agent's
    job must have a cap.
  - A run belongs to a project (`--project NAME`, or `$JOB_PROJECT`; from a
    workstation `--project auto-git` takes the repository's name); `job ls --mine` lists
    one's own, and `job cancel` and `job extend` refuse another's without `--force`,
    unless the session that asks is the one that submitted it.

  Every state change is one JSON line in `~/jobs/events.jsonl`, the single
  place a person or an agent watches. `job --help` has the details;
  `lib/job_runner.py` is the part that runs on the runtime. `modules/job.sh`
  installs it.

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
  the node over ssh, copies `--patch`, `--upload` and `--script` files there first, and
  adds two things: `job fetch ID [DEST]` brings a run's log, result and
  output back, and `job submit --worktree DIR` runs a working tree as it is,
  local commits and uncommitted files included, by sending the newest pushed
  commit as the revision and everything after it as a patch.
- `tests/` is the suite: `job` on the local backend (no Colab runtime is
  asked for), the runner (against a stand-in for the bucket too), and the
  client's worktree logic.
  `tests/on-node.sh user@host` runs it on the node from a working copy,
  before that copy is deployed.
- `modules/pueue.sh` installs [pueue](https://github.com/Nukesor/pueue), the
  node's command queue, which `job` submits through: the `colab` group caps
  how many runtimes are open at once (`pueue parallel N -g colab`), and runs for
  Compute Engine wait stashed in `gce` until the CPU quota has room for them. Use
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
- `gce/job-compute.sh` lets the node create Compute Engine machines for
  jobs (`--backend gce`): the node's account may create and delete machines,
  and attach to them the account that reaches only the job bucket.
  `lib/gce-startup.sh` is what such a machine runs: it takes its job from its
  metadata, runs the same runner as a Colab runtime, reports through the
  bucket and powers off; nothing connects to it. Each machine carries a
  maximum run time after which Google deletes it, whatever the node does.
- `gce/project-setup.sh` is the cloud side, run from a workstation: the
  firewall rules and the instance's dedicated service account.

No credential is stored in this repository. Sign-ins (Claude Code, Antigravity,
Colab, Tailscale) are done interactively on the node and stay there.

## Access

The node is reached over Tailscale only (`ssh USER@HOSTNAME`, Tailscale SSH).
The project firewall admits SSH from Google's Identity-Aware Proxy range
(`35.235.240.0/20`) as a fallback: `gcloud compute ssh --tunnel-through-iap`.
There is no public SSH rule.
