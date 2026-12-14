# login-node

Setup for a small persistent cloud instance used as a login node: the place
where jobs are launched and watched, and where development sessions run. Heavy
computation runs elsewhere (Colab runtimes, GCE workers).

- `bootstrap.sh` is the base skeleton: disk, swap, security upgrades, git, uv,
  the Colab CLI, Claude Code, and the `~/jobs` directories. It is idempotent;
  run it as the login user with `bash bootstrap.sh`.
- `modules/` holds optional parts added on top (Tailscale, Rex server, job
  dispatcher, per-project setup). Nothing project-specific goes in `bootstrap.sh`.

- `bin/job` submits a script from the node and records what happens to it:
  `job submit [--backend colab|local] [--high-mem] SCRIPT`, `job ls`,
  `job log ID`, `job watch`. Each run is a systemd user unit with its own
  folder under `~/jobs/runs/`; every state change is one JSON line in
  `~/jobs/events.jsonl`, the single place a person or an agent watches.
  `modules/job.sh` installs it.
- `modules/pueue.sh` installs [pueue](https://github.com/Nukesor/pueue), the
  node's command queue: `pueue add -g colab -l NAME -- colab run --timeout 0 SCRIPT`
  queues a Colab job, the `colab` group caps how many run at once
  (`pueue parallel N -g colab`), and `pueue status`, `pueue log ID`,
  `pueue follow ID`, `pueue restart ID` do the rest. `bin/pueue-event` is its
  completion callback and writes the same `~/jobs/events.jsonl` lines.
- `bin/ts-runner-key` prints one fresh Tailscale auth key for a runner
  (single-use, ephemeral, tagged `tag:runner`, minutes of validity), minted
  with an OAuth client whose secret stays on the node in
  `~/.config/login-node/tailscale-oauth.env`.
- `gce/project-setup.sh` is the cloud side, run from a workstation: the
  firewall rules and the instance's dedicated service account.

No credential is stored in this repository. Sign-ins (Claude Code, Antigravity,
Colab, Tailscale) are done interactively on the node and stay there.

## Access

The node is reached over Tailscale only (`ssh USER@HOSTNAME`, Tailscale SSH).
The project firewall admits SSH from Google's Identity-Aware Proxy range
(`35.235.240.0/20`) as a fallback: `gcloud compute ssh --tunnel-through-iap`.
There is no public SSH rule.
