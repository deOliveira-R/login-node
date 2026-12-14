# login-node

Setup for a small persistent cloud instance used as a login node: the place
where jobs are launched and watched, and where development sessions run. Heavy
computation runs elsewhere (Colab runtimes, GCE workers).

- `bootstrap.sh` is the base skeleton: disk, swap, security upgrades, git, uv,
  the Colab CLI, Claude Code, and the `~/jobs` directories. It is idempotent;
  run it as the login user with `bash bootstrap.sh`.
- `modules/` holds optional parts added on top (Tailscale, Rex server, job
  dispatcher, per-project setup). Nothing project-specific goes in `bootstrap.sh`.

- `gce/project-setup.sh` is the cloud side, run from a workstation: the
  firewall rules and the instance's dedicated service account.

No credential is stored in this repository. Sign-ins (Claude Code, Antigravity,
Colab, Tailscale) are done interactively on the node and stay there.

## Access

The node is reached over Tailscale only (`ssh USER@HOSTNAME`, Tailscale SSH).
The project firewall admits SSH from Google's Identity-Aware Proxy range
(`35.235.240.0/20`) as a fallback: `gcloud compute ssh --tunnel-through-iap`.
There is no public SSH rule.
