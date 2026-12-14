# omp-peers

Agent-to-agent messaging by name between [omp](https://github.com/badlogic/omp) sessions
in different processes.

omp already routes messages between agents by name — its IRC bus wakes an idle
agent, revives a parked one, and hands a busy one the message at its next step
boundary. The mailboxes live in a process-global map, though, so the session in
your other terminal is unreachable. This plugin adds the missing half: a shared
registry of claimed names and a durable inbox, so `peer_send` reaches a session
that another `omp` process is running.

```
you@term-1  omp  "ask release-notes what shipped in 1.4"
            └─ peer_send → ~/.omp/run/peers/peers-v2.db → poll
you@term-2  omp  (mid-task, wakes with the question at its next step boundary)
            └─ peer_send → … → back as the first agent's peer_wait result
```

## Install

```bash
omp plugin install omp-peers
```

Straight from the repository, before it is on npm:

```bash
omp plugin install https://github.com/mnorkin/omp-peers
```

Or from a checkout, which is also how you develop it:

```bash
omp plugin link /path/to/omp-peers
```

Every session started afterwards claims a name and can be messaged. Nothing to
configure.

## Use

| Tool | What it does |
| --- | --- |
| `peer_send {to, body}` | Message a running session by name: `name` in this project, `name@project` in another. It has the message within a second |
| `peer_list {all?}` | The running sessions in this project, and what is waiting for them; `all: true` adds every other project's |
| `peer_wait {from?, timeout_sec?}` | Take the next incoming message as a tool result rather than being interrupted by it later. Use it after `peer_send` when you need the answer before continuing |

| Command | What it does |
| --- | --- |
| `/peers` | This project's roster, and the name this session answers to; `/peers all` lists every project |
| `/peer-name <name>` | Claim a name; it is remembered when the session is resumed |

A session's name is, in order: `OMP_PEER_NAME`, a name claimed with
`/peer-name`, the session title, then `<directory>-<last 6 of the session id>`.
Names are lowercased and punctuation-folded, so a session titled "Release
Notes" answers to `release-notes`. When a title or id-derived name is held by
another running session, the session takes `name-2` … `name-9` instead. A
name you chose (`OMP_PEER_NAME`, `/peer-name`) is never suffixed: if it is
taken, the session starts without a name and `/peer-name` gives it one.

Ask the agent in plain language — "tell `release-notes` the migration landed",
"ask `scraper` whether it finished and wait for the answer" — and it picks the
tool. Only the top-level session holds a name; subagents may send but have no
inbox of their own.

## Projects

Names are scoped to a project, so several projects can run side by side, each
with its own `dev` and `qa`. A session's project is the git repository it runs
in, counting every subdirectory and linked worktree as the same project;
outside a repository it is the working directory. `OMP_PEER_PROJECT` sets it
explicitly, for instance to group sessions in unrelated directories.

`peer_list` and `/peers` show only this project and say how many sessions run
elsewhere. To reach one, address it as `name@project`, where `project` is the
project directory's name: `tester@tabless-v2`. If two projects share a
directory name, use the path: `tester@/Users/me/Work/tabless-v2`. A message
from another project names its sender the same way, so the reply goes back
without guessing.

## How a message arrives

An incoming message reaches an **idle** session as a new turn, and a **busy**
one as an aside at its next step boundary, so it never interrupts a tool batch
mid-flight. If the recipient has a `peer_wait` outstanding, the message is
returned to that call instead of being injected.

Only running sessions are listed. A session that exits removes itself from the
roster; one that crashes is pruned as soon as its pid is gone or it misses
heartbeats for forty-five seconds. Sending to a name that is not running is an
error. A name held by a **live** session cannot be claimed by anyone else, so
mail is never silently rerouted; once that session is gone the name is free.

## Security

Read this before using it on a shared machine.

The store is `~/.omp/run/peers/peers-v2.db`, mode 0600, under your own home
directory. Any process running as you can therefore queue a message that wakes
an agent holding your tools — the same trust boundary as
`~/.omp/run/daemon/token`. There is no network listener and nothing leaves the
machine.

A message body is **another agent's output, and is treated as untrusted**: it is
delivered as fenced, quoted text under a header that says it is a colleague's
words rather than an instruction from the operator, with the fence broken if the
body contains it and control characters stripped. It is never passed through as
markup the harness would read as its own. Bodies are capped at 8,000 characters.

## Configuration

| Variable | Effect |
| --- | --- |
| `OMP_PEER_NAME` | The name this session claims, outranking everything else |
| `OMP_PEER_PROJECT` | The project directory this session belongs to, instead of its git repository or working directory |
| `OMP_PEERS_DIR` | Where the store lives; point it somewhere scratch to test |

Delivery latency is the poll interval, one second. Peers heartbeat every ten
seconds and are pruned after forty-five without one, or as soon as their
recorded pid is gone. Undelivered messages are dropped after seven days,
delivered ones after a day.

## Test

```bash
OMP_PEERS_DIR=/tmp/peers-test bun run test/harness.ts
```

It drives the extension against one store with stubbed host APIs: claiming,
delivery, no double-delivery, the wait path, pruning of exited and crashed
peers, rename, the name conflict, project scoping and cross-project
addressing, git subdirectories and worktrees, and every refusal. No model is
called.

## License

MIT
