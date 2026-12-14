/**
 * Drives the extension against a real store with stubbed host APIs: two
 * instances in one process, so claiming, delivery, waiting and spooling are
 * exercised without a model. Run it against a scratch store:
 *
 *   OMP_PEERS_DIR=/tmp/peers-test bun run test/harness.ts
 */
import { Database } from "bun:sqlite";
import * as os from "node:os";
import * as fs from "node:fs";
import * as path from "node:path";
import peers from "../src/peers.ts";

const storeDir = process.env.OMP_PEERS_DIR || path.join(os.homedir(), ".omp", "run", "peers");

/** Plain directories, outside any git repository, so each is a project of its own. */
const scratch = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "peers-harness-")));
const projA = path.join(scratch, "proj-a");
const projB = path.join(scratch, "proj-b");
for (const dir of [projA, projB]) fs.mkdirSync(dir);

/** Stands in for the schema builder: the stub host never validates parameters. */
const schemaStub: unknown = new Proxy(() => undefined, {
	get: () => schemaStub,
	apply: () => schemaStub,
});

interface ToolResult {
	content: { type: string; text: string }[];
	isError?: boolean;
}

interface ToolStub {
	name: string;
	execute: (
		toolCallId: string,
		params: unknown,
		signal: AbortSignal | undefined,
		onUpdate: undefined,
		ctx: unknown,
	) => Promise<ToolResult>;
}

type Handler = (event: unknown, ctx: unknown) => Promise<void>;
type CommandHandler = (args: string, ctx: unknown) => Promise<void>;

interface Instance {
	tools: Map<string, ToolStub>;
	commands: Map<string, { handler: CommandHandler }>;
	handlers: Map<string, Handler>;
	injected: string[];
	entries: { type: string; customType: string; data: unknown }[];
	notices: string[];
	timers: Timer[];
	ctx: unknown;
}

function instance(sessionName: string, sessionId: string, cwd = projA): Instance {
	const self: Instance = {
		tools: new Map(),
		commands: new Map(),
		handlers: new Map(),
		injected: [],
		entries: [],
		notices: [],
		timers: [],
		ctx: undefined,
	};
	self.ctx = {
		agent: { kind: "main", id: "Main", name: "main", depth: 0 },
		cwd,
		isIdle: () => true,
		sessionManager: {
			getSessionId: () => sessionId,
			getSessionName: () => sessionName,
			getBranch: () => self.entries,
		},
		ui: { notify: (message: string) => self.notices.push(message) },
		setInterval: (callback: () => void, ms: number) => {
			const timer = setInterval(callback, ms);
			self.timers.push(timer);
			return timer;
		},
	};
	const host = {
		zod: schemaStub,
		logger: { debug: () => {}, warn: (m: string, d: unknown) => console.log(`  [warn] ${m}`, d) },
		registerTool: (tool: ToolStub) => self.tools.set(tool.name, tool),
		registerCommand: (name: string, options: { handler: CommandHandler }) => self.commands.set(name, options),
		on: (event: string, handler: Handler) => self.handlers.set(event, handler),
		sendUserMessage: (text: string) => self.injected.push(text),
		appendEntry: (customType: string, data: unknown) => self.entries.push({ type: "custom", customType, data }),
	};
	// The host contract is ExtensionAPI; this stub implements the slice the
	// extension touches, which the compiler cannot check against a partial.
	peers(host as unknown as Parameters<typeof peers>[0]);
	return self;
}

const sleep = (ms: number) => Bun.sleep(ms);
let failures = 0;

function check(label: string, ok: boolean, detail?: unknown): void {
	console.log(`${ok ? "PASS" : "FAIL"}  ${label}`);
	if (ok) return;
	failures++;
	if (detail !== undefined) console.log("      got:", detail);
}

async function call(inst: Instance, tool: string, params: unknown): Promise<ToolResult> {
	const definition = inst.tools.get(tool);
	if (!definition) throw new Error(`no tool ${tool}`);
	return await definition.execute("call-1", params, undefined, undefined, inst.ctx);
}

const textOf = (result: ToolResult) => result.content.map(block => block.text).join("\n");
const start = (inst: Instance) => inst.handlers.get("session_start")?.({}, inst.ctx);
const stop = async (inst: Instance) => {
	for (const timer of inst.timers) clearInterval(timer);
	await inst.handlers.get("session_shutdown")?.({}, inst.ctx);
};

const alpha = instance("alpha", "sess-alpha");
const beta = instance("Beta Session", "sess-beta");

await start(alpha);
await start(beta);

const list = textOf(await call(alpha, "peer_list", {}));
check("claims a name and lists both peers", list.includes('"alpha"') && list.includes("beta-session"), list);

const sent = await call(alpha, "peer_send", { to: "beta-session", body: "ping from alpha" });
check("send to an online peer reports delivered", textOf(sent).includes("Delivered"), textOf(sent));

await sleep(1400);
check(
	"recipient is woken with the body, quoted",
	beta.injected.length === 1 && beta.injected[0]!.includes("ping from alpha") && beta.injected[0]!.includes("----8<----"),
	beta.injected,
);
check("message is not delivered twice", beta.injected.length === 1, beta.injected.length);

// A pending wait takes the message instead of it being injected.
const waiting = call(alpha, "peer_wait", { from: "beta-session", timeout_sec: 10 });
await sleep(50);
await call(beta, "peer_send", { to: "alpha", body: "pong from beta" });
const waited = textOf(await waiting);
check("peer_wait returns the reply", waited.includes("pong from beta"), waited);
check("a waited message is not also injected", alpha.injected.length === 0, alpha.injected);

await call(beta, "peer_send", { to: "alpha", body: "second" });
const immediate = textOf(await call(alpha, "peer_wait", { timeout_sec: 10 }));
check("peer_wait drains an already-spooled message", immediate.includes("second"), immediate);

const timedOut = await call(alpha, "peer_wait", { timeout_sec: 1 });
check("peer_wait times out cleanly", textOf(timedOut).includes("No message"), textOf(timedOut));

const unknown = await call(alpha, "peer_send", { to: "nobody", body: "x" });
check(
	"unknown name is an error that lists the roster",
	unknown.isError === true && textOf(unknown).includes("alpha"),
	textOf(unknown),
);

const tooBig = await call(alpha, "peer_send", { to: "beta-session", body: "x".repeat(9000) });
check("oversized body is refused", tooBig.isError === true, textOf(tooBig));

const toSelf = await call(alpha, "peer_send", { to: "alpha", body: "x" });
check("sending to yourself is refused", toSelf.isError === true, textOf(toSelf));

// A second session may not steal a live name.
const impostor = instance("alpha", "sess-impostor");
await start(impostor);
await call(beta, "peer_send", { to: "alpha", body: "for the real alpha" });
await sleep(1400);
check("a live name cannot be stolen", impostor.injected.length === 0, impostor.injected);
check("mail still reaches the real holder", alpha.injected.some(m => m.includes("for the real alpha")), alpha.injected);

// Mail queued before a peer exits is kept for whoever claims the name next.
await call(alpha, "peer_send", { to: "beta-session", body: "while you were out" });
await stop(beta);

const afterExit = textOf(await call(alpha, "peer_list", {}));
check("an exited peer leaves the roster", !afterExit.includes("beta-session"), afterExit);
const toExited = await call(alpha, "peer_send", { to: "beta-session", body: "x" });
check("sending to an exited peer is refused", toExited.isError === true, textOf(toExited));

// A crashed session never signs off: a dead pid or a stale heartbeat prunes it.
const store = new Database(path.join(storeDir, "peers-v2.db"));
const addPeer = store.query(
	"INSERT INTO peers (project, name, session_id, pid, cwd, seen_at) VALUES (?, ?, ?, ?, ?, ?)",
);
addPeer.run(projA, "ghost-dead-pid", "sess-ghost-1", 2_147_483_646, projA, Date.now());
addPeer.run(projA, "ghost-stale", "sess-ghost-2", process.pid, projA, Date.now() - 60_000);
const afterCrash = textOf(await call(alpha, "peer_list", {}));
check("crashed peers are not listed", !afterCrash.includes("ghost"), afterCrash);
const ghosts = store.query("SELECT count(*) AS n FROM peers WHERE name LIKE 'ghost%'").get() as { n: number };
check("crashed peers are removed from the store", ghosts.n === 0, ghosts);
store.close();

// Restarting beta claims the name again and picks the queued mail up, oldest first.
const beta2 = instance("Beta Session", "sess-beta-2");
await start(beta2);
await call(alpha, "peer_send", { to: "beta-session", body: "welcome back" });
await sleep(1400);
check(
	"a restarted peer drains mail queued before it exited, in order",
	beta2.injected.length === 2 &&
		beta2.injected[0]!.includes("while you were out") &&
		beta2.injected[1]!.includes("welcome back"),
	beta2.injected,
);

await beta2.commands.get("peer-name")?.handler("Release Notes", beta2.ctx);
check(
	"/peer-name claims a new handle and persists it",
	beta2.notices.some(n => n.includes("release-notes")) && beta2.entries.some(e => e.customType === "peer-name"),
	{ notices: beta2.notices, entries: beta2.entries },
);

const afterRename = textOf(await call(alpha, "peer_list", {}));
check("the old handle is dropped on rename", !afterRename.includes("beta-session"), afterRename);

await beta2.commands.get("peer-name")?.handler("alpha", beta2.ctx);
check(
	"/peer-name refuses a name in use",
	beta2.notices.some(n => n.includes("is held by a running session")),
	beta2.notices,
);

// Untitled sessions started together: UUIDv7 ids share their leading (timestamp) characters.
const untitled1 = instance("", "01a27329-478e-77e9-90b3-0a00184f600d");
const untitled2 = instance("", "01a27329-5547-7603-ade8-c21c6936cd27");
await start(untitled1);
await start(untitled2);
const untitledList = textOf(await call(alpha, "peer_list", {}));
check(
	"untitled sessions started together get distinct names from their ids' random tails",
	untitledList.includes("- proj-a-4f600d —") && untitledList.includes("- proj-a-36cd27 —"),
	untitledList,
);

// The impostor above, titled "alpha" while alpha is live, fell back to a suffix rather than being unreachable.
await call(beta2, "peer_send", { to: "alpha-2", body: "for the impostor" });
await sleep(1400);
check("a held title falls back to name-2, which receives mail", impostor.injected.some(m => m.includes("for the impostor")), impostor.injected);

// A chosen name that is taken at startup leaves no name, but the session still polls: claiming one later works.
const late = instance("", "sess-late");
late.entries.push({ type: "custom", customType: "peer-name", data: { name: "alpha" } });
await start(late);
const lateList = textOf(await call(late, "peer_list", {}));
check("a taken chosen name is not suffixed", lateList.includes("has no peer name") && !lateList.includes("alpha-3"), lateList);
await late.commands.get("peer-name")?.handler("late-comer", late.ctx);
await call(alpha, "peer_send", { to: "late-comer", body: "found you" });
await sleep(1400);
check("a name claimed after a failed start receives mail", late.injected.some(m => m.includes("found you")), late.injected);

// Projects: names are scoped to one, and another is reached as name@project.
const otherAlpha = instance("alpha", "sess-b-alpha", projB);
const tester = instance("tester", "sess-b-tester", projB);
await start(otherAlpha);
await start(tester);
check(
	"the same name can be held in another project",
	textOf(await call(otherAlpha, "peer_list", {})).includes('answers to "alpha"'),
);

const scoped = textOf(await call(alpha, "peer_list", {}));
check(
	"peer_list shows only this project by default",
	!scoped.includes("tester") && scoped.includes("2 more running in other projects"),
	scoped,
);
const everyone = textOf(await call(alpha, "peer_list", { all: true }));
check(
	"peer_list all: true adds other projects as name@project",
	everyone.includes("tester@proj-b") && everyone.includes("alpha@proj-b") && everyone.includes("- alpha (this session)"),
	everyone,
);

await call(beta2, "peer_send", { to: "alpha", body: "bare name stays home" });
await sleep(1400);
check(
	"a bare name reaches this project's holder only",
	alpha.injected.some(m => m.includes("bare name stays home")) && otherAlpha.injected.length === 0,
	{ alpha: alpha.injected, otherAlpha: otherAlpha.injected },
);

const bare = await call(alpha, "peer_send", { to: "tester", body: "x" });
check(
	"a bare name from another project is refused, naming the qualified one",
	bare.isError === true && textOf(bare).includes('"tester@proj-b"'),
	textOf(bare),
);

const crossed = await call(alpha, "peer_send", { to: "tester@proj-b", body: "hello from a" });
await sleep(1400);
check(
	"name@project delivers across projects, and names the sender the same way",
	crossed.isError !== true && tester.injected.some(m => m.includes('peer "alpha@proj-a"') && m.includes("hello from a")),
	{ crossed: textOf(crossed), injected: tester.injected },
);

const reply = call(alpha, "peer_wait", { from: "tester@proj-b", timeout_sec: 10 });
await sleep(50);
await call(tester, "peer_send", { to: "alpha@proj-a", body: "reply from b" });
const replied = textOf(await reply);
check("a cross-project reply reaches peer_wait", replied.includes('From "tester@proj-b"') && replied.includes("reply from b"), replied);

const byPath = await call(alpha, "peer_send", { to: `tester@${projB}`, body: "by path" });
check("name@/path addresses a project by its directory", byPath.isError !== true, textOf(byPath));

// A git repository is one project across its subdirectories and linked worktrees.
const repo = path.join(scratch, "repo");
const git = (...args: string[]) => Bun.spawnSync(["git", "-C", repo, ...args], { stderr: "ignore" });
fs.mkdirSync(path.join(repo, "sub"), { recursive: true });
git("init", "-q");
git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "init");
git("worktree", "add", "-q", path.join(scratch, "repo-wt"));
const inSub = instance("in-sub", "sess-git-sub", path.join(repo, "sub"));
const inWorktree = instance("in-worktree", "sess-git-wt", path.join(scratch, "repo-wt"));
await start(inSub);
await start(inWorktree);
const gitList = textOf(await call(inSub, "peer_list", {}));
check(
	"a repository's subdirectory and worktree share one project",
	gitList.includes('project "repo"') && gitList.includes("- in-worktree —"),
	gitList,
);

for (const inst of [alpha, impostor, beta2, untitled1, untitled2, late, otherAlpha, tester, inSub, inWorktree]) await stop(inst);
fs.rmSync(scratch, { recursive: true, force: true });

console.log(failures === 0 ? "\nall checks passed" : `\n${failures} check(s) failed`);
process.exit(failures === 0 ? 0 : 1);
