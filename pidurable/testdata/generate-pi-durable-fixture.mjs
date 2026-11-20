// Regenerate the small Pi Durable history fixture with the upstream TypeScript implementation.
// Run from the GoPi repository root:
//   PI_UPSTREAM_ROOT=/path/to/pi \
//   PI_UPSTREAM_MODULES=/path/to/npm-prefix \
//   node pidurable/testdata/generate-pi-durable-fixture.mjs
//
// PI_UPSTREAM_ROOT supplies the pinned Pi source checkout used to record the commit and source paths.
// PI_UPSTREAM_MODULES supplies an npm prefix containing the exact @earendil-works packages used to
// write the database. Both are required so a newer installed package cannot silently replace the
// pinned source used by the expected values.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
	copyFileSync,
	existsSync,
	mkdtempSync,
	readFileSync,
	renameSync,
	rmSync,
	statSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath, pathToFileURL } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const targetDatabase = join(here, "pi-durable-history.sqlite");
const targetExpected = join(here, "pi-durable-history.expected.json");
const workDirectory = mkdtempSync(join(tmpdir(), "gopi-pi-durable-fixture-"));
const output = join(workDirectory, basename(targetDatabase));
const expected = join(workDirectory, basename(targetExpected));
if (!process.env.PI_UPSTREAM_ROOT || !process.env.PI_UPSTREAM_MODULES) {
	throw new Error(
		"set PI_UPSTREAM_ROOT to a Pi checkout and PI_UPSTREAM_MODULES to its npm installation prefix",
	);
}
const sourceRoot = resolve(process.env.PI_UPSTREAM_ROOT);
const modulesRoot = resolve(process.env.PI_UPSTREAM_MODULES);

if (!existsSync(join(sourceRoot, "packages/durable/src/storage/sqlite/schema.ts"))) {
	throw new Error(`Pi source checkout not found at ${sourceRoot}`);
}

async function packageEntry(packageName, relativePath) {
	const packageJson = join(
		modulesRoot,
		"node_modules",
		packageName,
		"package.json",
	);
	const packageDir = dirname(packageJson);
	return {
		version: JSON.parse(readFileSync(packageJson, "utf8")).version,
		packageDir,
		module: await import(pathToFileURL(join(packageDir, relativePath)).href),
	};
}

const durablePackage = await packageEntry("@earendil-works/pi-durable", "dist/index.js");
const sqlitePackage = await packageEntry(
	"@earendil-works/pi-durable",
	"dist/storage/sqlite/node.js",
);
const chordPackage = await packageEntry(
	"@earendil-works/chord",
	"dist/context/index.js",
);
const durable = durablePackage.module;
const sqliteNode = sqlitePackage.module;
const chordContext = chordPackage.module;
const sourcePackage = JSON.parse(
	readFileSync(join(sourceRoot, "packages/durable/package.json"), "utf8"),
);
const sourceCommit = execFileSync(
	"git",
	["-C", sourceRoot, "rev-parse", "HEAD"],
	{ encoding: "utf8" },
).trim();

function packageSourceComparison(packageDir, files) {
	return files.map((relative) => {
		const source = readFileSync(
			join(sourceRoot, "packages/durable/src", relative),
		);
		const sourceMap = JSON.parse(
			readFileSync(
				join(
					packageDir,
					"dist",
					relative.replace(/\.ts$/, ".js.map"),
				),
				"utf8",
			),
		);
		const sourceIndex = sourceMap.sources.findIndex((entry) =>
			entry.endsWith(relative),
		);
		const publishedSource =
			sourceIndex < 0 ? undefined : sourceMap.sourcesContent?.[sourceIndex];
		return {
			file: relative,
			status:
				publishedSource === undefined
					? "missing"
					: Buffer.from(publishedSource).equals(source)
						? "match"
						: "different",
			sourceSha256: createHash("sha256").update(source).digest("hex"),
			publishedSha256:
				publishedSource === undefined
					? null
					: createHash("sha256")
							.update(publishedSource)
							.digest("hex"),
		};
	});
}

const sourceComparison = packageSourceComparison(durablePackage.packageDir, [
	"storage/sqlite/schema.ts",
	"storage/sqlite/migrations.ts",
	"storage/sqlite/rows.ts",
	"storage/sqlite/storage.ts",
	"storage/sqlite/commit.ts",
	"entries.ts",
	"session/session.ts",
	"session/transaction.ts",
	"documents.ts",
	"types.ts",
]);
const differentFiles = sourceComparison
	.filter((entry) => entry.status !== "match")
	.map((entry) => entry.file);

const {
	AssistantEntry,
	CompactionEntry,
	SystemEntry,
	ToolResultEntry,
	UserEntry,
	createSession,
	defineDoc,
	defineTask,
} = durable;
const { openNodeSqliteStorage } = sqliteNode;
const { BACKGROUND_CONTEXT } = chordContext;

const BASE = 1_760_000_000_000;
const context = BACKGROUND_CONTEXT;
const Notes = defineDoc({
	checkpointWhen: () => false,
	kind: "fixture.notes",
	version: 1,
	scope: "conversation",
	history: "rewindable",
	fork: "asOf",
	initial: () => ({ title: "", body: "" }),
});
const Deleted = defineDoc({
	checkpointWhen: () => false,
	kind: "fixture.deleted",
	version: 1,
	scope: "conversation",
	history: "latest",
	fork: "initial",
	initial: () => ({ keep: false }),
});
const TaskProgress = defineDoc({
	checkpointWhen: () => false,
	kind: "fixture.task-progress",
	version: 1,
	scope: "task",
	initial: () => ({ steps: [] }),
});

function user(text, timestamp) {
	return { role: "user", content: text, timestamp };
}

function assistant(text, timestamp, content = [{ type: "text", text }]) {
	return {
		role: "assistant",
		content,
		api: "fixture",
		provider: "fixture",
		model: "fixture-model",
		usage: {
			input: 12,
			output: 7,
			cacheRead: 0,
			cacheWrite: 0,
			totalTokens: 19,
			cost: {
				input: 0,
				output: 0,
				cacheRead: 0,
				cacheWrite: 0,
				total: 0,
			},
		},
		stopReason: "stop",
		timestamp,
	};
}

function toolCall(callId, timestamp) {
	return assistant("", timestamp, [
		{
			type: "toolCall",
			id: callId,
			name: "read",
			arguments: { path: "README.md" },
		},
	]);
}

function toolResult(callId, timestamp) {
	return {
		role: "toolResult",
		toolCallId: callId,
		toolName: "read",
		content: [{ type: "text", text: "fixture read: durable history" }],
		details: { path: "README.md" },
		isError: false,
		timestamp,
	};
}

const CompletedTask = defineTask({
	name: "fixture.completed",
	version: 1,
	initial: () => ({ phase: "wait" }),
	phases: {
		wait: async () => {},
	},
	abort: async (_task, runtime, invokeContext) => {
		await runtime.commit(
			() => ({ status: "terminal", outcome: { status: "aborted", reason: "fixture" } }),
			invokeContext,
		);
	},
});

const SleepingTask = defineTask({
	name: "fixture.sleeping",
	version: 1,
	initial: () => ({ phase: "wait" }),
	phases: {
		wait: async () => {},
	},
	abort: async (_task, runtime, invokeContext) => {
		await runtime.commit(
			() => ({ status: "terminal", outcome: { status: "aborted", reason: "fixture" } }),
			invokeContext,
		);
	},
});

function taskRecord(id, conversationId, definition, input, state) {
	return {
		id,
		conversationId,
		kind: definition.definition.name,
		version: definition.definition.version,
		input,
		background: false,
		abortRequested: false,
		state,
	};
}

async function history() {
	rmSync(output, { force: true });
	rmSync(`${output}-wal`, { force: true });
	rmSync(`${output}-shm`, { force: true });

	const storage = await openNodeSqliteStorage(output);
	const session = createSession(storage, { now: () => BASE });
	try {
		const root = await session.commit(
			(tx) => tx.createConversation({ ownership: { kind: "ownerless" } }),
			context,
		);
		const entries = await session.commit(async (tx) => {
			const userEntry = await tx.appendEntry(
				UserEntry,
				root.id,
				{ model: [user("Summarize the durable fixture.", BASE)] },
			);
			const systemEntry = await tx.appendEntry(
				SystemEntry,
				root.id,
				{ model: [{ role: "system", content: "", timestamp: BASE + 1 }] },
			);
			const toolCallEntry = await tx.appendEntry(
				AssistantEntry,
				root.id,
				{ model: [toolCall("call-read-1", BASE + 2)] },
			);
			const toolResultEntry = await tx.appendEntry(
				ToolResultEntry,
				root.id,
				{
					model: [toolResult("call-read-1", BASE + 3)],
					data: { diagnostics: [] },
				},
			);
			const answerEntry = await tx.appendEntry(
				AssistantEntry,
				root.id,
				{ model: [assistant("The durable history contains a successful read.", BASE + 4)] },
			);

			const notes = await tx.doc(Notes, root.id);
			notes.title = "Durable notes";
			notes.body = "revision one";
			const deleted = await tx.doc(Deleted, root.id);
			deleted.keep = true;
			return {
				userEntry,
				systemEntry,
				toolCallEntry,
				toolResultEntry,
				answerEntry,
			};
		}, context);

		await session.commit(async (tx) => {
			const notes = await tx.doc(Notes, root.id);
			notes.body = "revision two";
		}, context);
		await session.commit(async (tx) => {
			const notes = await tx.doc(Notes, root.id);
			notes.body = "revision three";
		}, context);

		const fork = await session.commit(
			(tx) => tx.forkConversation(
				root.id,
				entries.toolResultEntry.id,
				{ ownership: { kind: "ownerless" } },
			),
			context,
		);
		const forkAnswer = await session.commit(
			(tx) => tx.appendEntry(
				AssistantEntry,
				fork.id,
				{
					model: [
						assistant(
							"Fork resumed from the tool result.",
							BASE + 5,
						),
					],
				},
			),
			context,
		);

		const compact = await session.commit(
			(tx) => tx.appendEntry(
				CompactionEntry,
				root.id,
				{
					head: entries.userEntry.id,
					model: [user("Compacted summary: successful read.", BASE + 6)],
					data: { reason: "manual" },
				},
			),
			context,
		);
		await session.commit(
			(tx) => tx.retireDoc(Deleted, root.id),
			context,
		);

		const tasks = await session.commit(async (tx) => {
			const completedId = await tx.createTask(
				CompletedTask,
				{ request: "fixture-completed" },
				{
					ownership: { kind: "conversation" },
					conversationId: root.id,
				},
			);
			tx.setTask({
				...taskRecord(
					completedId,
					root.id,
					CompletedTask,
					{ request: "fixture-completed" },
					{ phase: "wait" },
				),
				state: {
					status: "terminal",
					outcome: {
						status: "completed",
						result: { value: "fixture receipt" },
					},
				},
			});

			const sleepingId = await tx.createTask(
				SleepingTask,
				{ request: "fixture-sleeping" },
				{
					ownership: { kind: "conversation" },
					conversationId: root.id,
				},
			);
			tx.setTask({
				...taskRecord(
					sleepingId,
					root.id,
					SleepingTask,
					{ request: "fixture-sleeping" },
					{ phase: "wait" },
				),
				state: {
					status: "sleeping",
					until: BASE + 86_400_000,
					checkpoint: { phase: "wait" },
				},
			});
			const progress = await tx.doc(TaskProgress, sleepingId);
			progress.steps.push("source task owned this document");

			const submission = await tx.createSubmission({
				conversationId: root.id,
				type: "input",
				status: "queued",
				requestId: "fixture-queued-input",
			});
			return {
				completedId,
				sleepingId,
				submissionId: submission.id,
			};
		}, context);

		const result = {
			format: "pi-durable-sqlite",
			upstream: {
				commit: sourceCommit,
				schemaSource: "packages/durable/src/storage/sqlite/schema.ts",
				migrationsSource: "packages/durable/src/storage/sqlite/migrations.ts",
				entriesSource: "packages/durable/src/entries.ts",
				generatorPackages: {
					"@earendil-works/pi-durable": durablePackage.version,
					"@earendil-works/chord": chordPackage.version,
				},
				generatorEntrypoints: {
					piDurable: "@earendil-works/pi-durable/dist/index.js",
					sqlite: "@earendil-works/pi-durable/dist/storage/sqlite/node.js",
					chordContext: "@earendil-works/chord/dist/context/index.js",
				},
				sourcePackageVersion: sourcePackage.version,
				packageVersionsMatch:
					sourcePackage.version === durablePackage.version,
				sourceAndPackageRelation:
					differentFiles.length === 0
						? `Published dist ${durablePackage.version} writes this fixture and all checked source files match the configured checkout.`
						: `Published dist ${durablePackage.version} writes this fixture. The configured checkout supplies the schema and record-shape reference. Checked files that differ in the published package source maps: ${differentFiles.join(", ")}.`,
				sourceComparison,
			},
			database: "pi-durable-history.sqlite",
			rootConversationId: root.id,
			forkConversationId: fork.id,
			entryIds: {
				user: entries.userEntry.id,
				system: entries.systemEntry.id,
				toolCall: entries.toolCallEntry.id,
				toolResult: entries.toolResultEntry.id,
				answer: entries.answerEntry.id,
				forkAnswer: forkAnswer.id,
				compaction: compact.id,
			},
			taskIds: {
				completed: tasks.completedId,
				sleeping: tasks.sleepingId,
			},
			submissionIds: {
				queuedInput: tasks.submissionId,
			},
		};
		return result;
	} finally {
		await session.close(context);
	}
}

async function inspect(result) {
	const storage = await openNodeSqliteStorage(output);
	const session = createSession(storage);
	let observed;
	try {
		const rootEntries = await session.commit(
			(tx) => tx.scanEntries({ conversationId: result.rootConversationId }, 100),
			context,
		);
		const rootKinds = rootEntries.items
			.filter((entry) =>
				["pi.user", "pi.system", "pi.assistant", "pi.tool-result"].includes(entry.kind),
			)
			.map((entry) => entry.kind)
			.reverse();
		assert.equal(
			rootEntries.items.some((entry) => entry.kind === "pi.compaction"),
			true,
		);
		const toolResult = rootEntries.items.find((entry) => entry.kind === "pi.tool-result");

		const notes = await session.snapshot(Notes, result.rootConversationId, context);
		assert.equal(await session.snapshot(Deleted, result.rootConversationId, context), undefined);

		const forkEntries = await session.commit(
			(tx) => tx.scanEntries({ conversationId: result.forkConversationId }, 100),
			context,
		);
		const forkVisibleEntries = forkEntries.items.filter((entry) =>
			["pi.user", "pi.system", "pi.assistant", "pi.tool-result"].includes(entry.kind),
		).length;
		const forkNotes = await session.snapshot(
			Notes,
			result.forkConversationId,
			context,
		);

		const completed = await session.commit(
			(tx) => tx.task(result.taskIds.completed),
			context,
		);
		assert.ok(completed);
		assert.equal(completed.state.status, "terminal");
		assert.equal(completed.state.outcome.status, "completed");

		const sleeping = await session.commit(
			(tx) => tx.task(result.taskIds.sleeping),
			context,
		);
		assert.ok(sleeping);
		assert.equal(sleeping.state.status, "sleeping");

		const submission = await session.commit(
			(tx) => tx.submission(result.submissionIds.queuedInput),
			context,
		);
		assert.ok(submission);

		const taskOwnedDocument = await session.snapshot(
			TaskProgress,
			result.taskIds.sleeping,
			context,
		);
		assert.ok(taskOwnedDocument);

		observed = {
			schemaVersion: null,
			rootSemanticEntries: rootKinds.length,
			rootKinds,
			toolName: toolResult.model[0].toolName,
			toolCallId: toolResult.model[0].toolCallId,
			notesRevisions: null,
			notesCurrentBody: notes.body,
			forkVisibleEntries,
			forkCurrentBody: forkNotes.body,
			compactionKind: "pi.compaction",
			deletedDocumentKind: "fixture.deleted",
			deletedDocumentRetired: false,
			tasks: {
				completed: {
					status: completed.state.status,
					outcomeStatus: completed.state.outcome.status,
					result: completed.state.outcome.result,
				},
				sleeping: {
					status: sleeping.state.status,
					checkpointPhase: sleeping.state.checkpoint.phase,
				},
			},
			submissions: {
				queuedInput: {
					type: submission.type,
					status: submission.status,
					requestId: submission.requestId,
				},
			},
			taskOwnedDocument: {
				kind: TaskProgress.definition.kind,
				taskId: result.taskIds.sleeping,
				steps: taskOwnedDocument.steps,
				remainsAfterImport: false,
			},
		};
	} finally {
		await session.close(context);
	}

	const database = new DatabaseSync(output);
	try {
		observed.schemaVersion = database
			.prepare("SELECT version FROM durable_schema")
			.get().version;
		const notesRevisions = database
			.prepare(
				`SELECT
					COUNT(*) AS total,
					SUM(d.owner_id = ?) AS root,
					SUM(d.owner_id = ?) AS fork
				FROM document_revisions r
				JOIN documents d ON d.id = r.document_id
				WHERE d.kind = '"fixture.notes"'`,
			)
			.get(result.rootConversationId, result.forkConversationId);
		observed.notesRevisions = {
			total: Number(notesRevisions.total),
			root: Number(notesRevisions.root),
			fork: Number(notesRevisions.fork),
		};
		observed.deletedDocumentRetired =
			database
				.prepare(
					`SELECT COUNT(*) AS count
					FROM documents
					WHERE kind = '"fixture.deleted"' AND retired_at IS NOT NULL`,
				)
				.get().count === 1;
		assert.equal(
			database
				.prepare(
					`SELECT COUNT(*) AS count
					FROM documents
					WHERE kind = '"fixture.task-progress"'
						AND scope_kind = 'task'
						AND owner_id = ?
						AND retired_at IS NULL`,
				)
				.get(result.taskIds.sleeping).count,
			1,
		);
		assert.equal(database.prepare("SELECT COUNT(*) AS count FROM tasks").get().count, 2);
		assert.equal(
			database.prepare("SELECT COUNT(*) AS count FROM submissions").get().count,
			1,
		);
		assert.equal(database.exec("PRAGMA journal_mode=DELETE"), undefined);
		assert.equal(
			database.prepare("PRAGMA journal_mode").get().journal_mode,
			"delete",
		);
	} finally {
		database.close();
	}

	assert.doesNotThrow(() => statSync(output));
	result.expected = observed;
}

const result = await history();
await inspect(result);
rmSync(`${output}-wal`, { force: true });
rmSync(`${output}-shm`, { force: true });
assert.equal(existsSync(`${output}-wal`), false);
assert.equal(existsSync(`${output}-shm`), false);
result.sha256 = createHash("sha256").update(readFileSync(output)).digest("hex");
writeFileSync(expected, `${JSON.stringify(result, null, 2)}\n`);

const stagedDatabase = join(
	here,
	`.${basename(targetDatabase)}.${process.pid}.tmp`,
);
const stagedExpected = join(
	here,
	`.${basename(targetExpected)}.${process.pid}.tmp`,
);
copyFileSync(output, stagedDatabase);
copyFileSync(expected, stagedExpected);
renameSync(stagedDatabase, targetDatabase);
renameSync(stagedExpected, targetExpected);
rmSync(`${targetDatabase}-wal`, { force: true });
rmSync(`${targetDatabase}-shm`, { force: true });

const publishedSha256 = createHash("sha256")
	.update(readFileSync(targetDatabase))
	.digest("hex");
const publishedExpectedSha256 = createHash("sha256")
	.update(readFileSync(targetExpected))
	.digest("hex");
assert.equal(publishedSha256, result.sha256);
rmSync(workDirectory, { recursive: true, force: true });
console.log(
	JSON.stringify(
		{
			database: basename(targetDatabase),
			databaseSha256: publishedSha256,
			expected: basename(targetExpected),
			expectedSha256: publishedExpectedSha256,
		},
		null,
		2,
	),
);
