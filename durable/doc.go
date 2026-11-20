// Package durable runs versioned, checkpointed Go tasks in SQLite. The
// application defines each phase, supplies its own providers and tools, and
// registers the versions it wants the scheduler to run.
//
// A Runtime owns an open database. Open(path string) (*Runtime, error) opens
// or creates a file database. OpenMemory opens an independent SQLite database
// backed by one private in-memory connection. Close stops the scheduler and
// releases the database.
// Register(TaskDefinition) error registers Kind, Version, InitialPhase and a
// map of named PhaseFunc handlers. A PhaseFunc has signature
// func(context.Context, *TaskContext) error. Run(context.Context) error
// drives tasks and waits for work. RunUntilIdle(context.Context) error
// drives ready work and returns when the runtime has no runnable phase.
// A database has one open runtime. Foreground phases run serially.
// Background root tasks and their children can run independently.
//
// Submit(context.Context, Submission) (TaskID, error) stores a task's Key,
// Kind, Version and Input. Wait(context.Context, TaskID) (Task, error) reads
// its terminal receipt. The same submission key and request return the same
// ID after a restart. Register each stored task version you want to resume.
// Set Submission.Background on a root submission to exclude its subtree
// from WaitForIdle and ordinary CancelAll. For a long-lived scheduler, run
// Run in a goroutine and use WaitForIdle to await foreground receipts.
// Wait always follows the referenced task. RunUntilIdle returns once ready
// work has drained and active handlers have returned.
//
// A phase reads its persisted Task via TaskContext.Task() Task. It uses
// TaskContext.Commit(context.Context, func(*Tx) error) error to make an atomic
// update. Tx.Checkpoint(phase string, value any) error continues at the named
// phase. Tx.Child(Submission) (TaskID, error) creates or reuses an owned task;
// Tx.Wait(phase string, value any, children ...TaskID) error parks at a
// checkpoint until those children have settled. Use TaskContext.GetTask to
// read each child's receipt. Tx.Sleep(phase string, value any,
// until time.Time, signals ...string) error parks until a deadline or signal.
// Tx.Complete(result any) error commits the result. Return after a transition.
// A completing task waits for all its owned work to settle before Wait returns.
// The context is canceled when the phase ends. Close stops and joins all
// active phases, puts interrupted phases back in Pending, then closes SQLite.
// Open counts phases interrupted by a process exit against the restart limit.
//
// Runtime.Cancel(ctx, id, reason) commits a cancellation request for a task
// and its owned descendants. Tx.Cancel can commit the same request with other
// writes. An active phase observes ErrTaskCanceled through context.Cause.
// The scheduler invokes TaskDefinition.Abort after the running phase has
// returned and children have terminal receipts. The handler sees the saved
// checkpoint and CancelReason and can use Tx.Abort to commit cleanup and the
// canceled receipt together. A process exit can replay the abort handler.
// A canceled task without a compatible definition yields an Orphaned receipt.
// An unhandled phase error or an exhausted restart limit yields Faulted.
//
// For external effects, TaskContext.Tool(context.Context, ToolCall,
// ToolFunc) (ToolOutcome, error) commits a ToolIntent before invoking the
// function. ToolCall supplies Key, Name, Arguments and Replay (ReplaySafe or
// ReplayUnsafe). ToolFunc has signature
// func(context.Context, ToolIntent) (any, error). ReplaySafe reruns an
// interrupted intent with the same ID and arguments. ReplayUnsafe stores an
// interrupted outcome for the phase to reconcile. A recorded outcome is
// returned on subsequent calls. For external deduplication, use ToolIntent.ID
// as the receiver's idempotency key.
//
// An orchestrating tool can use TaskContext.ToolWithNestedEffects. Its
// executor obtains NestedEffects from its context, admits calls by position,
// and runs each one with its own intent and receipt. The outer receipt remains
// authoritative. Nested recovery applies to outer intents created with opt-in.
//
// Transaction(context.Context, func(*Tx) error) can atomically submit
// tasks, deliver signals, and put documents. Use the Tx methods inside the
// callback so reads see its writes and callback failure rolls back all changes.
// Queued callbacks on disjoint document keys can share a SQLite commit.
// Go readers observe the batch atomically and commit subscriptions deliver
// each stored transaction in sequence.
//
// TransactionWithOptions and TaskContext.CommitWithOptions accept
// CommitOptions. PersistDeferred allows existing root documents with ForkInitial
// and HistoryLatest or HistorySnapshot to publish live progress before it reaches storage.
// Snapshot and WatchDocument expose this state with Document.Deferred.
// Historical reads and WatchCommits follow stored revisions. A transaction
// that reads a held value and writes a durable result stores both together.
// The earliest deadline, FlushDeferred, and Close also store held values.
//
// Runtime.ObserveCommits(ctx) follows stored transactions after attachment.
// Runtime.WatchCommits(after) follows a durable sequence, including after
// reopening the database. Each publication identifies changed tasks and
// documents. Runtime.TaskGraph(ctx) gives a detached snapshot of live tasks.
// WatchTaskGraph and ObserveTaskGraph follow its latest state, and intermediate
// graph states may coalesce if the consumer is behind.
//
// Snapshot and SnapshotAt read the latest and historical document revisions.
// SnapshotAsOf selects the document alive at a commit and its final value at
// that commit. Schema upgrades retain older revisions and group them at commit
// zero because the original database did not record their commit sequences.
// WatchDocument follows a document incarnation from a revision cursor.
// A read migration stays in memory. Access through Tx.Document writes a
// migration at commit. Tx.GetOrCreateDocument initializes a missing document
// in the same transaction.
//
// Tx.PutTaskDocument and Tx.GetOrCreateTaskDocument scope a document to a
// TaskID. The task's terminal commit retires its documents, including ones
// created in that transaction. A task in Completing still owns its documents.
// WatchTaskDocument delivers retirement as a final event. Retiring and later
// recreating a key gives it a new DocumentID.
//
// Runtime.ForkDocument(ctx, source, revision, target) creates an independent
// revision-one document from the stored source snapshot. Revision zero selects
// the latest committed source. ForkDocumentWithOptions additionally supports
// initial (the target remains absent for lazy initialization), current, and
// asOf by commit sequence. Copies preserve the source's stored version. The Tx
// variants stage copies atomically with other changes.
package durable
