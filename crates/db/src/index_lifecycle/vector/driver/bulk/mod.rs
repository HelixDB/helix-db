//! In-memory bulk build of one unpartitioned vector generation.
//!
//! A serial build ([`super::scan::scan_source`]) inserts one source entity at a time
//! and reads the stored graph for every insertion. A bulk build does the work
//! of the serial `Scan` stage under a stage of its own, in three passes:
//!
//! 1. **Read.** A background task reads the label's rows once, run by run,
//!    into memory ([`BulkVectors`]).
//! 2. **Link.** A dedicated OS thread links the whole graph on the configured
//!    construction threads ([`BulkGraph::construct`]).
//! 3. **Write.** Each lifecycle step rereads the next source rows, plans on a
//!    few threads the rows of every node whose source still holds the vector
//!    it was linked for, and commits the plans its limits admit with the scan
//!    cursor advanced past exactly their source rows.
//!
//! Bulk builds are off unless the configuration turns them on
//! ([`VectorBulkBuildMemory`]); see "Older binaries" for why.
//!
//! # Source
//!
//! Both reading passes read what the serial scan reads: the rows of the
//! members of the build's label, taken from the label's bitmap up to the
//! build's source bound ([`label_source`]). Pass 1 takes the members once,
//! from the bitmap of one snapshot it then drops, and reads their rows
//! through [`LabelSource::over`] in runs of at most [`READ_RUN_IDS`] ids and
//! [`READ_RUN_BYTES`], each under a snapshot of its own ([`SourceRows`]): no
//! snapshot or transaction is held across runs, because SlateDB keeps the
//! write set of every commit made while one is open. Pass 3 opens the serial
//! scan's own step source ([`LabelSource::open`]) on each step's snapshot. So
//! a member whose row is gone is skipped, a member that carries another
//! label is read and stores nothing, and the scan counters count the rows a
//! serial scan of the same label counts.
//!
//! A source with fewer vectors than a bulk build is started for is built
//! serially. A label with fewer members than that is one, without reading a
//! row; otherwise the rows of its first members are read, eight for each of
//! those vectors and no more than one run of pass 1 reads
//! ([`READ_RUN_BYTES`]), before the build waits for anything, so a small
//! build never queues behind a large one and the step that reads them holds
//! the lane for one bounded read; a source those rows do not settle is read
//! by pass 1, which counts. One in which pass 1 finds no vector has no graph:
//! the step that collects the pass ends the scan, as a serial scan of the
//! same rows would.
//!
//! # Stored state
//!
//! A build is created at the serial `Scan` stage. The step that starts a bulk
//! attempt stores the `BulkBuild` stage instead
//! ([`VectorBuildStage::BulkBuild`], stage byte `0x07`): the serial stage's
//! scan progress and the number of bulk attempts started for the operation
//! since it was last at the serial stage. It is the operation's stage for the
//! whole attempt and for every later one:
//!
//! | stored stage | cursor | meaning |
//! |---|---|---|
//! | `Scan` | absent | nothing is stored; no process has chosen a path |
//! | `Scan` | present | a serial scan |
//! | `BulkBuild` | absent | an attempt waits for its count to be durable, reads or links, or the rows of an abandoned one are being deleted |
//! | `BulkBuild` | present | pass 3 of the attempt the count names |
//!
//! The stage is left in two ways only. Forward, by the step that stages the
//! last node and the metadata row and stores `ValidateDescriptor` with them,
//! or that finds the source holds no vector. Back, to `Scan`, only after a
//! step of the same process scanned the generation's applied state and its
//! namespace from their start and found nothing, and nothing but that
//! process's steps writes to a generation being built: by the serial scan's
//! own first committed step, or by a step that stores `Scan` without a
//! cursor, which a build takes before it blocks and when bulk builds are
//! off. So rows of a partly written bulk graph are stored under the
//! `BulkBuild` stage and no other, which is what an older binary cannot read
//! (see "Older binaries").
//!
//! Every row is written by the typed writers a serial insert uses; only the
//! edges differ from the ones a serial build would choose. The scan counters
//! under either stage are plain progress of the scan that stores rows: zero
//! while an attempt reads and links, pass 3's own while it writes, reset by
//! the step that begins to delete an abandoned attempt, and the serial
//! scan's from zero after a build leaves the bulk path. A build over `N`
//! entities ends its scan at `N`, however it got there. A step that stores
//! the scan at its start says so to the outbox ([`StepCounters::Restarted`]),
//! which otherwise takes falling counters for corruption.
//!
//! # Memory
//!
//! A build reserves its memory before it reads a row and holds the
//! reservation until its graph is stored or dropped. The source's size is
//! exact: the label's members up to the build's bound, counted in one
//! snapshot and read from that set alone, so no later write can add a row
//! to what the build holds. The reservation is
//! [`BulkParameters::bytes_per_vector`] for each member, which the read pass trims to the vectors it found,
//! [`FIXED_ALLOWANCE_BYTES`] for what the passes make the process hold beside
//! the vectors and the graph, and an allowance for the writes SlateDB buffers
//! ([`WriteAhead`]).
//!
//! Pass 3 writes faster than SlateDB flushes, and SlateDB stalls writers
//! only at `max_unflushed_bytes` of encoded rows (1 GiB by default), which
//! memtables of small rows hold in up to three times as much memory. A build
//! that can reserve that takes the whole buffer and is done sooner by what
//! the buffer holds. One that cannot writes only while the memtables hold
//! less than two [`WRITE_WINDOW_BYTES`], whoever wrote what they hold, and
//! reserves only those two windows: it starts a flush at one window and
//! waits for it at two, so it writes no faster than SlateDB flushes and adds
//! nothing to a buffer other writers have filled. Rows those writers buffer
//! are theirs: the configuration counts the buffer at its encoded size, with
//! or without a build, and rows of a few bytes hold up to twice that again,
//! which no reservation of a build that paces itself covers.
//!
//! The budget every build of a process shares is
//! [`VectorBulkBuildMemory::budget_bytes`], taken against what the rest of
//! the process holds ([`BuildMemory`]). That is measured only while no build
//! holds a reservation, because a running build's memory cannot be told from
//! it, and what the builds are found to have left resident when the last of
//! them releases is taken to be theirs, memory the allocator kept and the
//! next build reuses, not the rest of the process's. So a build that fitted
//! before another ran fits after it. The allocator may hand that memory
//! back later, which looks the same as the rest of the process shrinking, so
//! the rest is never taken to hold less than it held before the builds
//! while that much is resident at all.
//!
//! A build that no budget would hold scans serially before it reads a row.
//! One that only the reservations of running builds keep out waits for them,
//! holding its turn for passes 1 and 2 so that later builds queue behind it:
//! a waiting build holds no memory, and the builds it waits for are in pass
//! 3, which needs no turn, so nothing waits in a cycle. With nothing
//! reserved, a build that does not fit scans serially rather than wait for
//! the rest of the process to shrink.
//!
//! # Waiting
//!
//! A build waits for its turn, for the memory of running builds, for its
//! own passes 1 and 2, and, when it paces its writes, for a flush. None of
//! these waits runs on a lifecycle step: the step that finds the build
//! waiting commits the stage unchanged and parks the operation
//! ([`Parking`]): that commit releases its claim, and the worker offers it
//! no step until what it waits for wakes it (the turn or memory released,
//! the passes or the flush ended) or [`PARK_LIMIT`] passes. A waiting build
//! therefore takes the vector lane for one short step when it starts to wait
//! and one each time it is woken, and other vector operations run as if it
//! were not queued. What it waits for is in its status
//! ([`VectorBuildReports`]) and logged once.
//!
//! # Crashes
//!
//! The graph lives only in this process, so a process that finds the
//! `BulkBuild` stage stored and holds no graph for it deletes whatever the
//! generation has stored, under that stage, before it does anything else.
//! The first deleting step also restarts the stored scan. The generation's
//! applied-state rows go first, then its physical rows. Each step deletes a
//! bounded batch and hands the next one the last row it deleted
//! ([`DiscardResume`]), in memory only, so a step does not read the
//! tombstones of every step before it. Only a step that scans both from
//! their start and finds nothing ends the deletion.
//!
//! A step whose commit fails leaves the graph at its last confirmed position
//! ([`BulkBuildCommit`]), and the next step repeats it. What this process
//! holds of a build is used only while the stored stage is the one its own
//! last step left; otherwise it looks at the stored stage again as a
//! restarted process does. A scan this process decided to run serially
//! needs no such check: only its own serial steps move it, because a database
//! has one writer and SlateDB fences a writer another process opened over, so
//! a process that lost the operation cannot commit. A partially linked graph
//! is never activated: validation follows only the step that stages the last
//! node and the metadata row together.
//!
//! # Retries
//!
//! The stored count is the number of bulk attempts started for the operation
//! since its record was last at the serial stage. A process starts an
//! attempt by committing the count raised by one, with the stage
//! ([`Begun::Commit`]), while it already holds the attempt's turn and
//! memory. The next step waits for that commit to be durable before it reads
//! a source row, because a progressed step does not wait for its WAL upload:
//! an attempt that kills its process has been counted, however soon it does.
//!
//! A build whose count has reached [`BulkBuildAttempts::LIMIT`] starts no
//! other. Once nothing of the last attempt is stored it scans serially, and
//! the status says why ([`VectorSerialBuildReason::EarlierAttemptsFailed`]).
//! The serial scan's first committed step stores the `Scan` stage with its
//! cursor, which every later process continues serially: the count is not
//! needed again, and no process can take the build for a new one.
//!
//! What counts is every attempt that ended without the build finishing its
//! bulk stage or leaving it: the process was killed, crashed, was stopped or
//! restarted, or lost the database to another writer; or it dropped the
//! attempt itself and started over (a run of pass 1 that still failed after
//! its retries, a source row repaired while it was reported, a stored stage
//! that moved without its graph). Each cost a read of the source, which is
//! what the limit bounds. What does not count: a run of pass 1 that failed
//! with an error the outbox would retry and was read again in place, up to
//! [`READ_RUN_RETRIES`] times a run ([`SourceRows`]), which costs that run
//! and no more; a write step whose commit did not land, which is repeated;
//! an upload of the count that is retried; an attempt that never started (a
//! build that waits for its turn or for memory, one whose counting commit
//! did not land, one that goes serial before it reads); and anything before
//! the record was last at the serial stage, because a build that returns
//! there (it blocked, see "Blocked builds", or bulk builds were turned off)
//! stores no count and starts again at one. An attempt that fails where a
//! serial build may not is not tried again at all (see "Failures"), and
//! neither is one whose source changed too much (see "What unlinks cost").
//! The read that sizes a build before any attempt runs on a lifecycle step
//! and is never read again in place: its failure is the step's.
//!
//! The limit is three. A build the OOM killer ends takes its server with it
//! every time, so it must stop soon; and a bulk build takes a small fraction
//! of a serial one's time, so three lost attempts cost less than the serial
//! build they fall back to. A build of 50 million vectors runs for hours and
//! may well be restarted once or twice for unrelated reasons, a deploy and a
//! node replacement; it keeps the bulk path through both, where a limit of
//! two would send it to a serial build of days after the second.
//!
//! A process that is asked to stop does not give its attempt back, although
//! it could still commit. Nothing tells a routine deploy from the stop an
//! orchestrator sends a process that fails its health checks or holds too
//! much memory, which is the same signal: a build that makes its process
//! unhealthy would then be restarted without bound, the loop the limit
//! exists to end. Nor could the first attempt be given back from pass 3,
//! whose rows are stored under the bulk stage, which holds no count of zero.
//! So three restarts of any kind inside one build's bulk stage send it
//! serial, and an operator who wants the bulk path back has two ways:
//! aborting the build and creating the index again, and starting the server
//! once with bulk builds off, which stores the `Scan` stage without a
//! cursor.
//!
//! # Blocked builds
//!
//! A blocked operation keeps its record until an operator retries or aborts
//! it, and has no queue entry, so a binary from before bulk builds would open
//! over it and then fail every request that reads the record (see "Older
//! binaries"). A build therefore never blocks at the `BulkBuild` stage while
//! it can leave it: it first deletes what the attempt stored, then stores
//! the `Scan` stage without a cursor, and blocks in the step after that
//! ([`Blocking`]), so the blocked record is one every binary reads. This
//! holds for a source row the serial scan would block on (invalid or
//! oversized), from whichever pass meets it, with the same blocker at the
//! same entity; for a node no step can store; and for the serial scan that
//! takes a build over from the bulk stage, when its first step blocks or
//! fails instead of storing the serial stage with its first rows. The row is
//! read again through the blocking step's transaction, and a row repaired or
//! deleted by then blocks nothing: the build starts over.
//!
//! A blocked build holds no graph and no reservation: a blocker waits for an
//! operator, for a time no other build should wait with it. Its retry starts
//! from the serial stage, as a new build does, with a first attempt.
//!
//! One build stays blocked at the `BulkBuild` stage: one whose stored rows
//! cannot be deleted, because the deletion itself blocks or fails. Aborting
//! it is the way out.
//!
//! # Failures
//!
//! A bulk attempt can fail in ways a serial build cannot: a construction
//! or staging thread that does not start or panics, a write step that
//! panics on an invariant of the in-memory graph ([`BulkBuilds::write`]), a
//! graph an unlink left torn, an upload of the attempt's count that fails
//! for good. Such a failure never blocks the build, because the serial path
//! could finish it, and it is not tried again, because it would likely fail
//! the same way, in this process and after an operator's retry alike. The
//! step that meets it commits nothing, the next ones delete what the attempt
//! stored, under the bulk stage, and the serial scan then builds the index
//! at once ([`BulkBuilds::fall_back`]; the status says
//! [`VectorSerialBuildReason::BulkAttemptFailed`]). The failure is logged as
//! an error, a defect of this path, except the upload storage refused, which
//! is logged as that. A step that fails while it deletes leaves the build
//! deleting, with what it does afterwards: its retry goes on, and no other
//! attempt starts in between. A failure the serial scan then meets itself
//! blocks the build under the serial stage, as it would have without a bulk
//! attempt. A process restarted before the serial scan's first commit finds
//! the bulk stage stored and starts the next attempt, which the limit of
//! attempts bounds.
//!
//! # Older binaries
//!
//! A binary from before bulk builds knows only the serial scan, which would
//! take a partly written bulk graph for a scan that has stored no vector
//! yet, insert the remaining entities beside rows whose links name nodes it
//! never stores, and activate the result. It cannot: it knows no stage
//! `0x07`, fails to decode the operation record, and every writer open
//! decodes every queued operation record
//! ([`crate::index_lifecycle::outbox::reconcile_operation_queue`]) before it
//! runs a step, so such a binary refuses to open the database as a writer
//! for as long as any build is at the `BulkBuild` stage. It writes no row of
//! the build and leaves the operation record as it is; what its open does
//! write is SlateDB's own (the writer fence, and the replayed WAL as
//! tables). That fence is the cost: the open that fails still takes the
//! database from the writer that was running the build, which must be
//! restarted. A reader-role process of such a binary opens and serves; only
//! the status of that one operation fails to decode.
//!
//! So bulk builds are off by default, and are turned on only once every
//! process that can open the database as a writer runs a binary that knows
//! the stage. While they are off this binary stores no `BulkBuild` stage.
//!
//! An operator who must go back to such a binary while a build is at the
//! `BulkBuild` stage (its status reports stage `scan` with
//! `vector_build_path.path` `bulk`, from any process, for as long as that
//! stage is what a restart would find: see
//! [`crate::index_lifecycle::status_record`]) first takes the build off the
//! bulk path with this binary, in one of two ways:
//!
//! - Start it with bulk builds off
//!   ([`VectorBulkBuildMemory::Off`]). The build's next steps delete what is
//!   stored and then store the `Scan` stage, whatever the source holds and
//!   however many attempts were counted; the build goes on serially, here or
//!   under the older binary.
//! - Abort the build. An abort stores the cleanup progress every binary
//!   reads, and cleanup removes the partly written graph like any other
//!   generation: row by row on a store that admits no dropped-generation
//!   entry, which is the only store such a binary can still open.
//!
//! A build that finished its bulk stage needs neither: `ValidateDescriptor`
//! and everything after it are stages every binary reads.
//!
//! # Source changes
//!
//! Pass 3 reads source rows as every build does (see "Build source reads" in
//! [`crate::index_lifecycle::queue`]), later than pass 1 did. A node is
//! stored only while its source vector hashes to the value pass 1 linked it
//! for. An entity changed, deleted, added or moved to or from the label in
//! between has a queued operation that inserts or removes it after
//! activation, so its node is removed from the in-memory graph
//! ([`BulkGraph::unlink`]) and never stored, and the rows of already stored
//! neighbors that linked to it are staged again in the same step.
//!
//! Pass 1 reads its runs at different moments, none earlier than the
//! snapshot the members were taken in. That changes nothing above: whichever
//! version of a row a run read, the row was written after the build was
//! created, so it has a queued operation whenever it differs from what pass
//! 3 finds, and pass 3 stores the node only when it finds that very vector.
//! A member added after the members were taken is read by neither pass 1
//! nor, as a node, by pass 3, and reaches the index through its operation.
//!
//! ## What unlinks cost
//!
//! An unlink relinks every neighbor of the node it removes
//! ([`BulkGraph::unlink`]) on the lifecycle step's task: 4.3 ms measured at
//! 128 dimensions and 20.9 ms at 1,536, at the default degree, where a whole
//! bulk build costs 0.14 ms and 0.26 ms a vector that did not change. Two
//! bounds keep unlinks from costing more than the build they save.
//!
//! A step ends once its unlinks have taken [`UNLINK_STEP_TIME`], whether
//! their entities are gone or hold other vectors, and makes no more of them
//! than the entities it may read. Its unlinks therefore hold the family's
//! lane for that long and one unlink more, at any dimension, and the next
//! step goes on where this one stopped.
//!
//! A build whose source changed too much gives its attempt up
//! ([`gives_up`]). A bulk build of `n` vectors of which a share `f` changed
//! costs `n * (b + f * u)`, for `b` a vector built and `u` an unlink, and a
//! serial one `n * s`; the changed entities' queued operations cost both the
//! same. Measured on S3, a million vectors of 128 dimensions: `b` 0.14 ms,
//! `s` 1.77 ms, `u` 3.6 to 4.3 ms. A quarter of a million of 1,536
//! dimensions: `b` 0.26 ms, `s` 3.14 ms, `u` 20.9 ms. So bulk is the slower
//! of the two past a changed share of 38% to 45% at 128 dimensions and of
//! 14% at 1,536. The rule takes one share for every dimension, an eighth,
//! just under the lower of the two: where unlinks cost most, a build stops
//! paying for them before a serial build would have been the faster, and
//! where they cost less it gives up sooner than it had to, for the serial
//! build it would have been without this path.
//!
//! The share is judged on what is left to do, not on what is spent. Once
//! the pass has made [`UNLINKS_BEFORE_JUDGING`] unlinks, it gives up if the
//! nodes it has not passed would hold, at the share it has unlinked so far,
//! more unlinks than an eighth of the graph. So a pass with less than an
//! eighth of its nodes left always finishes, and a source that changed at a
//! steady share above an eighth is given up after about a thousand unlinks,
//! which take seconds, not after an eighth of the graph, which would take
//! longer than the serial build. The build then deletes what the attempt
//! stored and scans serially at once, without another attempt; nothing
//! failed, and the status says
//! [`VectorSerialBuildReason::TooManyRowsChanged`].
//!
//! # Scaling
//!
//! - The graph and its vectors are never spilled, so a label whose members
//!   do not fit the budget is built serially. The reservation counts
//!   members, so a label most of whose members hold no vector is
//!   overestimated by that ratio until pass 1 has read it.
//! - The label's bitmap is read whole, once for the size of the source and
//!   by every step of pass 3, as every step of a serial scan does; see
//!   [`label_source`] for what that costs past 100 million members.
//! - Passes 1 and 2 run for one build at a time, so construction threads are
//!   never oversubscribed.
//! - A restarted attempt reads the whole source again: nothing of passes 1
//!   and 2 is kept across processes.
//! - Pass 1 reads a label whose ids are dense in its key range by scans that
//!   keep at most [`READ_AHEAD_BYTES`] of fetches in flight across the SSTs
//!   the manifest holds when each scan opens ([`read_tuning`]), and a sparse
//!   one by point reads of up to [`READ_POINT_IDS`] rows, one after another:
//!   a sparse label of rows far smaller than a storage block reads slower
//!   than its bytes would suggest.
//! - Pass 3 scans the source a second time and writes every row from one
//!   lifecycle step at a time, bounded by the step limits. Rows and cursor
//!   commit in one transaction, so the step's commit is the only writer; only
//!   planning a step's rows is spread over [`STAGING_THREADS`] threads. Each
//!   step opens its own source, sized by what the last step admitted, and
//!   drops what it fetched beyond the rows it admits.
//! - A pass 3 that paces itself writes no faster than SlateDB flushes
//!   memtables, which stops while level 0 is full and compaction is behind,
//!   and writes nothing while other writers keep the memtables above two
//!   windows: under sustained ingest at SlateDB's own limit it waits for the
//!   ingest to end.
//! - Unlinking relinks every neighbor of the unlinked node from their
//!   neighborhood, as the serial delete does, on the lifecycle step's task,
//!   one node after another: a step's unlinks are bounded in time and a
//!   build's in share (see "What unlinks cost"). A build that keeps under
//!   the share still pays for every unlink: a tenth of a million vectors
//!   of 1,536 dimensions changed adds about 35 minutes to a build of under
//!   eight. A step that will unlink several nodes relinks the neighbors of
//!   the first against the others before it unlinks those too: which nodes
//!   a step unlinks is known only as it reads, and how many only when its
//!   time is up. A source rewritten wholesale between pass 1 and pass 3 is
//!   given up after about a thousand unlinks and built serially.
//! - Pass 1 holds the rows of one run, up to [`READ_RUN_BYTES`] and the
//!   rows one more read takes, beside the vectors of the runs before it.
//! - Deleting a partial graph costs a delete per stored row, in bounded
//!   steps, and then one step that scans every tombstone from the start to
//!   prove the namespace empty, in that step's transaction: together about
//!   three times as long as the rows took to write. Measured on S3 for an
//!   attempt abandoned at 950,000 of a million 128-dimension nodes (34.4
//!   million rows), while other writers ingested about 35,000 rows a second:
//!   217 s of deletes, then 89 s for the proving step, 2.6 microseconds a
//!   deleted row. That step holds the vector lane for its length and, like
//!   any open transaction, makes SlateDB keep the write set of every commit
//!   made meanwhile: 50 MiB for the 3.3 million rows written during it, of
//!   the 256 MiB past which writes fail. Under that ingest a proving step of
//!   seven or eight minutes, for an attempt of some five million such nodes,
//!   would reach it. The step is not split: what it proves is one scan from
//!   the start that found nothing with no write to the generation between
//!   its reads, and a scan that finds no row has no position to hand on. A
//!   process restarted while it deletes pays that scan once more, over the
//!   tombstones written so far.
//!   Aborting a partly written build goes through the cleanup every build
//!   shares. On a store that admits dropped-generation entries it leaves the
//!   graph to compactions. On one that does not it deletes row by row, which
//!   was slower still: 46 to 60 minutes for a fifth of a million-vector
//!   graph.
//! - A build whose operation never runs another step in this process keeps
//!   its reservation, and builds waiting for it keep waiting. Every way an
//!   operation leaves its scan (completion, a blocker, an abort) runs a step
//!   or a commit here that drops it.
//!
//! [`Begun::Commit`]: state::Begun::Commit
//! [`Blocking`]: state::Blocking
//! [`BulkBuildAttempts::LIMIT`]: crate::index_lifecycle::BulkBuildAttempts::LIMIT
//! [`BulkGraph::construct`]: crate::search::vector::BulkGraph::construct
//! [`BulkGraph::unlink`]: crate::search::vector::BulkGraph::unlink
//! [`BulkParameters::bytes_per_vector`]: crate::search::vector::BulkParameters::bytes_per_vector
//! [`BulkVectors`]: crate::search::vector::BulkVectors
//! [`FIXED_ALLOWANCE_BYTES`]: memory::FIXED_ALLOWANCE_BYTES
//! [`LabelSource::open`]: label_source::LabelSource::open
//! [`LabelSource::over`]: label_source::LabelSource::over
//! [`PARK_LIMIT`]: parking::PARK_LIMIT
//! [`READ_AHEAD_BYTES`]: source::READ_AHEAD_BYTES
//! [`READ_POINT_IDS`]: source::READ_POINT_IDS
//! [`READ_RUN_RETRIES`]: source::READ_RUN_RETRIES
//! [`STAGING_THREADS`]: write::STAGING_THREADS
//! [`SourceRows`]: source::SourceRows
//! [`VectorBuildStage::BulkBuild`]: crate::index_lifecycle::VectorBuildStage::BulkBuild
//! [`VectorBulkBuildMemory`]: crate::config::VectorBulkBuildMemory
//! [`VectorBulkBuildMemory::Off`]: crate::config::VectorBulkBuildMemory::Off
//! [`VectorBulkBuildMemory::budget_bytes`]: crate::config::VectorBulkBuildMemory::budget_bytes
//! [`VectorSerialBuildReason::BulkAttemptFailed`]: crate::index_lifecycle::VectorSerialBuildReason::BulkAttemptFailed
//! [`VectorSerialBuildReason::EarlierAttemptsFailed`]: crate::index_lifecycle::VectorSerialBuildReason::EarlierAttemptsFailed
//! [`VectorSerialBuildReason::TooManyRowsChanged`]: crate::index_lifecycle::VectorSerialBuildReason::TooManyRowsChanged
//! [`WriteAhead`]: memory::WriteAhead
//! [`gives_up`]: write::gives_up
//! [`read_tuning`]: source::read_tuning

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use slatedb::{Db, DbTransaction, IsolationLevel};

use super::rows::corruption;
use super::{progressed_build, VectorStepResult};
use crate::config::{IndexLifecycleScanTuning, SearchIndexBatchLimits, VectorBulkBuildTuning};
use crate::encoding::v2::keys::scope::DataScope;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::label_source;
use crate::index_lifecycle::outbox::{self, IndexOperationStepResult, StepCounters};
use crate::index_lifecycle::vector::seam::VectorDriverSeam;
use crate::index_lifecycle::worker::IndexWorkerWakeHandle;
use crate::index_lifecycle::{
    BulkBuildProgress, IndexOperationId, IndexOperationRecord, IndexRecordV2, SourceScanProgress,
    ValidatedVectorIndexDefinition, VectorPhysicalIndexId, VectorPhysicalLayout,
};
use crate::search::vector::{self, Distance, ValidatedVectorBuildGenerationHandle};
use discard::DiscardResume;
use memory::{BuildMemory, HostMemory, Ledger, WRITE_WINDOW_BYTES};
use parking::Parking;
use source::{ReadRun, Source, READ_RUN_BYTES, READ_RUN_IDS, READ_RUN_RETRY_DELAY};
use state::BuildState;
use write::{UnlinkBounds, UNLINKS_BEFORE_JUDGING, UNLINK_STEP_TIME};

pub(crate) use reports::VectorBuildReports;
pub(in crate::index_lifecycle::vector::driver) use state::StoredScan;

mod discard;
mod memory;
mod parking;
mod prepare;
mod reports;
mod source;
mod state;
mod write;

/// What a committed step of a bulk build made true of the stored rows.
pub(crate) enum BulkBuildCommit {
    /// A pass-3 step stored rows.
    Stored {
        /// Stage and graph position the next step starts from, or `None`
        /// once the whole graph is stored.
        next: Option<(BulkBuildProgress, u32)>,
        /// Leading journal entries the step staged or found nothing to stage
        /// for.
        journal_applied: usize,
    },
    /// A step deleted rows of a partially written graph.
    Discarded {
        /// Where the next deleting step resumes.
        resume: Option<DiscardResume>,
        /// Rows the step deleted.
        deleted: u64,
    },
}

/// Everything one step of either scan stage is bound to.
pub(super) struct ScanStep<'a> {
    pub(super) db: &'a Db,
    pub(super) transaction: &'a DbTransaction,
    pub(super) scope: DataScope,
    pub(super) operation: &'a IndexOperationRecord,
    pub(super) record: &'a IndexRecordV2,
    /// The physical layout `record` gives the generation, resolved once for
    /// the step.
    pub(super) layout: VectorPhysicalLayout,
    pub(super) definition: &'a ValidatedVectorIndexDefinition,
    pub(super) stored: &'a StoredScan,
    pub(super) limits: SearchIndexBatchLimits,
    pub(super) scan_tuning: IndexLifecycleScanTuning,
    pub(super) simhasher_registry: &'a Arc<vector::SimHasherRegistry>,
    pub(super) batch_reads: crate::batch_reads::BatchReads,
}

/// Who ran one step of a scan stage.
pub(super) enum ScanOutcome {
    /// The bulk build ran the step.
    Bulk(Box<VectorStepResult>),
    /// The serial scan must run it.
    Serial {
        /// Where the scan goes on from: the stored progress under the serial
        /// stage, and the start of the source for a build that leaves the
        /// bulk stage, which has nothing stored. The serial scan's first
        /// committed step is what stores the serial stage again.
        progress: SourceScanProgress,
        /// Whether that step's counters continue the stored ones.
        counters: StepCounters,
    },
}

/// What one pass over a build's state came to.
enum Stepped {
    /// The step has its outcome.
    Ran(ScanOutcome),
    /// The build waits: the step commits the stage unchanged and the
    /// operation stays parked.
    Parked,
}

/// Bulk builds of one database's vector driver.
pub(super) struct BulkBuilds {
    tuning: VectorBulkBuildTuning,
    /// One slot per operation with a scan step in this process. A slot lives
    /// until its operation steps past the scan or blocks.
    builds: parking_lot::Mutex<HashMap<IndexOperationId, Arc<tokio::sync::Mutex<BuildState>>>>,
    memory: Arc<BuildMemory>,
    /// Admits one build to passes 1 and 2 at a time.
    preparing: Arc<tokio::sync::Semaphore>,
    /// [`WRITE_WINDOW_BYTES`], which tests shrink.
    write_window_bytes: u64,
    /// [`READ_RUN_IDS`], [`READ_RUN_BYTES`] and [`READ_RUN_RETRY_DELAY`],
    /// which tests shrink.
    read_run: ReadRun,
    /// [`UNLINK_STEP_TIME`] and [`UNLINKS_BEFORE_JUDGING`], which tests
    /// shrink.
    unlink: UnlinkBounds,
    reports: Arc<VectorBuildReports>,
    parking: Arc<Parking>,
    /// The seam of the driver these builds belong to.
    seam: VectorDriverSeam,
}

impl BulkBuilds {
    /// `configured_memory_bytes` is what the configuration lets the rest of
    /// the process hold ([`crate::config::DbConfig::configured_memory_bytes`]),
    /// and `write_buffer_bytes` the part of it that is SlateDB's
    /// `max_unflushed_bytes`. `worker` wakes the lifecycle worker when a
    /// build that waited can step again, and `seam` is the driver's.
    pub(super) fn new(
        tuning: VectorBulkBuildTuning,
        configured_memory_bytes: u64,
        write_buffer_bytes: u64,
        worker: IndexWorkerWakeHandle,
        seam: VectorDriverSeam,
    ) -> Self {
        let parking = Arc::new(Parking::new(worker, seam.clone()));
        Self {
            tuning,
            builds: parking_lot::Mutex::new(HashMap::new()),
            memory: Arc::new(BuildMemory {
                policy: tuning.memory(),
                configured_bytes: configured_memory_bytes,
                write_buffer_bytes,
                host: HostMemory(seam.clone()),
                ledger: parking_lot::Mutex::new(Ledger::default()),
                parking: Arc::clone(&parking),
            }),
            preparing: Arc::new(tokio::sync::Semaphore::new(1)),
            write_window_bytes: WRITE_WINDOW_BYTES,
            read_run: ReadRun {
                ids: READ_RUN_IDS,
                bytes: READ_RUN_BYTES,
                retry_delay: READ_RUN_RETRY_DELAY,
            },
            unlink: UnlinkBounds {
                step_time: UNLINK_STEP_TIME,
                judged_after: UNLINKS_BEFORE_JUDGING,
            },
            reports: Arc::new(VectorBuildReports::with_seam(seam.clone())),
            parking,
            seam,
        }
    }

    pub(super) fn reports(&self) -> Arc<VectorBuildReports> {
        Arc::clone(&self.reports)
    }

    /// When the worker offers `operation_id` a step again at the latest, or
    /// `None` when its build does not wait.
    pub(super) fn parked_until(&self, operation_id: IndexOperationId) -> Option<Instant> {
        self.parking.until(operation_id)
    }

    /// Drops the graph and the reservation this process holds for
    /// `operation_id`, cancelling its passes 1 and 2. A later scan step of the
    /// operation starts from what is stored.
    pub(super) fn forget(&self, operation_id: IndexOperationId) {
        self.builds.lock().remove(&operation_id);
        self.reports.publish(operation_id, None);
        self.parking.clear(operation_id);
    }

    /// Bytes the builds reserve together.
    #[cfg(test)]
    pub(super) fn reserved_bytes(&self) -> u64 {
        self.memory.reserved()
    }

    /// Forgets every build ([`Self::forget`]): each drops its graph and its
    /// reservation, and passes 1 and 2 still running see their cancellation
    /// flag and end, which releases the memory and the turn they hold.
    pub(super) fn release(&self) {
        // Out of the lock first: dropping a build aborts its task and frees
        // its graph.
        let builds = std::mem::take(&mut *self.builds.lock());
        builds.into_keys().for_each(|operation_id| {
            self.reports.publish(operation_id, None);
            self.parking.clear(operation_id);
        });
    }

    /// Runs one step of a bulk build, or tells the caller to run the serial
    /// scan.
    ///
    /// The outbox runs one step of an operation at a time and reports each
    /// commit through [`Self::confirm`] before the next step. A step never
    /// waits: one that finds its build waiting commits the stored stage
    /// unchanged and leaves the operation parked ([`Parking`]). An error
    /// leaves the stored rows and a graph in pass 3 as the last confirmed
    /// step left them, except that a graph an unlink left torn is gone, and
    /// the next step deletes the stored rows. A failure that would block the
    /// operation at the bulk stage is not returned from that stage: the step
    /// reports a transient failure, the build deletes what is stored and
    /// returns to the serial stage, and the failure is returned from there
    /// (see "Blocked builds" in the module documentation).
    pub(super) async fn scan_step<D: Distance>(&self, step: &ScanStep<'_>) -> Result<ScanOutcome> {
        let operation_id = step.operation.operation_id();
        // A step is when builds hold most: the ledger looks at the process.
        self.memory.observe();
        match step.stored {
            StoredScan::Serial(_) => {}
            StoredScan::Bulk(_) => self.reports.found_at_bulk_stage(operation_id),
        }
        let slot = Arc::clone(self.builds.lock().entry(operation_id).or_default());
        let mut state = slot.lock().await;
        let stepped = self.advance::<D>(step, &mut state).await;
        self.reports.publish(operation_id, state.activity());
        match stepped {
            Ok(Stepped::Parked) => {
                self.seam.bulk_step_parked();
                Ok(ScanOutcome::Bulk(Box::new(waiting(step))))
            }
            Ok(Stepped::Ran(outcome)) => {
                self.parking.clear(operation_id);
                Ok(outcome)
            }
            Err(error) => {
                self.parking.clear(operation_id);
                Err(error)
            }
        }
    }

    /// The outcome of a step in which the serial scan, taking the build over
    /// from the bulk stage, failed with `error`: a failure that would block
    /// the operation is returned only once the build has left that stage
    /// ([`Self::failed`]), and this step reports a transient one.
    pub(super) async fn serial_scan_failed(
        &self,
        step: &ScanStep<'_>,
        error: HelixDbError,
    ) -> Result<VectorStepResult> {
        if !blocks(&error) {
            return Err(error);
        }
        let operation_id = step.operation.operation_id();
        let slot = Arc::clone(self.builds.lock().entry(operation_id).or_default());
        let mut state = slot.lock().await;
        *state = self.failed(step, error)?;
        Ok(VectorStepResult::ordinary(
            IndexOperationStepResult::TransientFailure,
        ))
    }

    /// Applies a committed step to what this process holds of its build.
    ///
    /// A commit of a state the process has since dropped changes nothing.
    pub(super) async fn confirm(&self, operation_id: IndexOperationId, commit: BulkBuildCommit) {
        let Some(slot) = self.builds.lock().get(&operation_id).cloned() else {
            return;
        };
        let mut state = slot.lock().await;
        match commit {
            BulkBuildCommit::Discarded {
                resume: next,
                deleted: step_deleted,
            } => {
                let BuildState::Discarding {
                    resume, deleted, ..
                } = &mut *state
                else {
                    return;
                };
                *resume = next;
                *deleted = deleted.saturating_add(step_deleted);
            }
            BulkBuildCommit::Stored {
                next,
                journal_applied,
            } => {
                let BuildState::Writing(writing) = &mut *state else {
                    return;
                };
                writing.journal.drain(..journal_applied);
                let Some((progress, position)) = next else {
                    tracing::info!(
                        operation_id = %operation_id.as_uuid(),
                        elapsed_ms = writing.started.elapsed().as_millis() as u64,
                        nodes_unlinked = writing.unlinks.nodes,
                        unlink_ms = writing.unlinks.time.as_millis() as u64,
                        longest_step_ms = writing.longest_step.as_millis() as u64,
                        "bulk vector build stored its graph"
                    );
                    drop(state);
                    self.forget(operation_id);
                    return;
                };
                writing.committed = progress;
                writing.position = position;
            }
        }
        self.reports.publish(operation_id, state.activity());
    }
}

/// Whether the outbox would block the operation for `error`, rather than
/// retry the step or stop the worker.
fn blocks(error: &HelixDbError) -> bool {
    match outbox::DriverFailure::of(error) {
        outbox::DriverFailure::Blocks => true,
        outbox::DriverFailure::Stops | outbox::DriverFailure::Retried(_) => false,
    }
}

impl ScanStep<'_> {
    /// The one physical namespace a bulk build of the step's generation
    /// writes: a generation partitioned by tenant is never built in bulk.
    fn bulk_namespace(&self) -> Result<VectorPhysicalIndexId> {
        match self.layout {
            VectorPhysicalLayout::Unpartitioned { physical_index_id } => Ok(physical_index_id),
            VectorPhysicalLayout::Partitioned => Err(corruption(
                "bulk vector build targets a partitioned generation",
            )),
        }
    }

    /// The build's source as it is now: the label's members up to the
    /// build's bound, in a snapshot taken after the build's creation
    /// committed, so every later write to a row of theirs has a queued
    /// operation. The snapshot is dropped with this call: the rows are read
    /// later, each run under a snapshot of its own ([`SourceRows`]).
    ///
    /// [`SourceRows`]: source::SourceRows
    async fn source(&self, read_run: ReadRun, seam: &VectorDriverSeam) -> Result<Source> {
        let kind = self.definition.element_kind();
        let upper = label_source::upper_id(self.scope, kind, self.stored.progress())?;
        let snapshot = self.db.begin(IsolationLevel::Snapshot)?;
        let layout = label_source::label_layout(&snapshot).await?;
        let mut members = label_source::label_members(
            &snapshot,
            layout,
            kind,
            self.definition.label().as_str(),
            self.scope,
        )
        .await?;
        drop(snapshot);
        members.remove_range((std::ops::Bound::Excluded(upper), std::ops::Bound::Unbounded));
        Ok(Source {
            db: self.db.clone(),
            scope: self.scope,
            kind,
            operation_id: self.operation.operation_id(),
            index_id: self.operation.index_id(),
            generation: self.operation.generation(),
            definition: self.definition.clone(),
            members,
            max_input_bytes: self.limits.max_input_bytes().get(),
            read_run,
            seam: seam.clone(),
        })
    }

    /// Handle of the unpartitioned generation this step builds.
    fn generation<D: Distance>(
        &self,
        physical_index_id: VectorPhysicalIndexId,
    ) -> Result<ValidatedVectorBuildGenerationHandle> {
        ValidatedVectorBuildGenerationHandle::try_from_building::<D>(
            self.scope,
            self.record,
            self.operation.operation_id(),
            physical_index_id,
        )
        .map_err(|error| corruption(error.to_string()))
    }
}

/// A step that commits the stage as it is stored.
fn waiting(step: &ScanStep<'_>) -> VectorStepResult {
    VectorStepResult::ordinary(progressed_build(step.stored.stage()))
}

#[cfg(test)]
#[path = "../../../../../tests/unit/vector_bulk_build_contracts.rs"]
mod contract_tests;
