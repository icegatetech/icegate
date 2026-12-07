# icegate-console

A read-only internal web UI for an IceGate deployment. It shows four things, all from
persisted state:

- the Iceberg catalog, down to the footer of a Parquet data file;
- the WAL queue, down to the footer of a segment;
- the shift status of each signal, inferred from the WAL and the table's snapshots;
- when the configuration names them, the jobs of the shift and maintain services, down to a
  task's last error and trace (see [Jobs](#jobs)).

It never writes to the catalog, the warehouse, the WAL or a job-state store. It does not see
ingest's in-memory state, so a batch that ingest has accepted but not yet written to the WAL does
not appear. There is no cache and no background polling: every request reads storage afresh. The
pipeline, queue, topic, catalog, namespace, table, jobs, job and run panels have a Refresh button
that repeats the read; the segment, snapshot, manifest, data-file and metadata-log-entry pages have
none, since they show one fixed object. There is no live streaming.

The console is an operator tool for one deployment.

## Screens

| Screen | Path | Shows |
|--------|------|-------|
| Pipeline | `/` | One row per signal, left to right as the data flows: the WAL topic with what waits in it, the shift as an arrow from topic to table carrying the shift state, and the table led by the age of its last shift commit. A signal whose read fails shows the failure in its own row and leaves the others intact. When the `jobs` block names its `shift_service`, the shift also links to the newest run of the signal's shift job; the link is resolved when followed, and answers not found only when every store answers that it keeps no run of that job; when none keeps it and a store cannot be read, the link answers that store's failure instead, since the job may be in it. |
| Queue | `/queue` | One summary per WAL topic. |
| Topic | `/queue/{topic}` | The whole listing of one topic, newest first, paginated, and a link to the table it shifts into. Each segment is marked `shifted` or `pending` against the committed offset, and a shifted one names the snapshot that moved it while the table still records that. |
| Segment | `/queue/{topic}/segments/{offset}` | The segment's object facts, whether it is shifted and by which snapshot, the segments beside it, and its Parquet footer. A segment below the oldest the WAL holds, or above the newest, gets a page saying so with a link to that segment; one missing from inside the WAL is shown as a failure. |
| Catalog | `/catalog` | Every namespace's tables. A table whose metadata cannot be read shows the reason in its own row, and the other tables still render. A failure to list the namespaces or their tables leaves no complete list, so the whole panel shows that error instead. |
| Namespace | `/catalog/{namespace}` | The namespace's properties and its tables, listed as the catalog lists them. |
| Table | `/catalog/{namespace}/{table}` | Tabs: Overview, Schema, Partitioning, Sort order, Properties, Snapshots, Metadata log. Overview leads with the current snapshot, the WAL topic that feeds the table and its last shift commit, and the records, data files and size the current snapshot's summary records; the metadata file's identity follows. Only Snapshots paginates. |
| Snapshot | `.../snapshots/{snapshot_id}` | The snapshot's summary (for a shift commit, the run of WAL segments it moved; for a snapshot a job task wrote, that task under Written by, linked to its row on its run's page through Run task when there is a `jobs` block), its manifest list with each manifest's per-partition-field bounds, then every entry of every manifest as one paginated list, marked `extracted`: the console gathers it from the manifests, it is not a field of the snapshot. |
| Metadata log entry | `.../metadata-log/{metadata_file}` | What an earlier metadata file of the table held, compared with the table as it is now, with links to the files written just before and after it. The file is addressed by its whole location, encoded as one path segment, so two files of one name in different directories each have their own page; a location the metadata log no longer retains is not found. |
| Manifest | `.../manifests/{manifest_index}` | The manifest's entries, paginated. |
| Data file | `.../entries/{entry_index}` | One data file as the manifest records it, then its Parquet footer; when the file is gone or its footer unreadable, the record still shows and the footer's section says why. How the footer shows column statistics, including a bound the file does not record as exact, is documented on `render_statistic` in [`src/parquet_footer/view.rs`](src/parquet_footer/view.rs). |
| Jobs | `/jobs` | One table of every configured service's jobs, grouped by service in configuration order: each job's latest run with its age, status and [health](#health), and the task to read first (the one in the worst trouble, or else the slowest) with its last error and trace. A service whose store cannot be read shows the failure in its own group, and a job whose newest run cannot be read in its own row; the others render. Present only with a `jobs` block, as is its sidebar entry. |
| Job | `/jobs/{service}/{job}` | The newest run summarized, with its health, then every run the store keeps, newest first, paginated, each linking to its run. |
| Run | `.../runs/{iteration}` | The run's own fields, then its tasks in the order they first started, never-started tasks last: each one's condition, attempts, last error, [what it worked on](#what-a-task-worked-on), timings, the worker holding it, dependencies and [baggage](#baggage), which carries its trace; then each task's input and output, expandable. A run that cleanup removed answers 404 with a link to the newest run the store still keeps, or with none when cleanup left no other; a run newer than the newest is not found. |
| Newest run | `/jobs/newest-run?job={job}` | Redirects to the newest run of the job, in the first configured service whose store keeps it: the pipeline's way to a shift job without reading job state itself. |
| Run task | `/jobs/run?job={job}&iteration={n}&task={id}` | Redirects to the task's row on the page of the requested run, in the service whose store keeps the job; when several services keep a job of that code, in the one whose copy of the run holds the task, and not found when each of them keeps the run without it. The snapshot page's way to the task that wrote it without reading job state itself. A missing or unparseable parameter is a 400. |

A snapshot id is shown whole only where the snapshot is the subject: its own page and its own row
on the Snapshots tab. Everywhere else it is a reference, shortened. A list of files shows each
file by its name; the whole path is its tooltip. A value shown shortened, and
every storage path, snapshot id and table UUID a page names, has a copy button beside it that
copies the whole value. Copying works over plain HTTP too, where
browsers withhold their clipboard API; `assets/copy.js` says how.

The routes, the liveness probe `/health`, and the request timeout are defined in
[`src/server.rs`](src/server.rs).

An offset that does not resolve is shown as an error and never as a number. When the committed
offset of a topic does not resolve, the topic page classifies no segment, since a classification
against an unknown offset would be a guess.

## Shift states

Ingest writes to the WAL; the shift then moves WAL segments into the Iceberg table and records the
newest WAL offset it moved in the snapshot summary. The console cannot ask the shift what it is
doing. It resolves the table's committed offset, lists the WAL from the next offset, and compares.
The states are derived in [`src/shift/state.rs`](src/shift/state.rs).

| State | Meaning for an operator |
|-------|-------------------------|
| Empty | Nothing was ever shifted and the WAL holds nothing. A fresh deployment, or one that has seen no data for this signal. |
| Not started | Nothing was ever shifted, and the WAL holds segments waiting for the first shift. Normal shortly after the first ingest; if it persists, check that the shift is running. |
| Caught up | The table holds everything the WAL has. |
| Behind | The WAL holds segments the table does not. The row shows how many, how large, and how long the oldest has waited. A small backlog is normal between shifts; a backlog that keeps growing means the shift is stalled or slower than ingest. |
| Gap (Gone) | The WAL no longer starts at the offset the shift needs next; it starts later. Segments were removed before they were shifted. The shift cannot proceed past this on its own. |
| Gap (Missing) | The WAL has a hole inside the run the shift needs: one segment is absent between present ones. The shift cannot proceed past this on its own. |
| Error | The console could not establish the state, and shows the cause without drawing a conclusion about the shift. Three causes: the table could not be loaded, so the catalog is the place to look and the WAL was not listed; the table's committed offset does not resolve, so again the WAL was not listed; or listing the WAL failed for a reason that is not a missing segment, for example a storage outage. |

The screen marks a fault as such, and sets a backlog waiting to be shifted (Not started, Behind)
apart from a settled state; which states are which is `ShiftState::is_fault` and
`ShiftState::pending_run` in [`src/shift/state.rs`](src/shift/state.rs). On the pipeline the arrow
between topic and table says the same in its line: thin and grey when settled, heavy while
segments wait, red and broken, without a head, on a fault. Caught up only says
nothing is waiting in the WAL; whether data still arrives shows in the age of the last shift
commit.

### Where the committed offset and the last shift commit come from

The two are read separately, and only the first decides the shift state.

- The **committed offset** is `resolve_committed_offset` from `icegate-common`
  ([`wal_offset.rs`](../icegate-common/src/wal_offset.rs)), the rule the shift itself resumes
  by: it starts at the current snapshot and walks its parents to the first offset recorded.
- The **last shift commit** is shown, with its age, above the table's current snapshot on the
  pipeline screen and on the table's Overview tab, and nothing else uses it. It is found by `find_last_shift_commit` in
  [`src/shift/commit.rs`](src/shift/commit.rs), which documents which snapshots count.

After a compaction the two can disagree, and that is expected. The committed offset still
resolves through the compaction's `replace` snapshot. The last shift commit can read "no shift
commit" when the catalog returns only the current snapshot.

Both are taken from the table, never from ingest, so the shift state is only as fresh as the
last snapshot the catalog returns.

## Jobs

The shift and maintain services coordinate their jobs through job state that each keeps in its
own store. The console only lists and reads that state, through jobmanager's `JobStateReader`; it
builds no job pool, so it never takes hold of a task or changes a run. The `jobs` block of the
configuration names each service's store and a label for it (`JobsConfig` in
[`src/config.rs`](src/config.rs)); without the block there is no Jobs section. A store that
cannot be reached at startup does not stop the console: its service shows the failure, and the
next page tries the store again. A screen gives each service's reads a share of its request
timeout (`measure_read_budget` in [`src/jobs/web/mod.rs`](src/jobs/web/mod.rs)), so a store
that stops answering fails only its own rows.

### Health

A job's health is judged from its newest run and the spacing of its runs. When each label
applies, and which wins when several do, is documented on `JobHealth`, `judge_health` and
`QUIET_AFTER_GAPS` in [`src/jobs/health.rs`](src/jobs/health.rs). Red is kept for faults, as on
the pipeline's arrow:

| Health | Severity |
|--------|----------|
| ok | settled |
| retrying | waiting |
| stuck | fault |
| failed | fault |
| quiet | waiting |

### What a task worked on

A task's payloads are decoded by its code with the shared payload types of `icegate-common`
([`job_payload.rs`](../icegate-common/src/job_payload.rs)), by `describe_task_work` in
[`src/jobs/payload.rs`](src/jobs/payload.rs): a shift's WAL segments and the files it wrote, a
commit's last offset, a compaction's table, partition and input files. A shift's segments read
as runs of consecutive offsets (the payload lists every offset). What a payload names is shown
as text: what a task links to comes from its [baggage](#baggage). A payload that does not decode
is shown as text, shortened, with a button that copies that text whole, and marked `raw`, never
as a guess. Bytes that are not UTF-8 show as replacement characters, so the copy is the text
shown, not the payload's bytes.

### Baggage

A task's baggage is the set of entries its service recorded beside the task in job state; the
run page lists each task's entries with their labels. The entries of the keys
`icegate_common::job_baggage` defines read as what they name, each linking only to a target the
page's own read found:

- the trace id (`TRACE_ID_KEY`), linking to its trace as [Traces](#traces) describes;
- WAL segments (`WAL_TOPIC_KEY` with `WAL_OFFSETS_KEY`): the offset range, with how many
  segments the task reads within it when `WAL_SEGMENTS_KEY` counts them, each end linking to its
  segment while the WAL holds it, and the topic, when it is a WAL signal's, linking to its page.
  A shift task's range covers the segments it reads, which need not be every segment inside it;
  its payload lists them;
- the table (`TABLE_KEY`) and the snapshot the task committed (`SNAPSHOT_ID_KEY`), each linking
  to its page while the table holds it. A snapshot the table no longer holds is marked so; when
  the table cannot be read, neither links.

Every other entry, a key the console does not know or a value that does not read, is shown as
stored and labelled by its key. Links come from baggage alone, so a run written before its
service recorded baggage shows no links.

### Traces

A task links to the trace of its latest execution when the configuration sets
`trace_link_template`, a URL with `{trace_id}` standing for the trace id, and the task recorded
one. The id is the one the service's start hook, `TraceStartBaggage` in
`icegate_common::job_baggage`, recorded in the execution's baggage when the execution started;
the trace context a payload carries, the trace of the plan that created the task, is never
linked. The Docker Compose config points the template at Grafana Explore on its Jaeger datasource
([`config/docker/console.yaml`](../../config/docker/console.yaml)); whether the trace an id names
was exported and is still kept is up to the tracing backend.

## What a read costs

Every request reads storage; the costs differ by screen.

- **Pipeline and Queue** list only the pending run of each topic: the segments after the
  committed offset. The cost follows the backlog, not the WAL's age.
- **Topic** lists every segment the topic holds, because it shows them all, and reads the table's
  committed offset to mark each one; that is one listing per load. On a topic with a long retained
  WAL this is a full listing on each load and each Refresh. Use the overview when you only need to
  know whether the shift is keeping up. The page size is in
  [`src/web/pagination.rs`](src/web/pagination.rs).
- **Snapshot** reads its manifest list and, for the page of its data-file list asked for, only
  the manifests that page reaches, located by the entry counts the list records. A list that
  leaves a count out, as a v1 one may, has every manifest read.
- **Segment and data file** read one object's footer.
- The snapshot page and the Snapshots tab also check the WAL, but only to decide which offsets
  link to their segments. Those checks, and the run page's, are bounded by `LINK_CHECK_TIMEOUT`
  in [`src/queue/read.rs`](src/queue/read.rs); one that runs out leaves its values unlinked
  rather than holding the page.
- **Catalog** loads every table's metadata, so its cost grows with the number of tables.
- **Jobs** lists each service's store once and reads each job's newest state object. A state
  object holds the payloads of all its run's tasks, so a view downloads each object whole. How
  many are read at once from each store is `RUN_READ_CONCURRENCY` in
  [`src/jobs/read.rs`](src/jobs/read.rs).
- **Job** lists the job's runs and reads the newest; the run history is the listing alone.
- **Run** lists the job's runs and reads the one asked for. It also lists each WAL topic its
  tasks' baggage names, once, from the lowest offset named, and loads each table named, once,
  only to decide what the baggage links to, bounded like the snapshot page's checks.
- **Newest run** and **Run task** each list the job in every service's store when the link is
  followed; the pipeline and snapshot pages themselves read no job state.

## Assets

The pages link to a stylesheet and scripts under `/static`. They are build output and are not
committed. Build them with:

```sh
make console-assets
```

The target runs [`scripts/build-assets.sh`](scripts/build-assets.sh), which downloads pinned
releases, checks each against a pinned checksum, and writes into `static/`. The versions and
checksums are in that script. The container image builds the same assets itself, so the target is
only needed for a local run.

## Running locally

```sh
make console-assets
cargo run -p icegate-console -- run --config <file>
```

The configuration shape, and what it rejects, is `ConsoleConfig` in
[`src/config.rs`](src/config.rs); the optional `jobs` block is described under [Jobs](#jobs). A
working example for the Docker Compose stack is
[`config/docker/console.yaml`](../../config/docker/console.yaml). The `queue` block must name the
same location ingest writes to. `static_dir` must point at the assets directory; the default is
where the image ships them, so a local run sets it to this crate's `static/`.

The Docker Compose stack runs the console. The Helm chart can run it, but it is off by default
(`console.enabled`). Their wiring lives in [`config/docker`](../../config/docker) and
[`config/helm/icegate`](../../config/helm/icegate).
