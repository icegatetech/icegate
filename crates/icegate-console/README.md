# icegate-console

A read-only internal web UI for an IceGate deployment. It shows three things, all from
persisted state:

- the Iceberg catalog, down to the footer of a Parquet data file;
- the WAL queue, down to the footer of a segment;
- the shift status of each signal, inferred from the WAL and the table's snapshots.

It never writes to the catalog, the warehouse or the WAL. It does not see ingest's in-memory
state, so a batch that ingest has accepted but not yet written to the WAL does not appear. There
is no cache and no background polling: every request reads storage afresh. The pipeline, queue,
topic, catalog, namespace and table panels have a Refresh button that repeats the read; the
segment, snapshot, manifest, data-file and metadata-log-entry pages have none, since they show one
fixed object. There is no
live streaming.

The console is an operator tool for one deployment.

## Screens

| Screen | Path | Shows |
|--------|------|-------|
| Pipeline | `/` | One row per signal, left to right as the data flows: the WAL topic with what waits in it, the shift as an arrow from topic to table carrying the shift state, and the table led by the age of its last shift commit. A signal whose read fails shows the failure in its own row and leaves the others intact. |
| Queue | `/queue` | One summary per WAL topic. |
| Topic | `/queue/{topic}` | The whole listing of one topic, newest first, paginated, and a link to the table it shifts into. Each segment is marked `shifted` or `pending` against the committed offset, and a shifted one names the snapshot that moved it while the table still records that. |
| Segment | `/queue/{topic}/segments/{offset}` | The segment's object facts, whether it is shifted and by which snapshot, the segments beside it, and its Parquet footer. A segment below the oldest the WAL holds, or above the newest, gets a page saying so with a link to that segment; one missing from inside the WAL is shown as a failure. |
| Catalog | `/catalog` | Every namespace's tables. A table whose metadata cannot be read shows the reason in its own row, and the other tables still render. A failure to list the namespaces or their tables leaves no complete list, so the whole panel shows that error instead. |
| Namespace | `/catalog/{namespace}` | The namespace's properties and its tables, listed as the catalog lists them. |
| Table | `/catalog/{namespace}/{table}` | Tabs: Overview, Schema, Partitioning, Sort order, Properties, Snapshots, Metadata log. Overview leads with the current snapshot, the WAL topic that feeds the table and its last shift commit, and the records, data files and size the current snapshot's summary records; the metadata file's identity follows. Only Snapshots paginates. |
| Snapshot | `.../snapshots/{snapshot_id}` | The snapshot's summary (for a shift commit, the run of WAL segments it moved), its manifest list with each manifest's per-partition-field bounds, then every entry of every manifest as one paginated list, marked `extracted`: the console gathers it from the manifests, it is not a field of the snapshot. |
| Metadata log entry | `.../metadata-log/{metadata_file}` | What an earlier metadata file of the table held, compared with the table as it is now, with links to the files written just before and after it. The file is addressed by its whole location, encoded as one path segment, so two files of one name in different directories each have their own page; a location the metadata log no longer retains is not found. |
| Manifest | `.../manifests/{manifest_index}` | The manifest's entries, paginated. |
| Data file | `.../entries/{entry_index}` | One data file as the manifest records it, then its Parquet footer; when the file is gone or its footer unreadable, the record still shows and the footer's section says why. How the footer shows column statistics, including a bound the file does not record as exact, is documented on `render_statistic` in [`src/parquet_footer/view.rs`](src/parquet_footer/view.rs). |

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
  link to their segments. Those checks are bounded by `WAL_LINK_CHECK_TIMEOUT` in
  [`src/queue/read.rs`](src/queue/read.rs); one that runs out leaves the offsets unlinked rather
  than holding the page.
- **Catalog** loads every table's metadata, so its cost grows with the number of tables.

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
[`src/config.rs`](src/config.rs). A working example for the Docker Compose stack is
[`config/docker/console.yaml`](../../config/docker/console.yaml). The `queue` block must name the
same location ingest writes to. `static_dir` must point at the assets directory; the default is
where the image ships them, so a local run sets it to this crate's `static/`.

The Docker Compose stack runs the console. The Helm chart can run it, but it is off by default
(`console.enabled`). Their wiring lives in [`config/docker`](../../config/docker) and
[`config/helm/icegate`](../../config/helm/icegate).
