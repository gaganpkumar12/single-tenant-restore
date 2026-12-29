# Single-tenant backup and restore

Restore selected projects, tasks and comments from a tenant snapshot. A dry run validates the entire hierarchy and records live revisions. Applying a selection queues a durable job. Each tenant continues to use its own records while the worker restores another tenant.

### Try it

Requires JDK 21, Maven 3.9+, Docker Compose and Python 3.9+.

```sh
docker compose up -d --wait
mvn package
python3 scripts/demo.py
```

The demo starts the API and a separate worker, deletes A's synthetic project, preserves a newer edit, and restores three selected records. It terminates the worker inside its database transaction and verifies rollback before restart. Tenant B edits a project with the same ID throughout. The script checks B's whole final snapshot, including revisions, against B's own acknowledged writes. Run it with a dedicated database and available loopback port 8082.

### Use the service

Run `java -jar target/single-tenant-restore-1.0.0.jar` for the API. Run a second copy with `--spring.main.web-application-type=none --worker.enabled=true` to process jobs. Local demo credentials are `Bearer local-demo-a` and `Bearer local-demo-b`. Set distinct `TENANT_A_TOKEN` and `TENANT_B_TOKEN` values to override them. Every endpoint resolves the tenant from its Authorization header.

| Method and route | Operation |
| --- | --- |
| PUT /items | Create with version 0, or edit with the last returned revision. Supply id, kind, parent and content. |
| DELETE /items/{id}?version=… | Tombstone the selected record and its live descendants. |
| GET /snapshot | Export the authenticated tenant in one MVCC statement. Save its JSON for recovery. |
| POST /restores | Upload the exported JSON. Returns a job ID and diff with snapshot content, live content, observed revisions and decisions. |
| POST /restores/{id}/apply | Send `{"ids":["…"]}`. Include missing ancestors. Replaying the same selection returns the existing job. |
| GET /restores/{id} | Inspect the diff and each selected row's final outcome. |

### Concurrency and scope

Tenant and record ID form a composite primary key and foreign key. The restore job and staging keys also include the tenant. The API rejects cross-tenant snapshots and only exposes jobs belonging to the caller. Staging validates unique IDs and the project → task → comment hierarchy before writing anything live.

A tenant-scoped transaction lock serializes mutations within one tenant. Every record write takes a new sequence revision, including deletion. A newer differing value becomes a conflict at staging. Apply checks the revision observed in the dry run again. Existing rows with matching content are unchanged. Missing rows and matching tombstones are eligible for selective recovery. The worker processes parents first and records any dependency or version conflict alongside successful selections.

The queue claim, restored rows and outcomes commit together. PostgreSQL releases the claim and rolls back tentative changes on worker death. A restarted worker picks up the saved selection. The demo targets snapshots of up to 10,000 records and uses one transaction per selected batch. Exported JSON is a trusted operator backup. Authentication here models two local tenants. Production use requires managed identity, backup authenticity and protected external storage.

### Rust snapshot CLI

With Rust 1.93+, build the optional command from the repository root. Export validates the response before emitting it on stdout. Offline validation checks the tenant, format, record IDs, versions and parent types.

```sh
cargo build --locked --manifest-path cli/Cargo.toml
TENANT_TOKEN=local-demo-a cli/target/debug/tenant-snapshot export A http://localhost:8082 > tenant-a.json
cli/target/debug/tenant-snapshot validate A tenant-a.json
```

Start the API before exporting. To exercise both CLI commands inside the crash demo, run `SNAPSHOT_CLI=cli/target/debug/tenant-snapshot python3 scripts/demo.py` with the API port available.

### Restore a hierarchy safely

A restore preview now retains the snapshot, the exact text and deletion status seen at review, and the latest live values and revisions. Older jobs have null review fields when no original text was captured.

- The default `BEST_EFFORT` mode preserves independent recovery of a task when its parent still exists but changed.
- Send `{"ids":["p","t","c"],"mode":"STRICT"}` to the apply endpoint to skip descendants of a conflicted project. A changed unselected ancestor also blocks the branch. The response names the original ancestor in `blocked_by`. Independent branches can still succeed.
- An identical replay returns the saved job. Changing the mode or selected IDs returns HTTP 409.

With the database running and the JAR built, run `python3 scripts/strict_demo.py` on a disposable database. It compares both modes, tests a changed unselected grandparent and checks isolation for overlapping customer IDs. See [the observed results](evidence/strict.json).
