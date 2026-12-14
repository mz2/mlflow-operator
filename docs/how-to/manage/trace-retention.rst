Trace archival and expiry
=========================

The charm can run native trace archival in the MLflow container. Archival is
disabled by default and requires the tested MLflow 3.15.1 workload and PostgreSQL.

Archival configuration
----------------------

To archive finalized traces older than 30 days, up to 100 traces per server pass:

.. code-block:: bash

   juju config mlflow-server trace_archival_retention_days=30 \
       trace_archival_max_traces_per_pass=100

The retention period accepts whole days from 0 to 36500. Zero disables archival.
The batch limit accepts 1 to 1000. It bounds traces archived, while candidate
selection may examine more traces.

Archives use ``trace-archive/`` in the existing MLflow artifact bucket. The bucket
comes from the S3 relation, falling back to ``default_artifact_root`` when the
relation omits it. The endpoint and credentials come from the existing relation.
The charm renders MLflow's native configuration. Its periodic task polls every
minute and admits archival passes at an internal interval of 300 seconds.

Native workspace and experiment archival overrides apply. Archived traces remain
readable, while span-content searches and additional span writes are unavailable.

Native scheduling
-----------------

MLflow's job executor starts with the tracking server and runs its native archival
scheduler. It also provides scoring and optimization workers. The charm restarts
the tracking server when archival settings change so MLflow reloads its configuration.

The scheduler lock and interval are local to each server process. With multiple
tracking servers, each can run a pass with its own batch limit. MLflow checks the
trace state and payload generation when finalizing archival. The configured batch
limit is not a deployment-wide limit.

Read MLflow's native scheduler messages in the tracking server's workload log.
They report archived traces and processed workspace scopes. Individual workspace
failures are logged and retried on later passes. The aggregate count does not
confirm that every workspace succeeded.

To stop archival:

.. code-block:: bash

   juju config mlflow-server trace_archival_retention_days=0

Disabling archival leaves the native job executor enabled. Archival preserves
trace data. Permanent deletion is a separate operation.

Gated permanent expiry
----------------------

Expiry is separate from archival and disabled unless ``trace_expiry_config`` is
configured. It requires the tested MLflow 3.15.1 workload, PostgreSQL, one
application unit, and persistent ``expiry-state`` storage. The volume is
mounted at ``/var/lib/mlflow-expiry``. Provision it when deploying the charm,
using a persistent storage pool and ``--storage expiry-state=10G`` with a
size appropriate to the retained audit. Juju storage changes on an existing
Kubernetes application may require redeployment. Plan that separately before
upgrading. No expiry policy or retention period is selected automatically.

Preserve evidence on the S3 service used by MLflow, in a separate bucket or
``curated/<tenant>/`` prefix. The workload reads it using the related S3
credentials and endpoint. Give the curator tenant-scoped listing, reading and
conditional creation permissions. Protect curated objects from overwrite,
deletion and object lifecycle expiry. Native artifact and archival paths must
stay outside the reserved ``curated/`` namespace. The charm places archives in
the sibling ``trace-archive/`` prefix. The expiry worker refuses an archival
location at the bucket root.

Medic publishes immutable snapshots with their manifest last and reads them
back before issuing a receipt. The worker reads the scope marker, indexes
bounded manifests, then verifies every object of each selected snapshot in a
temporary local directory before deletion. It never writes to the curated
prefix. Object listing is bounded to 1000 snapshots. Each snapshot is limited
to 64 MiB. Partition larger collections into explicit store policies.

The ``expiry-state`` volume holds audit records, interrupted intents, cursors
and locks. It must provide durable ``fsync`` and POSIX file locking. Restrict
access to authorized operators and back it up. Do not use ephemeral storage,
a symlink, or independent per-replica copies. Scaling beyond one unit blocks
expiry. Simple local store names remain supported for offline fixtures.

Write ``expiry.json`` using your chosen retention period. This example uses
an illustrative period, not a production recommendation:

.. code-block:: json

   {
     "enabled": true,
     "dry_run": true,
     "interval_seconds": 300,
     "max_traces_per_pass": 100,
     "policies": [{
       "tenant": "certification",
       "workspace": "res-prj-medic",
       "tracking_uri": "https://mlflow-api.canonical.com",
       "experiments": ["34"],
       "store": "s3://mlflow/curated/certification",
       "retention_days": 90
     }]
   }

The endpoint identifies this deployment in the source provenance. The worker
uses the local workspace-aware tracking store and reads curated evidence from
the related S3 service. The
operator is responsible for binding that endpoint to the correct deployment.
Each store has exactly one policy and its complete scope must match
``scope.json``. Experiment ownership is checked in MLflow on every pass.

.. code-block:: bash

   juju config mlflow-server trace_expiry_config=@expiry.json

Dry run is the default even when the field is omitted. Review the durable
``.expiry.sqlite3`` audit under
``/var/lib/mlflow-expiry/policies/<store-hash>/``, where ``store-hash`` is the
SHA-256 of the exact S3 URI in UTF-8. Its ``events.payload`` records
are JSON. Events distinguish skipped traces, eligible ``would-delete`` traces,
deletion intents, verified results and recovered interrupted intents. They
record scope, experiment, policy hash, cutoff and exact trace and snapshot
identities without trace content or credentials. The workload log reports
polls and sanitized failures. Stop expiry before taking a consistent audit
copy, or use SQLite's backup API.

A trace can expire only if all of these conditions hold:

* Its experiment belongs to the configured workspace.
* It finished with ``OK`` or ``ERROR`` and its completion time precedes the
  policy cutoff. Start time alone does not establish age.
* Neither trace nor experiment has a ``retention.keep`` tag. Presence is a
  hold even when its value is ``false``.
* A complete curated snapshot has the exact scope and source trace identity,
  all retained files verify, and its original-source fingerprint matches a
  fresh full trace read. The native ``trace:/experiment/id`` and HTTP
  ``tr-id`` spellings of the same span trace-ID attribute are equivalent. All
  other trace content stays part of the fingerprint. A source link alone never
  passes this gate.

Traces without such a copy remain intact and are reported as skipped. Older
snapshots without ``source_trace_hash`` must be curated again. Archival changes
source storage tags, so curate the archived source again before expiry. Legacy
artifact-repository traces are skipped because this job cannot guarantee their
artifact cleanup. Snapshots and proposal artifacts are never removed.

Only after reviewing dry-run results, set ``dry_run`` to ``false`` in the
same policy and apply it again. This permits irreversible native exact-ID
trace deletion. It is not run soft deletion or run garbage collection. Keep
source traces quiescent during expiry. Native MLflow deletion has no atomic
compare-and-delete operation, so a concurrent metadata or hold change after
the final read cannot be guaranteed to prevent deletion.

One bounded page from one policy is processed per interval. Policies and
experiments rotate, and page cursors persist. After deletion the page restarts
to avoid skipping rows as native offset-based pagination shifts. PostgreSQL
session ownership and a filesystem lock prevent overlapping expiry workers.
Native archival uses MLflow's own scheduler and concurrency controls. The expiry
worker never schedules archival.
Curators create immutable objects while expiry holds the audit lock. Provider
access policies must protect published evidence from external removal or
overwrite. A lost database lock connection stops new work.

An intent is committed before each deletion. MLflow may return a partial
count or fail after changing data. The worker checks each exact ID afterward
and records ``row_present``, ``row_absent`` or ``verification_unknown``.
Unfinished intents are reconciled before new work, including in dry-run mode.
Unknown outcomes stay pending. Row absence confirms metadata removal, not an
independent audit of object-store erasure. A remaining row whose archived
payload was removed is skipped until an operator resolves it. Audit write
failure prevents a new deletion, and failure after deletion leaves a durable
intent for recovery.

The expiry worker runs as the ``mlflow-maintenance`` Pebble service. Its
``expiry-owner`` and ``expiry-poll`` log events identify the policy hash.

To stop expiry without changing archival:

.. code-block:: bash

   juju config mlflow-server trace_expiry_config=''

A changed policy stops the previous expiry process before reconciliation.
An in-flight native deletion may already have taken effect. Check its audit
before enabling another policy.
