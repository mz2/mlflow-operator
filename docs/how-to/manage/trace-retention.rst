Trace archival and retention previews
=====================================

The charm can run native trace archival and read-only expiry previews in the
MLflow container. Both are disabled by default. Maintenance requires the tested
MLflow 3.15.1 workload and PostgreSQL. One database session lock selects a
maintenance process across replicas and remains held between polls.

Archival
--------

Write an archival configuration in ``archival.yaml``:

.. code-block:: yaml

   trace_archival:
     enabled: true
     location: s3://mlflow/trace-archive
     retention: 30d
     interval_seconds: 300
     max_traces_per_pass: 100

Choose a location accessible with the related S3 credentials, then configure it:

.. code-block:: bash

   juju config mlflow-server trace_archival_config=@archival.yaml

The native workspace and experiment overrides apply. Archived traces remain
readable, while span-content searches and additional span writes are unavailable.
The general GenAI job executor remains disabled. The maintenance service invokes
native archival separately.

Expiry previews
---------------

Write ``preview.json`` with explicit workspace and experiment scope:

.. code-block:: json

   {
     "interval_seconds": 3600,
     "batch_size": 100,
     "workspaces": {
       "team": {
         "experiments": ["123"],
         "trace_days": 180,
         "run_days": 180,
         "recovery_days": 30
       }
     }
   }

Replace the workspace and experiment ID, then configure the preview:

.. code-block:: bash

   juju config mlflow-server retention_preview=@preview.json

The periods above are examples. Omit a trace or run age to exclude that object
kind. Previews never delete data. They use completion time for trace and run age,
and deletion time for the recovery period. The ``retention.keep`` tag protects
an object regardless of its value. An experiment with that tag is excluded.
Registered and logged model references also protect a run in the preview.

The ``mlflow-maintenance`` service writes ``retention-preview`` JSON events to
its workload log. The events include sampled IDs, protection status, scope errors
and a configuration hash. They contain no trace content. ``incomplete`` marks a
sample limited by the batch bound. Samples do not report a total eligible count.

``archival-poll`` reports the native scheduler's archived count. Native MLflow logs
individual workspace failures and retries later. Its returned count is not a
confirmation that every workspace succeeded.

Clear both settings to stop maintenance:

.. code-block:: bash

   juju config mlflow-server trace_archival_config='' retention_preview=''

Permanent deletion
------------------

Automatic deletion is unavailable. Native run garbage collection can race with
restoration and new protection or model references. Run soft deletion already
removes linked assessments, which restoring the run does not recover. A reliable
cleanup operation needs atomic eligibility and retryable artifact removal before
the charm can schedule it.

Keep curated evidence as independent redacted snapshots in experiments excluded
from routine retention scope. Source links alone do not preserve evidence.
Backups and object-store versions require their own expiration policies.
