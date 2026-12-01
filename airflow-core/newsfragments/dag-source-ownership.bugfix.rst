Reject cross-file DAG ID registration conflicts without overwriting existing DAG metadata,
preserving all conflicts reported by the same file and keeping valid sibling DAGs available.
Dispatch tasks using eagerly loaded source paths from their bound DAG version snapshots,
and fail invalid tasks with a durable event log without interrupting other tasks.
Preserve versions referenced by DAG runs or task history when updating serialized DAGs.
Use DAG factories' serialized configuration ID prefixes when rejecting occupied IDs on configuration saves,
display API error details in the UI, and keep import errors visible for rejected files in different bundles
sharing the same relative path. Reparse DAG definitions to provide ID mapping metadata before saving
configuration IDs against older snapshots.
