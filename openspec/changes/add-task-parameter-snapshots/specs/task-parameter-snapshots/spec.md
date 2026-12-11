<!-- SPDX-License-Identifier: Apache-2.0 -->

## ADDED Requirements

### Requirement: Task parameter tab at task detail level
The task instance page SHALL provide a read-only Task Parameters tab at the same navigation level as Ray Dashboard, independently of Ray Dashboard data availability. It SHALL display separate DAG JSON and operator YAML sections for the selected attempt.

#### Scenario: Parameters exist without Ray metrics
- **WHEN** an authorized user opens a task attempt with a JSON snapshot but no Ray Dashboard metrics
- **THEN** the Task Parameters tab SHALL remain available and display the JSON snapshot and the YAML collection state

#### Scenario: Task has no snapshot
- **WHEN** a selected historical attempt has no captured parameters
- **THEN** the tab SHALL show an explicit no-snapshot state without substituting current configuration

#### Scenario: Format-aware read-only parameter display
- **WHEN** a user views stored JSON or YAML parameters
- **THEN** the tab SHALL format JSON objects and valid JSON strings with indentation and render YAML source and effective operator configuration as YAML
- **AND** both formats SHALL use matching syntax highlighting, line numbers, the current light/dark theme, bounded scrolling and copyable text without modifying the stored snapshot
- **AND** invalid JSON input SHALL remain visible without causing the page to fail

### Requirement: Runtime DAG JSON capture
The producer SHALL capture the selected run's submitted `json_conf` with presence information and its effective JSON configuration after existing runtime defaulting, reloading, workflow resolution and overrides. The system SHALL persist the snapshot for that task attempt before or as the workload is submitted and SHALL NOT read a mutable shared trigger configuration to reconstruct history.

#### Scenario: Shared configuration changes later
- **WHEN** shared trigger configuration or DAG defaults change after a task captures its JSON
- **THEN** the historical tab SHALL continue to show that attempt's captured submitted and effective JSON

#### Scenario: Empty or absent configuration
- **WHEN** a run omits `json_conf` or explicitly supplies an empty object
- **THEN** the snapshot SHALL distinguish those inputs and show the effective runtime configuration separately

#### Scenario: JSON parsing and workflow resolution
- **WHEN** supported string or wrapped JSON is resolved with workflow values and existing overrides
- **THEN** submitted input and the resulting effective JSON SHALL remain distinguishable without changing existing precedence

#### Scenario: Numeric-looking command-line strings
- **WHEN** final submission arguments include a timestamp or numeric identifier alongside explicit JSON options
- **THEN** only explicit JSON options SHALL be decoded and the other argument values SHALL retain their original strings

### Requirement: Actual operator YAML capture
The producer SHALL capture the YAML files actually consumed from the runtime `algo_operators` configuration package, including referenced configurations used by that execution. Each entry SHALL include source identity, path, capture time, sanitized source YAML, effective configuration after existing overrides and a content fingerprint. It SHALL reuse the execution's loaded content rather than independently reread files for display.

#### Scenario: Runtime package differs from Airflow checkout
- **WHEN** a task's Ray driver loads a YAML version different from the Airflow worker's local checkout
- **THEN** the persisted YAML SHALL reflect the driver's loaded version

#### Scenario: JSON overrides operator parameters
- **WHEN** `operator_params` or existing stage overrides change values from a YAML document
- **THEN** the tab SHALL distinguish the source YAML from the effective configuration consumed by execution

#### Scenario: Multiple configuration files
- **WHEN** a staged or chained workload loads multiple YAML configurations
- **THEN** the snapshot SHALL identify each consumed configuration and its entry/reference order without collecting unrelated files

#### Scenario: Actor fails after loading configuration
- **WHEN** an Actor loads and overrides YAML and subsequently fails before returning a result
- **THEN** YAML persistence SHALL already have been attempted before business execution and successfully persisted files SHALL remain readable for that attempt

#### Scenario: Multiple Actors consume identical YAML
- **WHEN** multiple Actors in one attempt directly upload YAML with the same source, path and scope
- **THEN** the API SHALL persist the first successful upload and return success for subsequent Actor uploads without comparing content or fingerprints
- **AND** duplicate processing SHALL skip sanitization, fingerprint computation, timestamp changes and database writes
- **AND** the producer SHALL NOT create a dedicated upload Actor

#### Scenario: Upload caller disappears or is rebuilt
- **WHEN** a business Actor exits or is rebuilt
- **THEN** successfully saved YAML SHALL remain in the database and subsequent Actors SHALL upload directly and receive success when the file already exists
- **AND** failed or rolled-back first writes SHALL remain retryable without a false success marker
- **AND** different stage scopes and task attempts SHALL retain separate capture identities

### Requirement: Immutable snapshots scoped to task attempts
The system SHALL bind both components to `dag_id`, `run_id`, `task_id`, `map_index` and `try_number`. Successfully captured components SHALL be immutable. Identical retries of an upload SHALL be idempotent, differing captured JSON content SHALL be rejected, existing YAML file identities SHALL retain the first saved content without content comparison, and an uncaptured component SHALL be allowed to complete independently.

#### Scenario: Retry and mapped task isolation
- **WHEN** a task retries, is cleared and rerun, or another mapped task captures parameters
- **THEN** its new attempt or mapping SHALL have a distinct snapshot without overwriting earlier content

#### Scenario: Duplicate and conflicting writes
- **WHEN** concurrent uploads target the same component of the same attempt
- **THEN** the system SHALL serialize the writes and preserve the first saved content
- **AND** conflicting captured JSON content SHALL be rejected while repeated Actor YAML file identities SHALL return success without content comparison

#### Scenario: YAML arrives after JSON
- **WHEN** JSON was already captured and the same attempt later captures its operator YAML
- **THEN** the YAML component SHALL be added without modifying the captured JSON

#### Scenario: Independently delivered YAML fragments
- **WHEN** multiple Actors upload different consumed files for one pending attempt
- **THEN** the system SHALL merge their immutable files and enforce the total file and byte limits after merging
- **AND** a later terminal status SHALL preserve those files and late duplicate pending fragments SHALL NOT revert a terminal state

### Requirement: Snapshot ingestion preserves existing authentication boundaries
The system SHALL accept bounded typed parameter components through the existing POST `/execution/task-instances/{task_instance_id}/ray-dashboard/ingest` contract, preserving deployment fixed-token authentication without a JWT secret. It SHALL validate the current task attempt and preserve compatibility with existing Dashboard and Progress payloads. Fixed-token access SHALL remain restricted to that POST path.

#### Scenario: Fixed token without signing secret
- **WHEN** a producer uploads valid parameter components with the deployment fixed token and no `api_auth.jwt_secret`
- **THEN** the components SHALL persist for the validated current task attempt

#### Scenario: Invalid credentials or attempt identity
- **WHEN** ingestion credentials are missing or invalid, or the submitted identity targets a different task or stale attempt
- **THEN** the request SHALL be rejected and no parameter component SHALL be persisted

#### Scenario: Existing ingestion remains compatible
- **WHEN** an existing producer sends Dashboard or Progress data without parameter components
- **THEN** existing persistence SHALL continue unchanged and SHALL NOT overwrite parameter snapshots

### Requirement: Authorized historical parameter reads
The system SHALL expose attempt-specific reads using existing task-instance read authorization. Reads SHALL return only stored data and explicit component states. UI cache keys and identity checks SHALL include the complete attempt identity.

#### Scenario: Unauthorized access
- **WHEN** a user without task-instance read access requests a parameter snapshot
- **THEN** the API SHALL deny access without exposing configuration content

#### Scenario: Switching selected attempts
- **WHEN** a user switches task, run, mapped index or attempt while a parameter request is pending
- **THEN** the UI SHALL clear previous content and SHALL NOT render a response for a different selection

#### Scenario: Reading previous attempts
- **WHEN** an authorized user selects an earlier attempt with a persisted snapshot
- **THEN** the API and tab SHALL display that earlier snapshot even if a newer attempt exists

### Requirement: Explicit capture states and bounded sensitive content
The system SHALL distinguish missing, pending, captured, failed and not-applicable component states. It SHALL sanitize sensitive values before persistence and prevent credentials from appearing in responses or error logs. It SHALL enforce documented byte, structure and file-count limits, reject unsafe payloads, and SHALL NOT silently truncate successful snapshots.

#### Scenario: YAML is unavailable or not applicable
- **WHEN** the driver has not loaded YAML, YAML capture fails, or the task does not use operator YAML
- **THEN** the UI SHALL show the corresponding explicit state while keeping captured JSON viewable

#### Scenario: Capture exceeds a limit
- **WHEN** a producer encounters more files or serialized bytes than the configured limits allow
- **THEN** capture SHALL report a bounded failure state without presenting truncated content as a complete snapshot

#### Scenario: Configuration contains credentials
- **WHEN** JSON, YAML or a source URI contains a recognized secret
- **THEN** persistence and display SHALL mask that value and identify sanitized content, including a fingerprint of the sanitized persisted content

#### Scenario: Telemetry upload fails
- **WHEN** snapshot ingestion remains unavailable after bounded retries
- **THEN** the producer SHALL log a sanitized capture error without changing existing workload success semantics and SHALL NOT claim capture succeeded

#### Scenario: Slow ingestion during driver result handling
- **WHEN** a parameter HTTP upload blocks or retries
- **THEN** driver result handling SHALL continue without waiting for snapshot HTTP or additional snapshot RPCs and the final delivery wait SHALL be bounded

#### Scenario: Embedded document depth
- **WHEN** submitted JSON text or source YAML text is accepted within the 30-level document limit
- **THEN** sanitization SHALL use the same document depth and SHALL NOT reject it because of the surrounding snapshot envelope
- **AND** deeper documents SHALL fail request validation

### Requirement: Historical parameter lifecycle
Snapshots SHALL survive task clear/retry and ordinary Ray metric retention, and SHALL be deleted with the owning task history or DagRun through its formal cleanup lifecycle. Existing attempts without trustworthy snapshots SHALL remain explicitly unavailable.

#### Scenario: Metrics are purged
- **WHEN** Ray metric retention removes samples for an otherwise retained task history
- **THEN** the task's parameter snapshot SHALL remain readable

#### Scenario: Run history is deleted
- **WHEN** the owning DagRun or task history is permanently removed through authorized cleanup
- **THEN** its parameter snapshots SHALL be removed without orphaned records

### Requirement: Recovered external executions retain frozen parameter provenance
When a retry adopts an existing RayJob, the producer SHALL capture its frozen submission arguments rather than render current configuration. The system SHALL allow a validated current attempt to associate an earlier YAML snapshot only from the same task identity and SHALL identify the source attempt. Missing or incomplete earlier snapshots SHALL remain explicitly missing or incomplete.

#### Scenario: Retry adopts a previously captured external execution
- **WHEN** a current task attempt adopts a frozen RayJob plan from an earlier attempt with a stored YAML snapshot
- **THEN** the current attempt SHALL show the frozen arguments and earlier execution YAML with source-attempt provenance without modifying the earlier snapshot

#### Scenario: Original execution was not fully captured
- **WHEN** the adopted execution has no trustworthy completed YAML snapshot
- **THEN** the current attempt SHALL show missing or incomplete YAML and SHALL NOT substitute current files
