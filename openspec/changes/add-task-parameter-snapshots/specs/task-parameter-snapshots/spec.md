<!-- SPDX-License-Identifier: Apache-2.0 -->

## ADDED Requirements

### Requirement: Runtime-only parameter capture
The system SHALL save json_conf and operator YAML after runtime collection. Triggering a DagRun SHALL NOT create parameter snapshots or change execution inputs for snapshot collection. The producer SHALL use the actual submitted/effective JSON and actually consumed runtime YAML.

#### Scenario: Before runtime capture
- **WHEN** a task has been triggered but has not reported its parameters
- **THEN** the component GET endpoints SHALL return null without reconstructing content from shared configuration

#### Scenario: Runtime capture succeeds
- **WHEN** a task uploads submitted/effective JSON or consumed YAML
- **THEN** the system SHALL sanitize and save that content for the task instance

### Requirement: Instance-bound immutable snapshots
The system SHALL bind a single snapshot to dag_id, run_id, task_id and map_index, independently of try_number. Already saved JSON input and effective values and YAML file content SHALL remain unchanged across retries and clears.

#### Scenario: Retry changes configuration
- **WHEN** a later attempt reports different already-saved JSON values
- **THEN** ingestion SHALL reject the conflict without changing the saved values

#### Scenario: Duplicate YAML from another attempt
- **WHEN** a later attempt uploads a YAML file whose source, path and scope already exist
- **THEN** the API SHALL keep its first saved content and return success without comparing that file's content
- **AND** duplicate pending fragments SHALL skip sanitization, fingerprinting and writes

#### Scenario: Other task instance
- **WHEN** a different task, DagRun or mapped index reports parameters
- **THEN** its snapshot SHALL remain independently isolated

### Requirement: Incomplete components can complete across retries
The system SHALL allow pending or failed components to complete in the same instance record without replacing previously saved values or files.

#### Scenario: YAML completion after failure
- **WHEN** the first attempt saves partial YAML and a later attempt reports missing files and captured status
- **THEN** the same snapshot SHALL contain the original files plus missing files, report captured, and clear the previous collection error
- **AND** GET SHALL expose the completed component instead of an older incomplete attempt

#### Scenario: JSON completion after failure
- **WHEN** submitted JSON was saved and effective JSON was missing in a failed component
- **THEN** a later upload MAY fill effective JSON while preserving submitted JSON
- **AND** different submitted JSON SHALL be rejected

#### Scenario: Submitted value without a presence marker
- **WHEN** a stored component contains submitted JSON without submitted_present
- **THEN** runtime completion SHALL preserve the saved value, including empty objects, empty lists, false, zero and empty strings
- **AND** conflicting submitted input SHALL be rejected even when the new upload also omits the presence marker

#### Scenario: Component-level effective configuration
- **WHEN** either JSON or YAML already has a component-level effective configuration
- **THEN** completion SHALL preserve that value and reject conflicting configuration
- **AND** an omitted effective value SHALL NOT clear stored configuration

#### Scenario: Duplicate YAML files with missing component fields
- **WHEN** an upload repeats existing YAML files and supplies a missing component-level effective configuration
- **THEN** the system SHALL fill that field without replacing the existing files

### Requirement: Separate authorized component reads
The public API SHALL provide separate HTTP GET endpoints for parameters/json_conf and parameters/operator_yaml under the task instance path. Neither endpoint SHALL require or select by try_number.

#### Scenario: Instance read across retries
- **WHEN** an authorized caller reads either component after the task retries
- **THEN** it SHALL receive the same instance-bound parameter component, including any permitted completion

#### Scenario: Missing data or task
- **WHEN** the instance exists without a captured component
- **THEN** the response SHALL be 200 with a null component
- **AND** a nonexistent task instance SHALL return 404

#### Scenario: Unauthorized caller
- **WHEN** a caller lacks task instance read access
- **THEN** the request SHALL be rejected

### Requirement: Lossless legacy upgrade
The system SHALL create instance snapshots from existing attempt records while retaining the original attempt table and its data.

#### Scenario: Incomplete first legacy attempt
- **WHEN** the earliest attempt is pending/failed and later attempts contain completion
- **THEN** migration SHALL merge missing files and completion state without replacing earlier file content
- **AND** all original attempt rows SHALL remain available for preservation and downgrade

#### Scenario: Legacy submitted and component effective fields
- **WHEN** migration combines incomplete attempt records with later captured records
- **THEN** the earliest known submitted value SHALL be preserved independently of its presence marker
- **AND** the earliest known effective value in either component SHALL be preserved while missing fields are filled
- **AND** the original attempt rows SHALL remain unchanged

### Requirement: Ingestion keeps authentication boundaries
The system SHALL preserve deployment fixed-token authentication exclusively on POST ray-dashboard/ingest, without requiring JWT signing material in task Pods. It SHALL still reject stale attempts and wrong task identities.

#### Scenario: Current attempt and compatible versions
- **WHEN** a current producer uses either the previous or new Execution API version
- **THEN** instance snapshot persistence and completion SHALL work with the existing payload

#### Scenario: Stale or unauthorized upload
- **WHEN** credentials are missing or invalid, or the upload targets a stale attempt or another task
- **THEN** ingestion SHALL reject it without changing parameter snapshots or Dashboard/Progress data

### Requirement: Chinese task parameter display
The Task Parameters tab SHALL display instance-bound JSON and YAML using direct Chinese labels without an attempt selector, independently of Ray metrics.

#### Scenario: Retry selection changes elsewhere
- **WHEN** the page query string or task metadata changes try_number
- **THEN** the parameter request and cache identity SHALL remain bound to the task instance

#### Scenario: Read-only formatted content
- **WHEN** stored JSON or YAML is displayed
- **THEN** matching highlighting, line numbers, bounded scrolling and copy controls SHALL remain available
- **AND** invalid JSON text SHALL remain visible without breaking the page
