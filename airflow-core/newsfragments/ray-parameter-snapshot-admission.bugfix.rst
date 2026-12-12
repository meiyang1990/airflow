Apply telemetry admission limits to parameter snapshot reads as well as writes so concurrent Ray actors cannot exhaust API server database connections.

Ray reporting endpoints reject request bodies larger than 16 MiB before decoding JSON.
The Helm API server liveness probe now uses the database-independent `/livez` endpoint.
