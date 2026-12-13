# Cron Controller for Docker Swarm

The controller runs scheduled tasks by updating an existing Swarm service once per eligible occurrence. Give the service the `org.swarm-deploy.cron.schedule` service label, use replicated mode with zero or one desired replica, set the restart condition to `none`, and use an update failure action other than `rollback`. A successful launch leaves the desired replica count at one. Swarm retains the terminal task, which the controller checks before the next launch.

Schedules use five fields with an optional `CRON_TZ=Area/Location` prefix. A schedule without a prefix uses the configured timezone, the `TZ` environment variable, or UTC in that order. Invalid schedules remain in the job inventory with their validation code.

## Run locally

Build with Go 1.27.5. Copy [example/config.yaml](example/config.yaml), set the database path to a writable persistent directory, and point Docker at a Swarm manager. An empty Docker host uses the Docker SDK's environment configuration.

```sh
go build -o bin/cron-controller ./cmd/cron-controller
bin/cron-controller -config ./config.yaml
```

The HTTP health server exposes `GET /healthz` and `GET /readyz`. Readiness requires a process lock, SQLite migrations, a verified Swarm binding, full discovery, and recovery of saved runs and schedules. The lock and the SQLite database should stay together on the same persistent filesystem. A database is bound to the first Swarm that opens it successfully.

A run holds one slot per job. Ambiguous updates hold the slot while the controller checks the service version and task state. The gRPC API exposes manual starts, launch previews, reruns, and operator resolution through the same scheduler admission checks.

`make gen` regenerates the protobuf Go code and Docker mock. `make check` runs lint and race-enabled tests. `make e2e` exercises scheduled dispatch, a lost Docker response, and recovery against a reopened SQLite database with the mocked Swarm client.

## Artifact collection and API

Set `org.swarm-deploy.cron.artifacts.mapping` on a service to a flat YAML map from log keys to output field names, such as `{database: database, bytes: size}`. The optional `org.swarm-deploy.cron.artifacts.match` map filters the original keys, such as `{success: true}`. JSON log lines preserve scalar types. Text-handler values are strings, so the equivalent text-handler filter is `{success: "true"}`. Dots in field names are literal. A service label takes precedence over image labels, and `mapping: "{}"` disables collection for the service.

When a service supplies neither label, the collector looks up the saved image digest over HTTPS. Public OCI registries (`docker.io`, `ghcr.io`, etc.) work without configuration while private and link-local addresses remain blocked by default. Use `registries` only for private registries, custom CAs, `allowedCIDRs`, or credentials. For an image index, selection requires a unique match for the observed worker OS and architecture. The optional credential file supports inline Docker `auths` entries scoped to the exact endpoint host and port. Missing files allow anonymous access. Invalid or unreadable files make that registry unavailable. Collection has independent status and retry budgets and does not change run outcomes. Artifact records contain only the mapped fields, and projections with recognizable credentials or signed URLs are skipped.

Set `grpc.listen` to enable the gRPC API. Leave `grpc.tls` unset for plaintext gRPC on a trusted internal network, or set the certificate, key, client CA, and required client DNS SAN under `grpc.tls` to enforce mutual TLS. Its protobuf contract lives in [api/proto/croncontroller/v1/cron_controller.proto](api/proto/croncontroller/v1/cron_controller.proto). Run queries support typed artifact filters, and operator requests require an idempotency key and the service observation from a preview.

The health listener also serves `GET /metrics`. The JSON health response reports Docker reachability, SQLite writability, controller readiness, and the last successful reconcile. [monitoring/prometheus-rules.yaml](monitoring/prometheus-rules.yaml) defines the warning alert for a job blocked for five minutes.
