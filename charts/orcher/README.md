# Orcher Helm chart

Installs the Orcher engine as one cluster of engines on Kubernetes, on a
PostgreSQL database you run yourself (a managed service, or an operator such
as CloudNativePG). The chart installs no database.

What it installs:

- the engines (a Deployment, three at least), each named by its pod and
  reached at its pod IP, so the cluster settings cannot be left out;
- a migration Job that applies the schema before new engines start;
- the API Service (gRPC and HTTP), a headless Service, and a separate
  metrics Service;
- a network policy, on by default;
- an autoscaler, a disruption budget and a service account with no
  Kubernetes API access;
- optionally a Prometheus Operator ServiceMonitor.

The dashboard is served by the engine itself on the HTTP port, beside the REST
API and under the same API keys (`ui.enabled`, on by default).

## Install

Create a Secret with the database URL:

```bash
kubectl create namespace orcher
kubectl -n orcher create secret generic orcher-db \
  --from-literal=database-url='postgresql://orcher:PASSWORD@db.example.internal:5432/orcher'
```

The first migration creates the `pg_stat_statements` extension if it is not
there, which plain PostgreSQL allows only a superuser. To run the migration
as an ordinary database owner, create the extension once yourself first, as
a superuser: `CREATE EXTENSION IF NOT EXISTS pg_stat_statements;`. The
migration then finds it and goes on. Managed databases usually let their
admin role create it (`rds_superuser` on Amazon RDS, `cloudsqlsuperuser` on
Cloud SQL).

Then install, naming the Secret and who may call the engines:

```bash
helm install orcher ./charts/orcher -n orcher \
  --set database.existingSecret=orcher-db \
  --set 'networkPolicy.callers[0].namespaceSelector.matchLabels.kubernetes\.io/metadata\.name=my-workers'
```

The install notes print the command that issues the first API key.

## Checks

An install is refused, with a message that names the value to change, when:

- **Connections.** The engines could open more connections than PostgreSQL
  allows at peak. Each engine opens `engine.pool.maxConnections`, up to 9
  for change listeners, and one per shard database. With the autoscaler's
  maximum of engines, that has to fit in `postgres.maxConnections` minus
  `postgres.reservedConnections`. Set `postgres.maxConnections` to the
  database's `max_connections`. That limit is for the whole PostgreSQL
  server, shared by everything on it: with two releases, or other apps, on
  one server, give each a share in `postgres.maxConnections`, or the
  migration Job can fail with "too many clients". The defaults fill PostgreSQL's default of
  100 exactly (6 engines × 15), so adding a shard database is refused until
  you lower `engine.pool.maxConnections` or `autoscaling.maxReplicas`, or
  raise `max_connections`.
- **Drain time.** `engine.drainSecs` is not below
  `engine.terminationGracePeriodSeconds`.
- **Authentication.** `auth.mode` is `none` without `auth.insecure`, or an
  mTLS mode is set without TLS and client certificates.
- **TLS.** TLS is on without a Secret.
- **Disruption budget.** It would never let a node drain.
- **Shard databases.** `database.shardCount` is lower than in the release
  installed. A shard database can be added, but never removed. This check
  reads the installed release from the cluster, so it runs only under
  `helm install` and `helm upgrade`, not where the chart is rendered with
  `helm template` (Argo CD, or a `--dry-run` without a cluster); there the
  engines still refuse to start with a database removed. Flux's Helm
  controller installs and upgrades as Helm does, so the check runs there.
- **Values.** A value does not match `values.schema.json`, for example a log
  format the engine does not take.

## Upgrades

The migration runs as a pre-upgrade hook. Then engines are replaced one at a
time, and none are added, which is safe because a migration only adds to the
schema: old engines keep working on it. When a release's UPGRADING note says
to stop every old engine first, upgrade with `--set upgrade.recreate=true`.

To go back a version, prefer `helm upgrade` with the old image tag and
values over `helm rollback`. A rollback restores the engine count written in
the old revision, so with the autoscaler it can drop engines for a few
seconds, or longer under load, until the autoscaler adds them again. An
upgrade keeps the current count.

For Argo CD, Flux or Terraform, set `migrations.useHelmHooks=false`. The Job
is then an ordinary resource whose name changes with the engine version and
the Job's settings, so a changed Job is a new Job, and engines that
start before it finishes refuse the old schema and are restarted until it is
there.

## Shard databases

Put a comma-separated list of the shard database URLs in the same Secret,
under `shard-database-urls`, and set `database.shardCount` to the number of
URLs. To add one, run the migration on it, append it to the list, raise the
count, and upgrade. Never remove one or change the order.

## TLS and secrets

`tls.enabled` covers the gRPC port, which workers, clients and the engines
themselves use. The HTTP port (the REST API and the dashboard) is plain text:
end TLS for it at your ingress, and don't expose the engines' Service with
`service.type: LoadBalancer`. In the mTLS modes (`auth.mode: mtls` or
`api-key-and-mtls`) the engine serves no REST API.

`engine.extraConfig` goes into a ConfigMap, which anyone who can read the
namespace's ConfigMaps can see. Put no passwords or keys there; pass them
with `engine.extraEnv` from a Secret (`valueFrom.secretKeyRef`).

## The dashboard

The dashboard is served by the engines on the HTTP port, beside the REST API,
under the same API keys. Set `ui.enabled=false` to turn it off. The chart has
no Ingress: point yours at the `http` port of the engines' Service, at the
host root (not a sub-path). Live logs stream as server-sent events, so turn
off response buffering and allow long reads. With ingress-nginx:

```yaml
nginx.ingress.kubernetes.io/proxy-buffering: "off"
nginx.ingress.kubernetes.io/proxy-read-timeout: "3600"
```

Add the ingress controller's namespace to `networkPolicy.callers`.

## Values

Every value is described in `values.yaml`. The chart is 0.x until engine 1.0.
Until then a value may still be renamed in a minor version, and the chart's
notes in UPGRADING say so.
