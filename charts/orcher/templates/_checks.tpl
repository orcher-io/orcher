{{/*
Checks that refuse an install that would not work, each saying which value
to change. Rendered from the ConfigMap, so they run on every install,
upgrade and template.
*/}}
{{- define "orcher.checks" -}}
{{- if not .Values.database.existingSecret -}}
{{- fail "database.existingSecret is required: name the Secret that holds the database URL (the chart installs no database)" -}}
{{- end -}}

{{- $engines := int (include "orcher.maxEngines" .) -}}
{{- $shards := int .Values.database.shardCount -}}
{{- /* Work pool, up to 9 listener connections, one per shard database. */ -}}
{{- $perEngine := add .Values.engine.pool.maxConnections 9 $shards -}}
{{- $peak := mul $engines $perEngine -}}
{{- $room := sub .Values.postgres.maxConnections .Values.postgres.reservedConnections -}}
{{- if gt $peak $room -}}
{{- fail (printf "the engines could open %d connections to PostgreSQL at peak (%d engines × (pool %d + 9 listeners + %d shard databases)), but postgres.maxConnections %d minus reservedConnections %d leaves %d: lower engine.pool.maxConnections or autoscaling.maxReplicas, or raise max_connections on the database and postgres.maxConnections" $peak $engines (int .Values.engine.pool.maxConnections) $shards (int .Values.postgres.maxConnections) (int .Values.postgres.reservedConnections) $room) -}}
{{- end -}}
{{- if gt (int .Values.engine.pool.minConnections) (int .Values.engine.pool.maxConnections) -}}
{{- fail "engine.pool.minConnections must not be above engine.pool.maxConnections" -}}
{{- end -}}

{{- if ge (int .Values.engine.drainSecs) (int .Values.engine.terminationGracePeriodSeconds) -}}
{{- fail (printf "engine.drainSecs (%d) must be below engine.terminationGracePeriodSeconds (%d), or Kubernetes kills an engine before its open calls finish" (int .Values.engine.drainSecs) (int .Values.engine.terminationGracePeriodSeconds)) -}}
{{- end -}}

{{- if and (eq .Values.auth.mode "none") (not .Values.auth.insecure) -}}
{{- fail "auth.mode none serves every caller unauthenticated: set auth.insecure true as well if that is what you want" -}}
{{- end -}}
{{- if and (has .Values.auth.mode (list "mtls" "api-key-and-mtls")) (not (and .Values.tls.enabled .Values.tls.requireClientCert)) -}}
{{- fail (printf "auth.mode %s needs tls.enabled and tls.requireClientCert" .Values.auth.mode) -}}
{{- end -}}
{{- if and .Values.tls.enabled (not .Values.tls.existingSecret) -}}
{{- fail "tls.enabled needs tls.existingSecret, a Secret with tls.crt, tls.key and ca.crt (engines verify each other against ca.crt)" -}}
{{- end -}}

{{- if and .Values.autoscaling.enabled (lt (int .Values.autoscaling.minReplicas) 1) -}}
{{- fail "autoscaling.minReplicas must be at least 1" -}}
{{- end -}}
{{- if .Values.podDisruptionBudget.enabled -}}
{{- $least := ternary (int .Values.autoscaling.minReplicas) (int .Values.replicaCount) .Values.autoscaling.enabled -}}
{{- if ge (int .Values.podDisruptionBudget.minAvailable) $least -}}
{{- fail (printf "podDisruptionBudget.minAvailable (%d) must be below the fewest engines (%d), or no node can ever be drained" (int .Values.podDisruptionBudget.minAvailable) $least) -}}
{{- end -}}
{{- end -}}

{{- /* Shard databases can be added (engine 0.7.23), never removed. */ -}}
{{- $old := lookup "v1" "ConfigMap" .Release.Namespace (include "orcher.fullname" .) -}}
{{- if and $old $old.metadata.annotations -}}
{{- $was := index $old.metadata.annotations "orcher.io/shard-count" | default "0" | int -}}
{{- if lt $shards $was -}}
{{- fail (printf "database.shardCount went from %d to %d: a shard database can be added but never removed, because runs live on it (the engine refuses to start too)" $was $shards) -}}
{{- end -}}
{{- end -}}
{{- end -}}
