{{- define "buildkit-service.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "buildkit-service.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- include "buildkit-service.name" . -}}
{{- end -}}
{{- end -}}

{{- define "buildkit-service.buildctlDaemonName" -}}
{{- printf "%s-buildctl-daemon" (include "buildkit-service.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "buildkit-service.buildctlDaemonSecretName" -}}
{{- $name := printf "%s-token" (include "buildkit-service.buildctlDaemonName" .) | trunc 63 | trimSuffix "-" -}}
{{- default $name .Values.buildctlDaemon.auth.existingSecret -}}
{{- end -}}

{{- define "buildkit-service.buildctlDaemonCanaryName" -}}
{{- printf "%s-buildctl-daemon-canary" (include "buildkit-service.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "buildkit-service.namespace" -}}
{{- default .Release.Namespace .Values.namespaceOverride -}}
{{- end -}}

{{- define "buildkit-service.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" -}}
{{- end -}}

{{- define "buildkit-service.selectorLabels" -}}
{{- with .Values.deployment.selectorLabels }}
{{- toYaml . }}
{{- else }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/name: {{ include "buildkit-service.name" . }}
{{- end }}
{{- end -}}

{{- define "buildkit-service.labels" -}}
helm.sh/chart: {{ include "buildkit-service.chart" . }}
app.kubernetes.io/name: {{ include "buildkit-service.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "buildkit-service.registryConfigJson" -}}
{{- $registries := .Values.registries | default list -}}
{{- if eq (len $registries) 0 -}}
{{- fail "Values.registries must contain at least one registry entry" -}}
{{- end -}}
{{- $auths := dict -}}
{{- range $index, $entry := $registries -}}
{{- $host := $entry.authHost | default $entry.host -}}
{{- if not $host -}}
{{- fail (printf "Values.registries[%d].host or authHost is required" $index) -}}
{{- end -}}
{{- with $entry.auth -}}
{{- $_ := set $auths $host (dict "auth" .) -}}
{{- end -}}
{{- end -}}
{{- dict "auths" $auths | toJson -}}
{{- end -}}

{{- define "buildkit-service.registryConfigJsonB64" -}}
{{- include "buildkit-service.registryConfigJson" . | b64enc -}}
{{- end -}}

{{- define "buildkit-service.registryHostRules" -}}
{{- $root := .root -}}
{{- $daemon := .daemon | default dict -}}
{{- $rules := list -}}
{{- if $daemon.registryCheckHostRules -}}
{{- range $host, $targets := $daemon.registryCheckHostRules -}}
{{- if or (not (regexMatch "^[a-zA-Z0-9.:-]+$" $host)) (not (kindIs "slice" $targets)) (not $targets) -}}
{{- fail "registryCheckHostRules requires a list of trusted hosts per registry" -}}
{{- end -}}
{{- range $target := $targets -}}
{{- if or (not (kindIs "string" $target)) (not (regexMatch "^[a-zA-Z0-9.*:-]+$" $target)) -}}
{{- fail "registryCheckHostRules contains an invalid host pattern" -}}
{{- end -}}
{{- end -}}
{{- $rules = append $rules (printf "%s=%s" $host (join "|" $targets)) -}}
{{- end -}}
{{- else -}}
{{- $entries := dict -}}
{{- $order := list -}}
{{- range $root.Values.registries | default list -}}
{{- $host := trimSuffix "." (lower (trim .host)) -}}
{{- if $host -}}
{{- $entry := get $entries $host | default (dict "targets" (list) "seen" (dict)) -}}
{{- if not (hasKey $entries $host) -}}
{{- $_ := set $entries $host $entry -}}
{{- $order = append $order $host -}}
{{- end -}}
{{- $targets := get $entry "targets" -}}
{{- $seen := get $entry "seen" -}}
{{- if not (hasKey $seen $host) -}}
{{- $_ := set $seen $host true -}}
{{- $targets = append $targets $host -}}
{{- end -}}
{{- $remoteWithoutScheme := trimPrefix "http://" (trimPrefix "https://" (.remoteUrl | default "")) -}}
{{- $remoteHost := trimSuffix "." (lower (trim (first (splitList "/" $remoteWithoutScheme)))) -}}
{{- if and $remoteHost (not (hasKey $seen $remoteHost)) -}}
{{- $_ := set $seen $remoteHost true -}}
{{- $targets = append $targets $remoteHost -}}
{{- end -}}
{{- range .tokenHosts | default list -}}
{{- $tokenHost := trimSuffix "." (lower (trim .)) -}}
{{- if and $tokenHost (not (hasKey $seen $tokenHost)) -}}
{{- $_ := set $seen $tokenHost true -}}
{{- $targets = append $targets $tokenHost -}}
{{- end -}}
{{- end -}}
{{- $_ := set $entry "targets" $targets -}}
{{- end -}}
{{- end -}}
{{- range $daemon.acrRoutingTargets | default list -}}
{{- $prefixWithoutScheme := trimPrefix "http://" (trimPrefix "https://" (trim .)) -}}
{{- $host := trimSuffix "." (lower (trim (first (splitList "/" $prefixWithoutScheme)))) -}}
{{- if $host -}}
{{- $entry := get $entries $host | default (dict "targets" (list) "seen" (dict)) -}}
{{- if not (hasKey $entries $host) -}}
{{- $_ := set $entries $host $entry -}}
{{- $order = append $order $host -}}
{{- end -}}
{{- $targets := get $entry "targets" -}}
{{- $seen := get $entry "seen" -}}
{{- if not (hasKey $seen $host) -}}
{{- $_ := set $seen $host true -}}
{{- $targets = append $targets $host -}}
{{- end -}}
{{- range $daemon.registryTokenHosts | default list -}}
{{- $tokenHost := trimSuffix "." (lower (trim .)) -}}
{{- if and $tokenHost (not (hasKey $seen $tokenHost)) -}}
{{- $_ := set $seen $tokenHost true -}}
{{- $targets = append $targets $tokenHost -}}
{{- end -}}
{{- end -}}
{{- $_ := set $entry "targets" $targets -}}
{{- end -}}
{{- end -}}
{{- range $order -}}
{{- $entry := get $entries . -}}
{{- $targets := get $entry "targets" -}}
{{- range $extra := $root.Values.registryCheckExtraHosts }}
{{- if or (not (kindIs "string" $extra)) (not (regexMatch "^[a-zA-Z0-9.*:-]+$" $extra)) }}
{{- fail "registryCheckExtraHosts must contain only host patterns" }}
{{- end }}
{{- $targets = append $targets $extra -}}
{{- end }}
{{- $rules = append $rules (printf "%s=%s" . (join "|" (uniq $targets))) -}}
{{- end -}}
{{- end -}}
{{- join ";" $rules -}}
{{- end -}}

{{- define "buildkit-service.image" -}}
{{- if kindIs "string" .Values.image -}}
{{- required "Values.image is required" .Values.image -}}
{{- else -}}
{{- $imageRepository := required "Values.image.repository is required" .Values.image.repository -}}
{{- $imageTag := required "Values.image.tag is required" .Values.image.tag -}}
{{- printf "%s:%s" $imageRepository $imageTag -}}
{{- end -}}
{{- end -}}

{{- define "buildkit-service.imageHost" -}}
{{- $image := include "buildkit-service.image" . -}}
{{- $first := first (splitList "/" $image) -}}
{{- if or (contains "." $first) (contains ":" $first) (eq $first "localhost") -}}
{{- $first -}}
{{- else -}}
docker.io
{{- end -}}
{{- end -}}

{{- define "buildkit-service.imagePullPolicy" -}}
{{- if kindIs "string" .Values.image -}}
{{- default "IfNotPresent" .Values.imagePullPolicy -}}
{{- else -}}
{{- default "IfNotPresent" .Values.image.pullPolicy -}}
{{- end -}}
{{- end -}}

{{- define "buildkit-service.imagePullSecretName" -}}
{{- if kindIs "map" .Values.imagePullSecrets -}}
{{- .Values.imagePullSecrets.name | default "" -}}
{{- end -}}
{{- end -}}

{{- define "buildkit-service.imagePullSecretsEnabled" -}}
{{- if kindIs "map" .Values.imagePullSecrets -}}
{{- ternary "true" "false" (.Values.imagePullSecrets.create | default false) -}}
{{- else -}}
{{- ternary "true" "false" (gt (len (.Values.imagePullSecrets | default list)) 0) -}}
{{- end -}}
{{- end -}}

{{- define "buildkit-service.renderImagePullSecrets" -}}
{{- if kindIs "slice" .Values.imagePullSecrets -}}
{{- toYaml .Values.imagePullSecrets -}}
{{- else if kindIs "map" .Values.imagePullSecrets -}}
{{- $secretName := include "buildkit-service.imagePullSecretName" . -}}
{{- if $secretName -}}
- name: {{ $secretName }}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.name" -}}
{{- default "package-mirror" .Values.packageMirror.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.fullname" -}}
{{- if .Values.packageMirror.fullnameOverride -}}
{{- .Values.packageMirror.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- include "buildkit-service.packageMirror.name" . -}}
{{- end -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.namespace" -}}
{{- default .Release.Namespace .Values.packageMirror.namespaceOverride -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.selectorLabels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/name: {{ include "buildkit-service.packageMirror.name" . }}
{{- end -}}

{{- define "buildkit-service.packageMirror.registrySelectorLabels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/name: {{ include "buildkit-service.packageMirror.name" . }}-registry
{{- end -}}

{{- define "buildkit-service.packageMirror.gitFullname" -}}
{{- printf "%s-git" (include "buildkit-service.packageMirror.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.gitSelectorLabels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/name: {{ include "buildkit-service.packageMirror.name" . }}-git
{{- end -}}

{{- define "buildkit-service.packageMirror.gitShardSelectorLabels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/name: {{ include "buildkit-service.packageMirror.name" . }}-git-shard
{{- end -}}

{{- define "buildkit-service.packageMirror.gitRouterSelectorLabels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/name: {{ include "buildkit-service.packageMirror.name" . }}-git-router
{{- end -}}

{{- define "buildkit-service.packageMirror.mavenFullname" -}}
{{- printf "%s-maven" (include "buildkit-service.packageMirror.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.mavenSelectorLabels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/name: {{ include "buildkit-service.packageMirror.name" . }}-maven
{{- end -}}

{{- define "buildkit-service.packageMirror.labels" -}}
helm.sh/chart: {{ include "buildkit-service.packageMirror.chart" . }}
app.kubernetes.io/name: {{ include "buildkit-service.packageMirror.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "buildkit-service.packageMirror.pip.extraIndexUrls" -}}
{{- join "," (.Values.packageMirror.pip.env.extraIndexUrls | default list) -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.pip.extraIndexTtls" -}}
{{- $ttls := list -}}
{{- range .Values.packageMirror.pip.env.extraIndexTtls | default list -}}
{{- $ttls = append $ttls (toString .) -}}
{{- end -}}
{{- join "," $ttls -}}
{{- end -}}

{{- define "buildkit-service.packageMirror.cacheVolumeName" -}}
cache
{{- end -}}

{{- define "buildkit-service.packageMirror.pipCacheVolumeName" -}}
cache-pip
{{- end -}}

{{- define "buildkit-service.packageMirror.npmCacheVolumeName" -}}
cache-npm
{{- end -}}

{{- define "buildkit-service.packageMirror.aptYumCacheVolumeName" -}}
cache-apt-yum
{{- end -}}

{{- define "buildkit-service.packageMirror.gitCacheVolumeName" -}}
cache-git
{{- end -}}

{{- define "buildkit-service.packageMirror.registryCacheVolumeName" -}}
cache-registry
{{- end -}}

{{- define "buildkit-service.packageMirror.mavenCacheVolumeName" -}}
cache-maven
{{- end -}}

{{- define "buildkit-service.packageMirror.mavenConfigVolumeName" -}}
maven-config
{{- end -}}

{{- define "buildkit-service.packageMirror.configVolumeName" -}}
config
{{- end -}}

{{- define "buildkit-service.packageMirror.selectedRegistryMirrors" -}}
{{- $imageHost := include "buildkit-service.imageHost" . -}}
{{- $selected := list -}}
{{- range $index, $entry := .Values.registries | default list -}}
{{- $mirror := $entry.mirror | default dict -}}
{{- $mirrorEnabled := true -}}
{{- if hasKey $mirror "enabled" -}}
{{- $mirrorEnabled = $mirror.enabled -}}
{{- end -}}
{{- if $mirrorEnabled -}}
{{- $remoteWithoutScheme := trimPrefix "http://" (trimPrefix "https://" (.remoteUrl | default "")) -}}
{{- $remoteHost := first (splitList "/" $remoteWithoutScheme) -}}
{{- if or ($mirror.always | default false) (eq $remoteHost $imageHost) -}}
{{- if not $entry.name -}}
{{- fail (printf "Values.registries[%d].name is required" $index) -}}
{{- end -}}
{{- if not $entry.host -}}
{{- fail (printf "Values.registries[%d].host is required" $index) -}}
{{- end -}}
{{- if not $entry.remoteUrl -}}
{{- fail (printf "Values.registries[%d].remoteUrl is required" $index) -}}
{{- end -}}
{{- $serviceName := $mirror.serviceName | default (printf "registry-%s" $entry.name) -}}
{{- $portName := $mirror.portName | default $.Values.packageMirror.registry.portName -}}
{{- $port := $mirror.port | default $.Values.packageMirror.registry.port -}}
{{- $debugPortName := $mirror.debugPortName | default $.Values.packageMirror.registry.debugPortName -}}
{{- $debugPort := $mirror.debugPort | default $.Values.packageMirror.registry.debugPort -}}
{{- $proxyUsername := "" -}}
{{- $proxyPassword := "" -}}
{{- with $entry.auth -}}
{{- $decoded := b64dec . -}}
{{- $parts := splitList ":" $decoded -}}
{{- if ge (len $parts) 2 -}}
{{- $proxyUsername = first $parts -}}
{{- $proxyPassword = join ":" (rest $parts) -}}
{{- end -}}
{{- end -}}
{{- $resources := $mirror.resources | default dict -}}
{{- $image := $mirror.image | default dict -}}
{{- $imagePullSecrets := $mirror.imagePullSecrets | default list -}}
{{- $configSecretName := $mirror.configSecretName | default "" -}}
{{- $shareWith := $mirror.shareWith | default "" -}}
{{- $cacheNamespace := $mirror.cacheNamespace | default (printf "proxycache/%s" $entry.name) -}}
{{- $lru := mergeOverwrite (deepCopy ($.Values.packageMirror.registry.lru | default dict)) ($mirror.lru | default dict) -}}
{{- $autoExpand := $mirror.autoExpand | default dict -}}
{{- $autoscaling := $mirror.autoscaling | default dict -}}
{{- $replicaCount := $mirror.replicaCount | default 0 -}}
{{- $affinity := $mirror.affinity | default dict -}}
{{- $tolerations := $mirror.tolerations | default list -}}
{{- $selected = append $selected (dict "name" $entry.name "host" $entry.host "remoteUrl" $entry.remoteUrl "serviceName" $serviceName "portName" $portName "port" $port "debugPortName" $debugPortName "debugPort" $debugPort "enabled" true "proxyUsername" $proxyUsername "proxyPassword" $proxyPassword "resources" $resources "image" $image "imagePullSecrets" $imagePullSecrets "configSecretName" $configSecretName "shareWith" $shareWith "cacheNamespace" $cacheNamespace "lru" $lru "autoExpand" $autoExpand "autoscaling" $autoscaling "replicaCount" $replicaCount "affinity" $affinity "tolerations" $tolerations) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toYaml $selected -}}
{{- end -}}

{{- define "buildkit-service.workerNames" -}}
{{- $names := list (include "buildkit-service.fullname" .) }}
{{- range .Values.additionalWorkerPools }}
{{- $name := required "additional worker name required" .name }}
{{- if or (has $name $names) (not .selectorLabels) (not .nodeSelector) (not (hasKey . "replicas")) }}{{ fail "invalid additional worker pool" }}{{ end }}
{{- $names = append $names $name }}
{{- end }}
{{- join "," $names }}
{{- end }}

{{- define "buildkit-service.workerAddress" -}}
{{- printf "tcp://%s.%s.svc:%v" (include "buildkit-service.fullname" .) (include "buildkit-service.namespace" .) .Values.service.port -}}
{{- end -}}

{{- define "buildkit-service.validateModes" -}}
{{- $default := default "default_mode" .defaultMode -}}
{{- if not (regexMatch "^[a-zA-Z0-9_-]+$" $default) }}{{ fail "invalid defaultMode" }}{{ end -}}
{{- if and .modes (not (hasKey .modes $default)) -}}
{{- fail (printf "defaultMode %q must be a key in modes" $default) -}}
{{- end -}}
{{- $sum := 0 -}}
{{- range $name, $mode := .modes -}}
{{- if not (kindIs "map" $mode) }}{{ fail "each mode must be a map" }}{{ end -}}
{{- if omit $mode "concurrency" "schedulingPolicy" "routingEnabled" }}{{ fail (printf "unknown setting for mode %s" $name) }}{{ end -}}
{{- if not (regexMatch "^[a-zA-Z0-9_-]+$" $name) }}{{ fail "invalid mode name" }}{{ end -}}
{{- if not (regexMatch "^[1-9][0-9]*$" (toJson $mode.concurrency)) }}{{ fail (printf "mode %s requires positive integer concurrency" $name) }}{{ end -}}
{{- $sum = add $sum $mode.concurrency -}}
{{- if and (hasKey $mode "routingEnabled") (not (kindIs "bool" $mode.routingEnabled)) }}{{ fail "routingEnabled must be boolean" }}{{ end -}}
{{- if and $mode.routingEnabled (not $.acrRoutingTargets) }}{{ fail (printf "acrRoutingTargets is required for mode %s" $name) }}{{ end -}}
{{- if not (has (default "context" $mode.schedulingPolicy) (list "context" "base_image")) -}}
{{- fail (printf "invalid schedulingPolicy for mode %s" $name) -}}
{{- end -}}
{{- end -}}
{{- $limit := int64 (default .maxConcurrency .poolConcurrency) -}}
{{- if lt $limit 0 }}{{ fail "max concurrency must be nonnegative" }}{{ end -}}
{{- if and (gt $limit 0) (gt (int64 $sum) $limit) }}{{ fail "sum of mode concurrency exceeds max concurrency" }}{{ end -}}
{{- with .acrRoutingTargets -}}
{{- if or (not (kindIs "slice" .)) (lt (len .) 2) (gt (len .) 32) }}{{ fail "acrRoutingTargets requires 2 to 32 registry prefixes" }}{{ end -}}
{{- $seen := dict -}}
{{- range . -}}
{{- if not (kindIs "string" .) }}{{ fail "routing targets must be strings" }}{{ end -}}
{{- $prefix := trimAll "/" (trim .) -}}
{{- $host := first (splitList "/" $prefix) -}}
{{- $qualified := or (eq $host "localhost") (contains "." $host) (contains ":" $host) -}}
{{- $address := "^([a-zA-Z0-9-]+([.][a-zA-Z0-9-]+)*|[[][a-fA-F0-9:]+[]])(:[0-9]+)?$" -}}
{{- if or (hasPrefix "/" (trim .)) (not $qualified) (not (regexMatch $address $host)) }}{{ fail "invalid registry routing prefix" }}{{ end -}}
{{- range rest (splitList "/" $prefix) -}}
{{- if not (regexMatch "^[a-z0-9]+(([._]|__|-+)[a-z0-9]+)*$" .) }}{{ fail "invalid registry routing path" }}{{ end -}}
{{- end -}}
{{- if hasKey $seen $prefix }}{{ fail "duplicate registry routing prefix" }}{{ end -}}
{{- $_ := set $seen $prefix true -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "buildkit-service.validateRouteRepositories" -}}
{{- $repos := splitList "," .executor.publishRepositories -}}
{{- $targets := .acrRoutingTargets -}}
{{- /* A logical path can already contain the first target's prefix or have it prepended. */ -}}
{{- $first := trimAll "/" (trim (first $targets)) -}}
{{- $covered := false -}}
{{- range $repo := $repos -}}
{{- if or (eq $repo $first) (hasPrefix (printf "%s/" $first) $repo) -}}
{{- range $path := list (join "/" (rest (splitList "/" $repo))) (trimPrefix (printf "%s/" $first) $repo) -}}
{{- $matches := true -}}
{{- range $raw := $targets -}}
{{- $prefix := trimAll "/" (trim $raw) -}}
{{- $parts := splitList "/" $prefix -}}
{{- $base := join "/" (rest $parts) -}}
{{- $dest := printf "%s/%s" $prefix $path -}}
{{- if or (eq $path $base) (hasPrefix (printf "%s/" $base) $path) }}{{ $dest = printf "%s/%s" (first $parts) $path }}{{ end -}}
{{- if not (has $dest $repos) }}{{ $matches = false }}{{ end -}}
{{- end -}}
{{- if $matches }}{{ $covered = true }}{{ end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $covered }}{{ fail "publishRepositories must cover every routing target for at least one common image path" }}{{ end -}}
{{- end -}}

{{- define "buildkit-service.workerImage" -}}
{{- default (include "buildkit-service.image" .) .Values.workerImage -}}
{{- end -}}

{{- define "buildkit-service.defaultImageTypeEnv" -}}
{{- with .Values.defaultImageType -}}
{{- if not (has . (list "oci" "nydus" "both")) }}{{ fail "invalid defaultImageType" }}{{ end -}}
- name: BUILDCTL_DAEMON_DEFAULT_IMAGE_TYPE
  value: {{ . | quote }}
{{- end -}}
{{- end -}}
