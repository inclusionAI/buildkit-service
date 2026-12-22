{{/* Resolve the single-container apt-cacher-ng image, compatible with legacy tag and optional digest pinning. */}}
{{- define "buildkit-service.aptImage" -}}
{{- $image := .Values.packageMirror.aptYum.image -}}
{{- $repo := required "aptYum.image.repository required" $image.repository -}}
{{- if $image.digest -}}
  {{- if not (regexMatch "^sha256:[0-9a-f]{64}$" $image.digest) -}}
    {{- fail "aptYum.image.digest must be a sha256 registry manifest digest" -}}
  {{- end -}}
  {{- printf "%s@%s" $repo $image.digest -}}
{{- else -}}
  {{- $tag := required "aptYum.image.tag required" $image.tag -}}
  {{- printf "%s:%s" $repo $tag -}}
{{- end -}}
{{- end -}}

{{/* Validated upstream redirect limit (strict decimal integer in 0..10; default 0). */}}
{{- define "buildkit-service.aptRedirMax" -}}
{{- $e := .Values.packageMirror.aptYum.env | default dict -}}
{{- $raw := 0 -}}
{{- if hasKey $e "redirMax" -}}
  {{- $raw = $e.redirMax -}}
{{- end -}}
{{- if kindIs "bool" $raw -}}
  {{- fail "aptYum.env.redirMax must be a decimal integer between 0 and 10" -}}
{{- end -}}
{{- $rawStr := toString $raw -}}
{{- if not (regexMatch "^([0-9]|10)$" $rawStr) -}}
  {{- fail "aptYum.env.redirMax must be a decimal integer between 0 and 10" -}}
{{- end -}}
{{- int $rawStr -}}
{{- end -}}

{{/* One validated canonical table drives Remap-* rules and generational PVC CacheDir naming. */}}
{{- define "buildkit-service.aptRoutes" -}}
{{- $aptYum := .Values.packageMirror.aptYum -}}
{{- $e := $aptYum.env | default dict -}}
{{- $apt := trimSuffix "/" (required "aptYum.env.aptMirror required" $e.aptMirror) -}}
{{- $routes := dict
  "debian" (dict "origin" (printf "%s/debian" $apt) "aliases" (list "deb.debian.org/debian"))
  "debian-security" (dict "origin" (dig "debianSecurityMirror" "https://deb.debian.org/debian-security" $e) "aliases" (list "security.debian.org/debian-security" "deb.debian.org/debian-security"))
  "ubuntu" (dict "origin" (printf "%s/ubuntu" $apt) "aliases" (list "archive.ubuntu.com/ubuntu" "security.ubuntu.com/ubuntu"))
  "centos" (dict "origin" $e.centosMirror "aliases" (list "mirror.centos.org/centos"))
  "epel" (dict "origin" $e.epelMirror "aliases" (list "download.fedoraproject.org/pub/epel"))
  "fedora" (dict "origin" $e.fedoraMirror "aliases" (list "download.fedoraproject.org/pub/fedora/linux"))
  "alpine" (dict "origin" $e.alpineMirror "aliases" (list "dl-cdn.alpinelinux.org/alpine"))
-}}
{{- $extraRoutes := $aptYum.extraRoutes | default dict -}}
{{- if not (kindIs "map" $extraRoutes) -}}
  {{- fail "aptYum.extraRoutes must be a map of route name to {origin, aliases}" -}}
{{- end -}}
{{- range $name := (keys $extraRoutes | sortAlpha) -}}
  {{- $spec := index $extraRoutes $name -}}
  {{- if or (not (regexMatch "^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$" $name)) (contains ".." $name) -}}
    {{- fail (printf "aptYum.extraRoutes key %q must match ^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$ without '..'" $name) -}}
  {{- end -}}
  {{- if hasKey $routes $name -}}
    {{- fail (printf "aptYum.extraRoutes key %q collides with a built-in route; use env.*Mirror or extraAliases instead" $name) -}}
  {{- end -}}
  {{- if not (kindIs "map" $spec) -}}
    {{- fail (printf "aptYum.extraRoutes.%s must be a map with origin" $name) -}}
  {{- end -}}
  {{- $aliases := $spec.aliases | default list -}}
  {{- if not (kindIs "slice" $aliases) -}}
    {{- fail (printf "aptYum.extraRoutes.%s.aliases must be a list" $name) -}}
  {{- end -}}
  {{- $_ := set $routes $name (dict "origin" (default "" $spec.origin) "aliases" $aliases) -}}
{{- end -}}
{{- $extraAliases := $aptYum.extraAliases | default dict -}}
{{- if not (kindIs "map" $extraAliases) -}}
  {{- fail "aptYum.extraAliases must be a map of route name to alias list" -}}
{{- end -}}
{{- range $name := (keys $extraAliases | sortAlpha) -}}
  {{- $aliases := index $extraAliases $name -}}
  {{- if not (hasKey $routes $name) -}}
    {{- fail (printf "aptYum.extraAliases references unknown route %q" $name) -}}
  {{- end -}}
  {{- if not (kindIs "slice" $aliases) -}}
    {{- fail (printf "aptYum.extraAliases.%s must be a list" $name) -}}
  {{- end -}}
  {{- $repo := index $routes $name -}}
  {{- $_ := set $repo "aliases" (concat ($repo.aliases | default list) $aliases) -}}
{{- end -}}
{{- $seenAliases := dict -}}
{{- range $name := (keys $routes | sortAlpha) -}}
  {{- $repo := index $routes $name -}}
  {{- $url := trimSuffix "/" (required (printf "%s mirror origin required" $name) $repo.origin) -}}
  {{- if or (not (regexMatch "^https?://[A-Za-z0-9.-]+(:[0-9]+)?(/[A-Za-z0-9._~+-]+)*$" $url)) (regexMatch "/\\.{1,2}(/|$)" $url) -}}
    {{- fail (printf "%s origin must be one fixed HTTP(S) repository URL" $name) -}}
  {{- end -}}
  {{- $urlAuthority := (splitn "/" 2 (regexReplaceAll "^https?://" $url ""))._0 -}}
  {{- if contains ":" $urlAuthority -}}
    {{- $portStr := (splitn ":" 2 $urlAuthority)._1 -}}
    {{- if or (not (regexMatch "^[1-9][0-9]{0,4}$" $portStr)) (gt (int $portStr) 65535) -}}
      {{- fail (printf "%s origin port %q must be between 1 and 65535" $name $portStr) -}}
    {{- end -}}
  {{- end -}}
  {{- $_ := set $repo "origin" $url -}}
  {{- $cleanAliases := list -}}
  {{- range $rawAlias := ($repo.aliases | default list) -}}
    {{- $alias := trimSuffix "/" (toString $rawAlias) -}}
    {{- if or (not (regexMatch "^[A-Za-z0-9.-]+(:[0-9]+)?(/[A-Za-z0-9._~+-]+)+$" $alias)) (regexMatch "(^|/)\\.{1,2}(/|$)" $alias) -}}
      {{- fail (printf "%s alias %q must be host[:port]/path with plain path segments" $name $rawAlias) -}}
    {{- end -}}
    {{- $aliasParts := splitn "/" 2 $alias -}}
    {{- $aliasHostPort := lower $aliasParts._0 -}}
    {{- if contains ":" $aliasHostPort -}}
      {{- $portStr := (splitn ":" 2 $aliasHostPort)._1 -}}
      {{- if or (not (regexMatch "^[1-9][0-9]{0,4}$" $portStr)) (gt (int $portStr) 65535) -}}
        {{- fail (printf "%s alias port %q must be between 1 and 65535" $name $portStr) -}}
      {{- end -}}
    {{- end -}}
    {{- $canonHostPort := trimSuffix ":80" $aliasHostPort -}}
    {{- $canonAlias := printf "%s/%s" $canonHostPort $aliasParts._1 -}}
    {{- if hasKey $seenAliases $canonAlias -}}
      {{- $owner := index $seenAliases $canonAlias -}}
      {{- if ne $owner $name -}}
        {{- fail (printf "duplicate alias %q across routes %q and %q" $alias $owner $name) -}}
      {{- end -}}
    {{- else -}}
      {{- $_ := set $seenAliases $canonAlias $name -}}
      {{- $cleanAliases = append $cleanAliases $canonAlias -}}
    {{- end -}}
  {{- end -}}
  {{- $_ := set $repo "aliases" (sortAlpha $cleanAliases) -}}
{{- end -}}
{{- toYaml $routes -}}
{{- end -}}

{{/* Static CacheDir for per-Pod emptyDir; route-hashed CacheDir for shared PVC to avoid cross-generation rolling races. */}}
{{- define "buildkit-service.aptCacheDir" -}}
{{- if .Values.packageMirror.persistence.enabled -}}
/var/cache/apt-cacher-ng/managed-{{ include "buildkit-service.aptRoutes" . | sha256sum }}
{{- else -}}
/var/cache/apt-cacher-ng/managed
{{- end -}}
{{- end -}}
