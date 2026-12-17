{{/* Chart metadata survives Helm upgrades that reuse all previous values. */}}
{{- define "buildkit-service.aptImage" -}}
{{- $image := .Values.packageMirror.aptYum.image -}}
{{- $repo := required "aptYum.image.repository required" $image.repository -}}
{{- $version := required "chart is missing its managed APT image version" (index .Chart.Annotations "buildkit-service/apt-helper-tag") -}}
{{- if $image.digest -}}
  {{- if not (regexMatch "^sha256:[0-9a-f]{64}$" $image.digest) -}}
    {{- fail "aptYum.image.digest must be a sha256 registry manifest digest" -}}
  {{- end -}}
  {{- printf "%s@%s" $repo $image.digest -}}
{{- else -}}
  {{- if and (not $image.managedTag) $image.tag (ne $image.tag "latest") (ne $image.tag $version) -}}
    {{- fail "legacy aptYum.image.tag: publish the rebuilt helper and set image.managedTag or image.digest" -}}
  {{- end -}}
  {{- $tag := default $version $image.managedTag -}}
  {{- if or (eq $tag "latest") (not (regexMatch "^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$" $tag)) -}}
    {{- fail "aptYum.image.managedTag must name a versioned managed helper" -}}
  {{- end -}}
  {{- printf "%s:%s" $repo $tag -}}
{{- end -}}
{{- end -}}

{{/* One table drives admission, cache namespaces and the only upstream routes. */}}
{{- define "buildkit-service.aptRoutes" -}}
{{- $e := .Values.packageMirror.aptYum.env -}}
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
{{- range $name, $repo := $routes -}}
{{- $url := trimSuffix "/" (required (printf "%s mirror origin required" $name) $repo.origin) -}}
{{- if or (not (regexMatch "^https?://[A-Za-z0-9.-]+(:[0-9]+)?(/[A-Za-z0-9._~+-]+)*$" $url)) (regexMatch "/\\.{1,2}(/|$)" $url) -}}
{{- fail (printf "%s origin must be one fixed HTTP(S) repository URL" $name) -}}
{{- end -}}
{{- $_ := set $repo "origin" $url -}}
{{- end -}}
{{- toYaml $routes -}}
{{- end -}}

{{- define "buildkit-service.aptFrontConfig" -}}
worker_processes 2;
pid /tmp/package-mirror-nginx.pid;
error_log stderr;
events { worker_connections 1024; }
http {
    access_log off;
    client_body_temp_path /tmp/client-body;
    proxy_temp_path /tmp/proxy-temp;
    fastcgi_temp_path /tmp/fastcgi-temp;
    uwsgi_temp_path /tmp/uwsgi-temp;
    scgi_temp_path /tmp/scgi-temp;
    # Check the original request before nginx normalizes it or acng sees a cache key.
    # Percent escapes are limited to common characters in distro package versions.
    map $request $package_path {
        default "";
        {{- $tail := "((?:[A-Za-z0-9._~+@:,=/-]|%(?:2[Bb]|3[Aa]|7[Ee]|40))+)" }}
        {{- range $name, $repo := (include "buildkit-service.aptRoutes" . | fromYaml) }}
        "~^(?:GET|HEAD) /{{ $name }}/{{ $tail }} HTTP/1[.][01]$" /{{ $name }}/$1;
        {{- range $alias := $repo.aliases }}
        {{- $parts := splitn "/" 2 $alias }}
        "~^(?:GET|HEAD) http://{{ replace "." "[.]" $parts._0 }}(?::80)?/{{ $parts._1 }}/{{ $tail }} HTTP/1[.][01]$" /{{ $name }}/$1;
        {{- end }}
        {{- end }}
    }
    server {
        listen {{ .Values.packageMirror.aptYum.port }};
        # Exact, read-only health check for kubelet and the metrics sidecar.
        location = /acng-report.html {
            if ($request != "GET /acng-report.html HTTP/1.1") { return 403; }
            proxy_pass http://127.0.0.1:3143/acng-report.html;
        }
        location / {
            if ($package_path = "") { return 403; }
            if ($request_uri ~ "(//|/[.]{1,2}(/|$))") { return 403; }
            # Emit origin-form only, with a fixed Host and no client proxy headers.
            proxy_pass http://127.0.0.1:3143$package_path;
        }
        proxy_pass_request_headers off;
        proxy_pass_request_body off;
        proxy_set_header Content-Length "";
        proxy_set_header Range $http_range;
        proxy_set_header If-Modified-Since $http_if_modified_since;
        proxy_buffering off;
        proxy_ignore_headers X-Accel-Redirect;
        proxy_hide_header Location;
        proxy_hide_header Refresh;
        proxy_intercept_errors on;
        error_page 300 301 302 303 305 307 308 =502 @redirect_denied;
        location @redirect_denied { return 502; }
    }
}
{{- end -}}
