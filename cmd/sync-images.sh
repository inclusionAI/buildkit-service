#!/usr/bin/env bash

set -euo pipefail

SOURCE_PROFILE="${SOURCE_PROFILE:-}"
PAGE_SIZE="${PAGE_SIZE:-100}"

TARGET_REPO_NAME="${TARGET_REPO_NAME:-}"
TARGET_REPO_ID="${TARGET_REPO_ID:-}"
TARGET_REGISTRY_NAMESPACE="${TARGET_REGISTRY_NAMESPACE:-}"
TARGET_PROFILE="${TARGET_PROFILE:-}"

IMAGE_LIST_FILE=""
START_PAGE=1
MAX_PAGES=0
DRY_RUN=false
CHECK_TARGET_EXISTS=""
OVERRIDE=""
RETRY=3
RETRY_SLEEP=3
INTERVAL=0
STATE_FILE=".acr-sync-done-tags"
FAILED_FILE=".acr-sync-failed-tags"

usage() {
  cat <<'EOF'
Usage: ./sync-images.sh [options]

List all tags from an ACR repository, or read image references from a file, then
create repo sync tasks. When --target-profile is provided, existing target tags
are checked and skipped.

Options:
  --image-list-file FILE Read image references from FILE, one image per line.
                         Expected format: <namespace>/<repo-name>:tag.
                         Empty lines and lines starting with # are skipped.
  --dry-run              Print commands without creating sync tasks.
  --start-page N         Start from page N. Default: 1.
  --max-pages N          Stop after N pages. Default: 0, no limit.
  --page-size N          Page size for list-repo-tag. Default: 100.
  --source-profile NAME  aliyun CLI profile used for source repo operations.
  --target-repo-name NAME
                         Target repo name. Default: empty in --image-list-file
                         mode, which means use the source image repo name.
  --target-repo-id ID    Target repo ID used by get-repo-tag existence checks.
                         If omitted, it is discovered from target namespace/repo.
  --target-namespace NS  Target registry namespace prefix, e.g.
                         registry.example.com/namespace. When set, target tag
                         existence is checked with
                         `docker manifest inspect NS/<repo-name>:TAG` and
                         existing tags are recorded into the state file so
                         later runs skip the docker check. Takes precedence
                         over the aliyun get-repo-tag check.
  --target-profile NAME  aliyun CLI profile used for target repo existence checks.
                         If omitted, target checks are disabled and sync tasks
                         are created directly.
  --check-target-exists  Check target tag existence before sync when
                         --target-profile is provided. Default: enabled only
                         when --target-profile is set.
  --no-check-target-exists
                         Create sync tasks without target tag existence checks.
  --state-file FILE      Tags successfully submitted are recorded here.
                         Default: .acr-sync-done-tags.
  --failed-file FILE     Failed tags are appended here. Default: .acr-sync-failed-tags.
  --retry N              Retry every aliyun CLI command up to N times. Default: 3.
  --retry-sleep N        Seconds between retries. Default: 3.
  --interval N           Seconds to sleep after each sync task is submitted. Default: 0.
  --override             Pass --override true when creating sync tasks.
  -h, --help             Show this help.

Required environment variables:
  SOURCE_INSTANCE_ID TARGET_REGION_ID TARGET_INSTANCE_ID TARGET_NAMESPACE TARGET_USER_ID
  SOURCE_REPO_ID and TARGET_REPO_NAME are also required without --image-list-file.

Optional environment variables:
  SOURCE_PROFILE PAGE_SIZE TARGET_REPO_NAME TARGET_REPO_ID
  TARGET_REGISTRY_NAMESPACE TARGET_PROFILE

EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --image-list-file)
      IMAGE_LIST_FILE="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=true
      shift
      ;;
    --start-page)
      START_PAGE="$2"
      shift 2
      ;;
    --max-pages)
      MAX_PAGES="$2"
      shift 2
      ;;
    --page-size)
      PAGE_SIZE="$2"
      shift 2
      ;;
    --source-profile)
      SOURCE_PROFILE="$2"
      shift 2
      ;;
    --target-repo-name)
      TARGET_REPO_NAME="$2"
      shift 2
      ;;
    --target-repo-id)
      TARGET_REPO_ID="$2"
      shift 2
      ;;
    --target-namespace)
      TARGET_REGISTRY_NAMESPACE="$2"
      shift 2
      ;;
    --target-profile)
      TARGET_PROFILE="$2"
      shift 2
      ;;
    --check-target-exists)
      CHECK_TARGET_EXISTS=true
      shift
      ;;
    --no-check-target-exists)
      CHECK_TARGET_EXISTS=false
      shift
      ;;
    --state-file)
      STATE_FILE="$2"
      shift 2
      ;;
    --failed-file)
      FAILED_FILE="$2"
      shift 2
      ;;
    --retry)
      RETRY="$2"
      shift 2
      ;;
    --retry-sleep)
      RETRY_SLEEP="$2"
      shift 2
      ;;
    --interval)
      INTERVAL="$2"
      shift 2
      ;;
    --override)
      OVERRIDE=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

require_command() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "$1 command not found" >&2
    exit 1
  fi
}

validate_positive_int() {
  local name="$1"
  local value="$2"

  if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
    echo "$name must be a positive integer: $value" >&2
    exit 1
  fi
}

validate_non_negative_int() {
  local name="$1"
  local value="$2"

  if [[ ! "$value" =~ ^[0-9]+$ ]]; then
    echo "$name must be a non-negative integer: $value" >&2
    exit 1
  fi
}

quote_command() {
  printf '%q ' "$@"
  printf '\n'
}

# Normalize a line without forking subshells. Strips a trailing CR, surrounding
# whitespace, and one pair of matching quotes. The result is stored in the
# global NORMALIZED_LINE to avoid command substitution in hot loops.
normalize_image_line() {
  local line="$1"

  line="${line%$'\r'}"
  line="${line#"${line%%[![:space:]]*}"}"
  line="${line%"${line##*[![:space:]]}"}"

  if [[ "${#line}" -ge 2 ]]; then
    if [[ "${line:0:1}" == '"' && "${line: -1}" == '"' ]]; then
      line="${line:1:${#line}-2}"
    elif [[ "${line:0:1}" == "'" && "${line: -1}" == "'" ]]; then
      line="${line:1:${#line}-2}"
    fi
  fi

  line="${line#"${line%%[![:space:]]*}"}"
  line="${line%"${line##*[![:space:]]}"}"

  NORMALIZED_LINE="$line"
}

parse_image_ref() {
  local image_ref="$1"
  local repo_path

  PARSED_NAMESPACE=""
  PARSED_REPO_NAME=""
  PARSED_TAG=""

  if [[ "$image_ref" != */*:* ]]; then
    return 1
  fi

  repo_path="${image_ref%:*}"
  PARSED_TAG="${image_ref##*:}"
  PARSED_NAMESPACE="${repo_path%%/*}"
  PARSED_REPO_NAME="${repo_path#*/}"

  if [[ -z "$PARSED_NAMESPACE" || -z "$PARSED_REPO_NAME" || -z "$PARSED_TAG" ]]; then
    return 1
  fi

  if [[ "$PARSED_NAMESPACE" == "$repo_path" ]]; then
    return 1
  fi

  return 0
}

source_aliyun() {
  local aliyun_cmd=(aliyun)

  if [[ -n "$SOURCE_PROFILE" ]]; then
    aliyun_cmd+=(--profile "$SOURCE_PROFILE")
  fi

  aliyun_cmd+=("$@")
  "${aliyun_cmd[@]}"
}

target_aliyun() {
  local aliyun_cmd=(aliyun)

  if [[ -n "$TARGET_PROFILE" ]]; then
    aliyun_cmd+=(--profile "$TARGET_PROFILE")
  fi

  aliyun_cmd+=("$@")
  "${aliyun_cmd[@]}"
}

response_code() {
  local output="$1"

  jq -r '.Code? // empty' <<< "$output" 2>/dev/null || true
}

response_is_success() {
  local output="$1"
  local exit_code="$2"
  local code

  code="$(response_code "$output")"
  case "$code" in
    success|Success|SUCCESS)
      return 0
      ;;
    "")
      [[ "$exit_code" == 0 ]]
      return
      ;;
  esac

  return 1
}

run_aliyun_with_retry() {
  local output_var="$1"
  local action="$2"
  shift 2
  local expected_codes=()
  local expected
  local matched
  local attempt=1
  local command_output
  local command_code
  local command_exit_code

  while [[ $# -gt 0 && "$1" != "--" ]]; do
    expected_codes+=("$1")
    shift
  done

  if [[ $# -eq 0 ]]; then
    echo "internal error: missing command for ${action}" >&2
    exit 1
  fi
  shift

  while true; do
    command_exit_code=0
    command_output="$("$@" 2>&1)" || command_exit_code=$?
    command_code="$(response_code "$command_output")"
    matched=false

    for expected in "${expected_codes[@]}"; do
      if [[ "$expected" == "__SUCCESS__" ]]; then
        if response_is_success "$command_output" "$command_exit_code"; then
          matched=true
          break
        fi
      elif [[ "$command_code" == "$expected" ]]; then
        matched=true
        break
      fi
    done

    if [[ "$matched" == true ]]; then
      printf -v "$output_var" '%s' "$command_output"
      LAST_ALIYUN_CODE="$command_code"
      LAST_ALIYUN_EXIT_CODE="$command_exit_code"
      return 0
    fi

    if (( attempt >= RETRY )); then
      printf -v "$output_var" '%s' "$command_output"
      LAST_ALIYUN_CODE="$command_code"
      LAST_ALIYUN_EXIT_CODE="$command_exit_code"
      return 1
    fi

    log_progress "aliyun ${action} failed, retrying in ${RETRY_SLEEP}s (${attempt}/${RETRY}) code=${command_code:-exit:${command_exit_code}}"
    sleep "$RETRY_SLEEP"
    attempt=$((attempt + 1))
  done
}

log_progress() {
  local message="$1"
  local total_label="$total_count"

  if [[ "$total_count" == 0 ]]; then
    total_label="?"
  fi

  echo "[success=${success_count}/${total_label} failed=${failed_count}] ${message}" >&2
}

record_tag() {
  local file="$1"
  local tag="$2"

  printf '%s\n' "$tag" >> "$file"
}

load_done_tags() {
  local line

  [[ -f "$STATE_FILE" ]] || return 0

  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ -n "$line" ]] && DONE_TAGS["$line"]=1
  done < "$STATE_FILE"
}

tag_already_done() {
  [[ -n "${DONE_TAGS[$1]:-}" ]]
}

set_state_key() {
  local tag="$1"
  local target_repo_name="$2"

  if [[ -n "$TARGET_REPO_NAME" ]]; then
    STATE_KEY="$tag"
  else
    STATE_KEY="${target_repo_name}:${tag}"
  fi
}

fail_api_response() {
  local action="$1"
  local output="$2"
  local exit_code="$3"
  local code

  code="$(response_code "$output")"
  echo "failed to ${action}" >&2
  if [[ -n "$code" ]]; then
    echo "aliyun error code: ${code}" >&2
  else
    echo "aliyun exit code: ${exit_code}" >&2
  fi
  printf '%s\n' "$output" >&2
  exit 1
}

extract_first_repo_id() {
  local output="$1"

  jq -r '.. | objects | .RepoId? // empty' <<< "$output" | sed -n '1p'
}

extract_matching_repo_id() {
  local output="$1"
  local namespace="$2"
  local repo_name="$3"

  jq -r --arg namespace "$namespace" --arg repo_name "$repo_name" '
    [
      .. | objects
      | select((.RepoId? // "") != "")
      | select(
          ((.RepoNamespaceName? // .RepoNamespace? // .Namespace? // $namespace) == $namespace)
          and (
            (.RepoName? // .Name? // "") == $repo_name
            or (.RepoName? // .Name? // "") == ($namespace + "/" + $repo_name)
            or (.RepoPath? // .FullName? // "") == ($namespace + "/" + $repo_name)
          )
        )
      | .RepoId
    ][0] // empty
  ' <<< "$output"
}

repository_result_count() {
  local output="$1"

  jq -r '[.. | objects | select((.RepoId? // "") != "" and ((.RepoName? // .Name? // "") != ""))] | length' <<< "$output"
}

list_source_repo_id() {
  local namespace="$1"
  local repo_name="$2"
  local page_no=1
  local output
  local repo_id
  local repo_count
  local returned_total

  while true; do
    if ! run_aliyun_with_retry output "list source repositories for ${namespace}/${repo_name} page ${page_no}" __SUCCESS__ -- \
      source_aliyun cr list-repository \
      --instance-id "$SOURCE_INSTANCE_ID" \
      --repo-namespace-name "$namespace" \
      --repo-name "$repo_name" \
      --page-no "$page_no" \
      --page-size "$PAGE_SIZE"; then
      fail_api_response "list source repositories for ${namespace}/${repo_name} page ${page_no}" "$output" "$LAST_ALIYUN_EXIT_CODE"
    fi

    repo_id="$(extract_matching_repo_id "$output" "$namespace" "$repo_name")"
    if [[ -n "$repo_id" ]]; then
      printf '%s' "$repo_id"
      return 0
    fi

    repo_count="$(repository_result_count "$output")"
    returned_total="$(jq -r '.TotalCount? // empty' <<< "$output")"
    if [[ "$returned_total" =~ ^[0-9]+$ ]]; then
      if (( page_no * PAGE_SIZE >= returned_total )); then
        break
      fi
    elif (( repo_count < PAGE_SIZE )); then
      break
    fi

    page_no=$((page_no + 1))
  done

  return 1
}

discover_source_repo_id() {
  local namespace="$1"
  local repo_name="$2"
  local cache_key="${namespace}/${repo_name}"
  local output
  local repo_id

  DISCOVERED_SOURCE_REPO_ID=""

  if [[ -n "${SOURCE_REPO_ID_CACHE[$cache_key]:-}" ]]; then
    DISCOVERED_SOURCE_REPO_ID="${SOURCE_REPO_ID_CACHE[$cache_key]}"
    return 0
  fi

  if run_aliyun_with_retry output "get source repo id for ${cache_key}" __SUCCESS__ REPO_NOT_EXIST -- \
    source_aliyun cr get-repository \
    --instance-id "$SOURCE_INSTANCE_ID" \
    --repo-namespace-name "$namespace" \
    --repo-name "$repo_name"; then
    if response_is_success "$output" "$LAST_ALIYUN_EXIT_CODE"; then
      repo_id="$(extract_first_repo_id "$output")"
      if [[ -n "$repo_id" ]]; then
        SOURCE_REPO_ID_CACHE[$cache_key]="$repo_id"
        DISCOVERED_SOURCE_REPO_ID="$repo_id"
        return 0
      fi
    fi
  else
    fail_api_response "get source repo id for ${cache_key}" "$output" "$LAST_ALIYUN_EXIT_CODE"
  fi

  if repo_id="$(list_source_repo_id "$namespace" "$repo_name")"; then
    SOURCE_REPO_ID_CACHE[$cache_key]="$repo_id"
    DISCOVERED_SOURCE_REPO_ID="$repo_id"
    return 0
  fi

  return 1
}

discover_target_repo_id() {
  local target_repo_name="$1"
  local cache_key="${TARGET_NAMESPACE}/${target_repo_name}"
  local output
  local repo_id

  if [[ -n "$TARGET_REPO_ID" ]]; then
    DISCOVERED_TARGET_REPO_ID="$TARGET_REPO_ID"
    return
  fi

  if [[ -n "${TARGET_REPO_ID_CACHE[$cache_key]:-}" ]]; then
    DISCOVERED_TARGET_REPO_ID="${TARGET_REPO_ID_CACHE[$cache_key]}"
    return
  fi

  if ! run_aliyun_with_retry output "discover target repo id for ${cache_key}" __SUCCESS__ -- \
    target_aliyun cr get-repository \
    --region "$TARGET_REGION_ID" \
    --instance-id "$TARGET_INSTANCE_ID" \
    --repo-namespace-name "$TARGET_NAMESPACE" \
    --repo-name "$target_repo_name"; then
    fail_api_response "discover target repo id for ${cache_key}" "$output" "$LAST_ALIYUN_EXIT_CODE"
  fi

  repo_id="$(extract_first_repo_id "$output")"
  if [[ -z "$repo_id" ]]; then
    echo "failed to discover target repo id for ${cache_key}: empty RepoId" >&2
    printf '%s\n' "$output" >&2
    exit 1
  fi

  TARGET_REPO_ID_CACHE[$cache_key]="$repo_id"
  DISCOVERED_TARGET_REPO_ID="$repo_id"
}

target_tag_exists() {
  local target_repo_id="$1"
  local target_repo_name="$2"
  local tag="$3"
  local output
  local code
  if ! run_aliyun_with_retry output "check target tag ${TARGET_NAMESPACE}/${target_repo_name}:${tag}" __SUCCESS__ IMAGE_NOT_EXIST -- \
    target_aliyun cr get-repo-tag \
    --region "$TARGET_REGION_ID" \
    --instance-id "$TARGET_INSTANCE_ID" \
    --repo-id "$target_repo_id" \
    --tag "$tag"; then
    echo "failed to check target tag: ${TARGET_NAMESPACE}/${target_repo_name}:${tag}" >&2
    echo "target aliyun profile: ${TARGET_PROFILE}" >&2
    if [[ -n "$LAST_ALIYUN_CODE" ]]; then
      echo "aliyun error code: ${LAST_ALIYUN_CODE}" >&2
    else
      echo "aliyun exit code: ${LAST_ALIYUN_EXIT_CODE}" >&2
    fi
    printf '%s\n' "$output" >&2
    exit 1
  fi

  code="$(response_code "$output")"
  case "$code" in
    success|Success|SUCCESS)
      return 0
      ;;
    IMAGE_NOT_EXIST)
      return 1
      ;;
    "")
      if [[ "${LAST_ALIYUN_EXIT_CODE:-1}" == 0 ]]; then
        return 0
      fi
      ;;
  esac

  echo "failed to check target tag: ${TARGET_NAMESPACE}/${target_repo_name}:${tag}" >&2
  echo "target aliyun profile: ${TARGET_PROFILE}" >&2
  echo "aliyun error code: ${code:-unknown}" >&2
  printf '%s\n' "$output" >&2
  exit 1
}

# Check target tag existence via `docker manifest inspect`. Returns 0 when the
# manifest exists, 1 when the registry reports it as missing. Other errors are
# retried up to RETRY times and then abort the script.
docker_target_tag_exists() {
  local image_ref="$1"
  local attempt=1
  local output
  local exit_code

  while true; do
    exit_code=0
    output="$(docker manifest inspect "$image_ref" 2>&1)" || exit_code=$?

    if (( exit_code == 0 )); then
      return 0
    fi

    case "$output" in
      *"manifest unknown"*|*"no such manifest"*|*"not found"*|*NAME_UNKNOWN*|*MANIFEST_UNKNOWN*)
        return 1
        ;;
    esac

    if (( attempt >= RETRY )); then
      echo "failed to inspect target image: ${image_ref}" >&2
      printf '%s\n' "$output" >&2
      exit 1
    fi

    log_progress "docker manifest inspect ${image_ref} failed, retrying in ${RETRY_SLEEP}s (${attempt}/${RETRY})"
    sleep "$RETRY_SLEEP"
    attempt=$((attempt + 1))
  done
}

expected_total_count() {
  local returned_total="$1"
  local start_offset=$(((START_PAGE - 1) * PAGE_SIZE))
  local remaining

  if (( returned_total <= start_offset )); then
    printf '0'
    return
  fi

  remaining=$((returned_total - start_offset))
  if (( MAX_PAGES > 0 )); then
    local page_limit=$((MAX_PAGES * PAGE_SIZE))
    if (( remaining > page_limit )); then
      remaining="$page_limit"
    fi
  fi

  printf '%s' "$remaining"
}

process_source_pages() {
  local page_no="$START_PAGE"
  local pages_seen=0
  local list_json
  local tags_output
  local tag_count
  local tag
  local code
  local returned_total
  local tags=()

  while true; do
    if (( MAX_PAGES > 0 && pages_seen >= MAX_PAGES )); then
      break
    fi

    if ! run_aliyun_with_retry list_json "list source tags on page ${page_no}" __SUCCESS__ -- \
      source_aliyun cr list-repo-tag \
      --instance-id "$SOURCE_INSTANCE_ID" \
      --repo-id "$SOURCE_REPO_ID" \
      --page-no "$page_no" \
      --page-size "$PAGE_SIZE"; then
      fail_api_response "list source tags on page ${page_no}" "$list_json" "$LAST_ALIYUN_EXIT_CODE"
    fi

    returned_total="$(jq -r '.TotalCount? // empty' <<< "$list_json")"
    if [[ "$returned_total" =~ ^[0-9]+$ ]]; then
      total_count="$(expected_total_count "$returned_total")"
    fi

    tags_output="$(jq -r '.Images[]?.Tag // empty' <<< "$list_json")"
    tags=()
    if [[ -n "$tags_output" ]]; then
      mapfile -t tags <<< "$tags_output"
    fi
    tag_count="${#tags[@]}"
    if (( tag_count == 0 )); then
      break
    fi

    if [[ "$total_count" == 0 ]]; then
      total_count=$((processed_count + tag_count))
    elif (( processed_count + tag_count > total_count )); then
      total_count=$((processed_count + tag_count))
    fi

    log_progress "processing page=${page_no} page_size=${PAGE_SIZE} tags=${tag_count}"

    for tag in "${tags[@]}"; do
      process_tag "$tag" "$SOURCE_REPO_ID"
      processed_count=$((processed_count + 1))
    done

    pages_seen=$((pages_seen + 1))
    if (( tag_count < PAGE_SIZE )); then
      break
    fi
    page_no=$((page_no + 1))
  done
}

process_image_list_file() {
  local raw_line
  local image_ref

  total_count="$(grep -cvE '^[[:space:]]*(#|$)' "$IMAGE_LIST_FILE" || true)"
  log_progress "processing image-list-file=${IMAGE_LIST_FILE} images=${total_count}"

  while IFS= read -r raw_line || [[ -n "$raw_line" ]]; do
    normalize_image_line "$raw_line"
    image_ref="$NORMALIZED_LINE"
    if [[ -z "$image_ref" || "${image_ref:0:1}" == "#" ]]; then
      continue
    fi

    if ! parse_image_ref "$image_ref"; then
      failed_count=$((failed_count + 1))
      log_progress "invalid image entry: ${image_ref}"
      processed_count=$((processed_count + 1))
      continue
    fi

    process_tag "$PARSED_TAG" "" "$image_ref" "$PARSED_NAMESPACE" "$PARSED_REPO_NAME"
    processed_count=$((processed_count + 1))
  done < "$IMAGE_LIST_FILE"
}

create_sync_task() {
  local source_repo_id="$1"
  local tag="$2"
  local target_repo_name="$3"
  local state_key="$4"
  local output
  local code
  local sync_cmd=(aliyun)

  if [[ -n "$SOURCE_PROFILE" ]]; then
    sync_cmd+=(--profile "$SOURCE_PROFILE")
  fi

  sync_cmd+=(
    cr create-repo-sync-task
    --instance-id "$SOURCE_INSTANCE_ID"
    --repo-id "$source_repo_id"
    --tag "$tag"
    --target-region-id "$TARGET_REGION_ID"
    --target-instance-id "$TARGET_INSTANCE_ID"
    --target-namespace "$TARGET_NAMESPACE"
    --target-repo-name "$target_repo_name"
    --target-tag "$tag"
    --target-user-id "$TARGET_USER_ID"
  )

  if [[ "$OVERRIDE" == true ]]; then
    sync_cmd+=(--override true)
  fi

  if [[ "$DRY_RUN" == true ]]; then
    quote_command "${sync_cmd[@]}"
    success_count=$((success_count + 1))
    submitted_count=$((submitted_count + 1))
    log_progress "dry-run create sync task: ${tag}"
    if (( INTERVAL > 0 )); then sleep "$INTERVAL"; fi
    return
  fi

  if run_aliyun_with_retry output "create sync task ${TARGET_NAMESPACE}/${target_repo_name}:${tag}" __SUCCESS__ -- "${sync_cmd[@]}"; then
    record_tag "$STATE_FILE" "$state_key"
    DONE_TAGS["$state_key"]=1
    success_count=$((success_count + 1))
    submitted_count=$((submitted_count + 1))
    log_progress "created sync task: ${TARGET_NAMESPACE}/${target_repo_name}:${tag}"
    if (( INTERVAL > 0 )); then sleep "$INTERVAL"; fi
    return
  fi

  code="$(response_code "$output")"
  record_tag "$FAILED_FILE" "$state_key"
  failed_count=$((failed_count + 1))
  log_progress "failed to create sync task: ${TARGET_NAMESPACE}/${target_repo_name}:${tag} code=${code:-exit:${LAST_ALIYUN_EXIT_CODE}}"
  printf '%s\n' "$output" >&2
}

process_tag() {
  local tag="$1"
  local source_repo_id="${2-}"
  local image_ref="${3:-$tag}"
  local source_namespace="${4-}"
  local source_repo_name="${5-}"
  local target_repo_name="$TARGET_REPO_NAME"
  local target_repo_id
  local state_key

  if [[ -z "$target_repo_name" ]]; then
    target_repo_name="$source_repo_name"
  fi

  if [[ -z "$target_repo_name" ]]; then
    echo "target repo name is empty for ${image_ref}; set TARGET_REPO_NAME or use --image-list-file" >&2
    exit 1
  fi

  set_state_key "$tag" "$target_repo_name"
  state_key="$STATE_KEY"

  if [[ -n "$TARGET_REGISTRY_NAMESPACE" ]]; then
    # In docker check mode, previously triggered sync records are ignored;
    # only confirmed-existing records (exists: prefix) skip the docker check.
    if tag_already_done "exists:${state_key}"; then
      success_count=$((success_count + 1))
      skipped_count=$((skipped_count + 1))
      log_progress "skip confirmed existing target image: ${state_key}"
      return
    fi

    if docker_target_tag_exists "${TARGET_REGISTRY_NAMESPACE}/${target_repo_name}:${tag}"; then
      record_tag "$STATE_FILE" "exists:${state_key}"
      DONE_TAGS["exists:${state_key}"]=1
      success_count=$((success_count + 1))
      existing_count=$((existing_count + 1))
      log_progress "skip existing target image: ${TARGET_REGISTRY_NAMESPACE}/${target_repo_name}:${tag}"
      return
    fi

    log_progress "target image not found, will sync: ${TARGET_REGISTRY_NAMESPACE}/${target_repo_name}:${tag}"
  elif tag_already_done "$state_key"; then
    success_count=$((success_count + 1))
    skipped_count=$((skipped_count + 1))
    log_progress "skip already triggered sync tag: ${state_key}"
    return
  elif [[ "$CHECK_TARGET_EXISTS" == true ]]; then
    discover_target_repo_id "$target_repo_name"
    target_repo_id="$DISCOVERED_TARGET_REPO_ID"
    if target_tag_exists "$target_repo_id" "$target_repo_name" "$tag"; then
      success_count=$((success_count + 1))
      existing_count=$((existing_count + 1))
      log_progress "skip existing target tag: ${target_repo_name}:${tag}"
      return
    fi

    log_progress "target tag not found, will sync: ${target_repo_name}:${tag}"
  else
    log_progress "target check disabled, will sync: ${target_repo_name}:${tag}"
  fi

  if [[ -z "$source_repo_id" ]]; then
    if [[ -z "$source_namespace" || -z "$source_repo_name" ]]; then
      echo "internal error: missing source repository for ${image_ref}" >&2
      exit 1
    fi

    if ! discover_source_repo_id "$source_namespace" "$source_repo_name"; then
      failed_count=$((failed_count + 1))
      record_tag "$FAILED_FILE" "$state_key"
      log_progress "failed to discover source repo id for image: ${image_ref}"
      return
    fi
    source_repo_id="$DISCOVERED_SOURCE_REPO_ID"
  fi

  create_sync_task "$source_repo_id" "$tag" "$target_repo_name" "$state_key"
}

: "${SOURCE_INSTANCE_ID:?Set SOURCE_INSTANCE_ID to the source registry instance ID}"
: "${TARGET_REGION_ID:?Set TARGET_REGION_ID to the target region}"
: "${TARGET_INSTANCE_ID:?Set TARGET_INSTANCE_ID to the target registry instance ID}"
: "${TARGET_NAMESPACE:?Set TARGET_NAMESPACE to the target registry namespace}"
: "${TARGET_USER_ID:?Set TARGET_USER_ID to the target account ID}"
if [[ -z "$IMAGE_LIST_FILE" ]]; then
  : "${SOURCE_REPO_ID:?Set SOURCE_REPO_ID when --image-list-file is not used}"
fi

require_command aliyun
require_command jq

if [[ -n "$TARGET_REGISTRY_NAMESPACE" ]]; then
  require_command docker
fi

validate_positive_int PAGE_SIZE "$PAGE_SIZE"
validate_positive_int START_PAGE "$START_PAGE"
validate_non_negative_int MAX_PAGES "$MAX_PAGES"
validate_positive_int RETRY "$RETRY"
validate_non_negative_int RETRY_SLEEP "$RETRY_SLEEP"
validate_non_negative_int INTERVAL "$INTERVAL"

if [[ -n "$IMAGE_LIST_FILE" && ! -f "$IMAGE_LIST_FILE" ]]; then
  echo "image list file not found: $IMAGE_LIST_FILE" >&2
  exit 1
fi

if [[ -z "$IMAGE_LIST_FILE" && -z "$TARGET_REPO_NAME" ]]; then
  echo "TARGET_REPO_NAME must be set when --image-list-file is not used" >&2
  exit 1
fi

touch "$STATE_FILE" "$FAILED_FILE"

declare -A DONE_TAGS=()
load_done_tags

total_count=0
processed_count=0
success_count=0
existing_count=0
submitted_count=0
skipped_count=0
failed_count=0

declare -A SOURCE_REPO_ID_CACHE=()
declare -A TARGET_REPO_ID_CACHE=()

if [[ -n "$TARGET_REGISTRY_NAMESPACE" ]]; then
  if [[ "$CHECK_TARGET_EXISTS" == true ]]; then
    echo "warning: aliyun target check disabled because --target-namespace is set; using docker manifest inspect" >&2
  fi
  CHECK_TARGET_EXISTS=false
elif [[ -z "$TARGET_PROFILE" ]]; then
  if [[ "$CHECK_TARGET_EXISTS" == true ]]; then
    echo "warning: --check-target-exists ignored because --target-profile is not set; syncing without target checks" >&2
  fi
  CHECK_TARGET_EXISTS=false
elif [[ -z "$CHECK_TARGET_EXISTS" ]]; then
  CHECK_TARGET_EXISTS=true
fi

if [[ -n "$IMAGE_LIST_FILE" ]]; then
  process_image_list_file
else
  process_source_pages
fi

log_progress "done existing=${existing_count} submitted=${submitted_count} skipped=${skipped_count}"

if (( failed_count > 0 )); then
  exit 1
fi
