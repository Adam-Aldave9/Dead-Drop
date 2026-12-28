#!/usr/bin/env bash
# Uploads and plays videos while a random pod is deleted every minute, for 30 minutes. In the end,
# every video must have three copies of each chunk and the SHA-256 of its original.
#
# It deletes pods, so it only ever talks to the cluster on this machine. It needs about 2 GB on it.
#
# MINUTES and SECONDS_BETWEEN make it shorter for a first try.
set -euo pipefail

readonly CONTEXT=rancher-desktop
readonly NAMESPACE=video-store
readonly GATEWAY=http://127.0.0.1:8080
readonly ADMIN_PORT=8090
readonly MINUTES=${MINUTES:-30}
readonly SECONDS_BETWEEN=${SECONDS_BETWEEN:-60}
readonly VIEWERS=3
readonly MIB=$((1024 * 1024))
readonly PLAYED_SIZE=$((48 * MIB))
readonly PLAYED_PER_SECOND=5000000
# The player buffer of the outline, in seconds. A picture that waits for longer stops.
readonly PLAYER_BUFFER=12
readonly LONGEST_REPAIR=300
readonly ALL=app=video-store
# The others work without these two, so nobody waits for them until the end.
readonly NEEDED="$ALL,role notin (kafka, analytics)"

cd "$(dirname "$0")/.."
work=$(mktemp -d)
readonly work

stop() {
  echo "$*" >&2
  exit 1
}

kube() {
  kubectl --context "$CONTEXT" --namespace "$NAMESPACE" "$@"
}

is_over() {
  ((SECONDS >= END))
}

problem() {
  echo "$(date +%T) PROBLEM: $*" | tee -a "$work/problems"
}

sum_of() {
  shasum -a 256 "$1" | cut -d ' ' -f 1
}

size_of() {
  wc -c < "$1"
}

count_pods() {
  kube get pods --selector "$1" --output name | wc -l
}

ready_pods() {
  kube get pods --selector "$1" --output json | jq '[.items[]
    | select(.metadata.deletionTimestamp == null)
    | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length'
}

# Waits for at most $3 seconds until all $2 pods with the labels $1 are ready.
wait_for_pods() {
  local deadline=$((SECONDS + $3))
  until [[ $(ready_pods "$1" || echo 0) -eq $2 ]]; do
    ((SECONDS < deadline)) || return 1
    sleep 1
  done
}

# Prints where the original is.
put() {
  local link
  head -c "$2" /dev/urandom > "$1"
  link=$("$cli" put --gateway "$GATEWAY" "$1") || return
  echo "${link/\/f\///v1/videos/}/original"
}

upload_videos() {
  local number=0 file=$work/upload size url
  while ! is_over; do
    number=$((number + 1))
    # Mostly small, so that many of them fit on the disk. Every tenth has more than one chunk.
    size=$((1 + RANDOM * 32))
    ((number % 10)) || size=$((size + 5 * MIB))
    if url=$(put "$file" "$size" 2> "$work/upload-error"); then
      echo "$(sum_of "$file") $url" >> "$work/videos"
    else
      problem "upload $number failed: $(cat "$work/upload-error")"
    fi
    sleep 3
  done
}

# Plays the video at video speed, again and again. When it breaks off or goes silent, it asks for the
# rest. curl looks at the average speed of about 5 seconds, so it notices silence after 3 to 4.
play_videos() {
  local copy=$work/viewer-$1 plays=0
  while ! is_over; do
    : > "$copy"
    while (($(size_of "$copy") < PLAYED_SIZE)); do
      curl --silent --fail --connect-timeout 3 --speed-limit 2000000 --speed-time 1 \
        --limit-rate "$PLAYED_PER_SECOND" --continue-at - --output "$copy" "$played_url" ||
        sleep 0.2
    done
    [[ $(sum_of "$copy") == "$played_sum" ]] || problem "viewer $1 got wrong bytes"
    plays=$((plays + 1))
    echo "$plays" > "$copy.plays"
  done
}

# Notes the longest time in which viewer $1 got no data, in half seconds.
watch_viewer() {
  local copy=$work/viewer-$1 last=-1 now waited=0 longest=0
  while ! is_over; do
    now=$(size_of "$copy" 2> /dev/null || echo 0)
    waited=$((now == last ? waited + 1 : 0))
    last=$now
    ((waited <= longest)) || longest=$waited
    echo "$longest" > "$copy.longest"
    sleep 0.5
  done
}

delete_pods() {
  local number=0 next=$SECONDS names pod how start
  while ! is_over; do
    number=$((number + 1))
    next=$((next + SECONDS_BETWEEN))
    names=($(kube get pods --selector "$ALL" --output name))
    pod=${names[RANDOM % ${#names[@]}]}
    how=(--wait=false)
    ((number % 2)) || how=(--grace-period=0 --force)
    start=$SECONDS
    kube delete "$pod" "${how[@]}" > "$work/deleted" 2>&1 || problem "$(cat "$work/deleted")"
    sleep 1
    if wait_for_pods "$NEEDED" "$needed" $((next - SECONDS)); then
      echo "$(date +%T) $number: ready $((SECONDS - start)) s after losing ${pod#pod/} (${how[0]})"
    else
      problem "not ready $((SECONDS - start)) s after losing $pod"
      wait_for_pods "$NEEDED" "$needed" "$LONGEST_REPAIR" || true
    fi
    ((next <= SECONDS)) || sleep $((next - SECONDS))
  done
}

missing_copies() {
  curl --silent --fail --max-time 5 "http://127.0.0.1:$ADMIN_PORT/v1/cluster" |
    jq 'if .leader == null or any(.nodes[]; .last_check_in.missing == null)
        then "unknown" else .missing.copies end'
}

check_videos() {
  local sum url
  while read -r sum url; do
    curl --silent --fail --retry 5 --max-time 60 --output "$work/check" "$url" || true
    [[ $(sum_of "$work/check") == "$sum" ]] || problem "$url does not match its original"
    rm -f "$work/check"
  done < "$work/videos"
}

for tool in cargo curl jq kubectl shasum; do
  command -v "$tool" > /dev/null || stop "this test needs $tool"
done
server=$(kubectl config view --minify --context "$CONTEXT" \
  --output 'jsonpath={.clusters[0].cluster.server}' 2> /dev/null) ||
  stop "there is no kubectl context $CONTEXT"
[[ $server == https://127.0.0.1:* ]] || stop "the cluster of $CONTEXT is not on this machine"

cargo build --quiet --release -p video-cli
readonly cli=target/release/video
pods=$(count_pods "$ALL")
needed=$(count_pods "$NEEDED")
readonly pods needed
((pods > 0)) || stop "nothing runs in the namespace $NAMESPACE. Apply deploy/video-store.yaml first"
wait_for_pods "$ALL" "$pods" 60 || stop "not all of the $pods pods are ready"

touch "$work/problems"
played_url=$(put "$work/played" "$PLAYED_SIZE")
played_sum=$(sum_of "$work/played")
readonly played_url played_sum
echo "$played_sum $played_url" > "$work/videos"

readonly END=$((SECONDS + MINUTES * 60))
trap 'kill $(jobs -p) 2> /dev/null || true; rm -rf "$work"' EXIT
upload_videos &
for viewer in $(seq "$VIEWERS"); do
  play_videos "$viewer" &
  watch_viewer "$viewer" &
done
delete_pods
wait

wait_for_pods "$ALL" "$pods" "$LONGEST_REPAIR" || problem "not all pods came back"
kubectl --context "$CONTEXT" --namespace "$NAMESPACE" \
  port-forward deploy/gateway "$ADMIN_PORT" > /dev/null &
deadline=$((SECONDS + LONGEST_REPAIR))
until missing=$(missing_copies) && [[ $missing == 0 ]]; do
  if ((SECONDS >= deadline)); then
    problem "copies are still missing: ${missing:-unknown}"
    break
  fi
  sleep 1
done
check_videos

for viewer in $(seq "$VIEWERS"); do
  longest=$(cat "$work/viewer-$viewer.longest")
  plays=$(cat "$work/viewer-$viewer.plays" 2> /dev/null || echo 0)
  echo "viewer $viewer played the video $plays times and waited at most $((longest / 2)) s"
  ((longest < PLAYER_BUFFER * 2)) || problem "viewer $viewer saw the video stop"
  ((plays > 0)) || problem "viewer $viewer never saw the whole video"
done
echo "checked $(wc -l < "$work/videos") videos"
if [[ -s $work/problems ]]; then
  echo "$(wc -l < "$work/problems") problems:"
  cat "$work/problems"
  exit 1
fi
echo "every video plays and matches its original"
