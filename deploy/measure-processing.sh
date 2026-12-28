#!/usr/bin/env bash
# Waits until a video is processed, and says how long that took since its upload. Start it right
# after the upload, with the link that `video put` prints.
#
# MINUTES is the longest time that it waits.
set -euo pipefail

readonly MINUTES=${MINUTES:-30}
readonly LONGEST_SILENCE=30

stop() {
  echo "$*" >&2
  exit 1
}

# Prints the seconds since the upload, the state, what can be played, and the problem if there is
# one. The time comes from the node, because its clock can differ from the one of this machine.
ask() {
  curl --silent --fail --max-time 5 --write-out '\n"%header{date}"' "$details" | jq --slurp --raw-output '
    (.[1] | strptime("%a, %d %b %Y %H:%M:%S GMT") | mktime) as $now
    | .[0].processing as $processing
    | $processing.newest_version as $version
    | [
        ([$now - .[0].created_at / 1000, 0] | max | floor),
        ($processing.state // "unknown"),
        (if $version then
          [($version.qualities[] | "\(.)p"), (if $version.has_sound then "sound" else empty end)]
          | join(", ")
        else "" end),
        ($processing.problem // "")
      ]
    | join("|")'
}

[[ $# == 1 && $1 == */f/* ]] || stop "usage: $0 <link to the video>"
for tool in curl jq; do
  command -v "$tool" > /dev/null || stop "this script needs $tool"
done
readonly details=${1/\/f\///v1/videos/}

readonly END=$((SECONDS + MINUTES * 60))
last_answer=$SECONDS
shown=
seen_unfinished=
while ((SECONDS < END)); do
  if answer=$(ask 2> /dev/null); then
    last_answer=$SECONDS
    IFS='|' read -r seconds state playable problem <<< "$answer"
    if [[ $state == done && -z $seen_unfinished ]]; then
      stop "the video was done before the first look, so the time is not known"
    fi
    if [[ $playable != "$shown" ]]; then
      echo "after $seconds s it plays with $playable"
      shown=$playable
    fi
    case $state in
      done)
        echo "processing took $seconds s"
        exit
        ;;
      failed | refused) stop "processing ended as $state after $seconds s: $problem" ;;
      *) seen_unfinished=yes ;;
    esac
  fi
  ((SECONDS - last_answer < LONGEST_SILENCE)) || stop "$details does not answer"
  sleep 1
done
stop "processing was not done after $MINUTES minutes"
