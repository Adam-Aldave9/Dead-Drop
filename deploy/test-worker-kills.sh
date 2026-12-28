#!/usr/bin/env bash
# Processes an MP4 file twice, and the second time a random worker is killed every 10 seconds. Both
# times, every segment must have the same SHA-256.
#
# It kills only containers of the Compose service `worker` of this project, and starts them again.
# It deletes only the videos that it has uploaded. Start several workers first:
#
#   docker compose up --build --detach --wait --scale worker=4
#   deploy/test-worker-kills.sh talk.mp4
#
# SECONDS_BETWEEN and a short file make it shorter for a first try. MINUTES is the longest time for
# each of the two runs, GATEWAY is the node that it asks, and ADMIN is the admin port of one.
set -euo pipefail

export MINUTES=${MINUTES:-30}
readonly SECONDS_BETWEEN=${SECONDS_BETWEEN:-10}
readonly GATEWAY=${GATEWAY:-http://127.0.0.1:8081}
readonly ADMIN=${ADMIN:-http://127.0.0.1:8091}

stop() {
  echo "$*" >&2
  exit 1
}

(($# == 1)) || stop "usage: $0 <MP4 file>"
[[ $(head -c 8 "$1" | tail -c 4) == ftyp ]] || stop "$1 is not an MP4 file"
original=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
readonly original
cd "$(dirname "$0")/.."
work=$(mktemp -d)
readonly work
link=
url=
killed=

workers() {
  docker compose ps --quiet worker
}

fetch() {
  curl --silent --show-error --fail --retry 5 --max-time 60 "$@"
}

# An empty box with random bytes at the end changes nothing in the video. But no other video has the
# same file then, and the jobs of one that has would count for this one too.
make_unique() {
  cat "$original"
  printf '\0\0\0\030free'
  head -c 16 /dev/urandom
}

upload() {
  link=$("$reel" put --gateway "$GATEWAY" "$work/worker-kills.mp4")
  url=${link/\/f\///v1/videos/}
}

delete_video() {
  fetch --request DELETE "$ADMIN/v1/videos/${link##*/}" && url=
}

clean_up() {
  kill $(jobs -p) 2> /dev/null || true
  [[ -z $killed ]] || docker start "$killed" > /dev/null || true
  [[ -z $url ]] || delete_video || echo "could not delete $url" >&2
  rm -rf "$work"
}

# Writes the SHA-256 of every file that a player can ask for to $1.
save_sums() {
  local folder=$work/files playlists playlist hls name
  mkdir "$folder"
  playlists=$(fetch "$url/master.m3u8" | sed -n -e 's/.*URI="\([^"]*\)".*/\1/p' -e '/^[^#]/p')
  for playlist in $playlists; do
    hls=$url/${playlist%/*}
    name=${playlist##*/}
    fetch --output "$folder/$name" "$url/$playlist"
    sed -n -e 's/.*URI="\([^"]*\)".*/\1/p' -e '/^[^#]/p' "$folder/$name" |
      while read -r file; do
        printf 'url = "%s"\noutput = "%s"\n' "$hls/$file" "$folder/$file"
      done > "$work/downloads"
    fetch --parallel --parallel-max 8 --fail-early --create-dirs --config "$work/downloads"
  done
  (cd "$folder" && find . -type f | sort | xargs shasum -a 256) > "$1"
  rm -r "$folder"
}

kill_worker() {
  local containers
  containers=($(workers))
  killed=${containers[RANDOM % ${#containers[@]}]}
  kills=$((kills + 1))
  [[ $(docker top "$killed") != *ffmpeg* ]] || kills_at_work=$((kills_at_work + 1))
  docker kill "$killed" > /dev/null
  docker start "$killed" > /dev/null
  echo "$(date +%T) $kills: killed ${killed:0:12}"
  killed=
}

trap clean_up EXIT
for tool in cargo curl docker jq shasum; do
  command -v "$tool" > /dev/null || stop "this test needs $tool"
done
count=$(workers | wc -l)
# One worker alone might never have enough time between two kills for the sound.
((count >= 2)) || stop "this test needs at least two workers"
cargo build --quiet --release -p reel-cli
readonly reel=target/release/reel

make_unique > "$work/worker-kills.mp4"

echo "processing with $((count)) workers, without kills"
upload
deploy/measure-processing.sh "$link"
save_sums "$work/expected"
delete_video

echo "processing again, with a kill every $SECONDS_BETWEEN s"
upload
kills=0
kills_at_work=0
deploy/measure-processing.sh "$link" &
measuring=$!
while sleep "$SECONDS_BETWEEN" && kill -0 "$measuring" 2> /dev/null; do
  kill_worker
done
wait "$measuring"
save_sums "$work/actual"

echo "killed $kills workers, $kills_at_work of them while FFmpeg ran"
((kills_at_work > 0)) || stop "no kill has hit a worker at work, so this shows nothing"
diff "$work/expected" "$work/actual" || stop "these files differ"
echo "all $(($(wc -l < "$work/expected"))) files have the same SHA-256 as without kills"
