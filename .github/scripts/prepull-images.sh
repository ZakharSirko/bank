#!/usr/bin/env bash
# Pre-pulls the Docker images the Testcontainers tests use, with retries, so a transient registry error or an
# anonymous-pull rate limit does not fail a test with "Can't get Docker image". Best effort: never fails the job
# (an image that could not be pulled is pulled by Testcontainers itself later).
set -u
images=$( {
  echo "postgres:16-alpine"
  # images named in the test sources: DockerImageName.parse("..."), new XxxContainer<>("...")
  grep -rhoE --include='*.java' 'DockerImageName\.parse\("[^"]+"\)|Container(<[^>]*>)?\("[^"]+"\)' . 2>/dev/null \
    | grep -oE '"[^"]+"' | tr -d '"'
} | grep -E '^[A-Za-z0-9._/-]+:[A-Za-z0-9._-]+$' | sort -u)
for image in $images; do
  for attempt in 1 2 3 4 5; do
    if docker pull --quiet "$image" >/dev/null 2>&1; then echo "pulled: $image"; break; fi
    echo "pull of $image failed (attempt $attempt)"
    [ "$attempt" -lt 5 ] && sleep $((attempt * 10))
  done
done
exit 0
