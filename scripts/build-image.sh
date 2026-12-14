#!/usr/bin/env bash
set -euo pipefail
project_root=$(cd "$(dirname "$0")/.." && pwd)
docker run --rm \
  -v "$project_root:/projects/kafka-lessons" \
  -v kafka-lessons-gradle-cache:/home/gradle/.gradle -w /projects/kafka-lessons \
  gradle:8.14.3-jdk21 gradle --no-daemon bootJar
docker build -t kafka-lessons:local "$project_root"
