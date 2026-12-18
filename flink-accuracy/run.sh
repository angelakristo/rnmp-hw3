#!/usr/bin/env bash
cd "$(dirname "$0")" || exit 1
mvn -q compile exec:exec \
  -Dexec.executable=java \
  -Dexec.args="-classpath %classpath mk.ukim.finki.rnmp.diabetes.AccuracyJob $*"
