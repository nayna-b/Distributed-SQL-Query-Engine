#!/bin/sh
# Minimal Maven wrapper: downloads Apache Maven once into ~/.m2/wrapper and runs it.
set -e
MVN_VERSION=3.9.9
DIST_DIR="$HOME/.m2/wrapper/dists/apache-maven-$MVN_VERSION"
if [ ! -x "$DIST_DIR/bin/mvn" ]; then
  echo "Downloading Apache Maven $MVN_VERSION ..." >&2
  mkdir -p "$HOME/.m2/wrapper/dists"
  TMP=$(mktemp -d)
  curl -fsSL "https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/$MVN_VERSION/apache-maven-$MVN_VERSION-bin.tar.gz" -o "$TMP/maven.tgz"
  tar -xzf "$TMP/maven.tgz" -C "$TMP"
  rm -rf "$DIST_DIR"
  mv "$TMP/apache-maven-$MVN_VERSION" "$DIST_DIR"
  rm -rf "$TMP"
fi
exec "$DIST_DIR/bin/mvn" "$@"
