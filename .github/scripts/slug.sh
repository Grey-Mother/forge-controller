#!/bin/sh
# Prints the image tag for a branch name: a readable slug plus a hash of the raw name, so two
# branches never share a tag (feat/a_b and feat/a-b differ only in the hash).
#   feat/Add_Thing -> feat-add-thing-cd12a21d
# Used by branches.yaml to push the image and by cleanup.yaml to delete it.
set -eu
: "${1:?usage: slug.sh <branch-name>}"

hash=$(printf '%s' "$1" | sha256sum | cut -c1-8)
slug=$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]' \
  | sed -e 's/[^a-z0-9-]/-/g' -e 's/-\{2,\}/-/g' | cut -c1-60 | sed -e 's/^-*//' -e 's/-*$//')

printf '%s\n' "${slug:+$slug-}$hash"
