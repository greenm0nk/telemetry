#!/bin/bash
# Sets the password of viewer, the account you sign in to the local Grafana
# as, to one you choose, in Grafana's folder of this checkout's secrets
# volume, through the secrets service's set (make-secrets.sh). Run it from
# the repository's root, as every command in prototypes/README.md runs, with
# Docker running:
#
#   bash prototypes/secrets/set-password.sh viewer
#
# It asks for the password twice, showing nothing, and changes nothing unless
# the two match and the password has at least 4 characters, the fewest
# Grafana takes. It passes the
# password to docker on stdin, never on a command line, which any process can
# read, and forgets both copies as it exits. With no terminal, as in CI, it
# reads the two from stdin, a line each. Grafana takes the new password at
# its next start: before the first up, nothing more; later, restart grafana,
# whose grafana/sync-viewer.sh sets it, ending the viewer's sessions, as a
# second line says when this checkout's Grafana is running.
#
# bash, not sh: POSIX read has no -s, so its prompt would show what's typed.
set -euo pipefail

first=
second=
trap 'unset first second' EXIT

# fail prints its arguments as an error and stops.
fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

# ask reads one line into the variable $2, showing $1 as its prompt on a
# terminal, and nothing of what's typed. A last line with no newline, as a
# pipe can end, counts as a line.
ask() {
  IFS= read -rs -p "$1" "$2" || true
  if [[ -t 0 ]]; then
    printf '\n' >&2
  fi
}

# Any other argument could be the password, typed in the wrong place, so the
# refusal doesn't repeat it.
if [[ $# -ne 1 || $1 != viewer ]]; then
  fail "set-password.sh takes one argument, viewer, the one account whose password it sets"
fi
if [[ ! -f prototypes/compose.yaml ]]; then
  fail "set-password.sh runs from the repository's root, where prototypes/compose.yaml is: nothing was changed"
fi
ask "Enter password: " first
ask "Re-enter password: " second
if [[ $first != "$second" ]]; then
  fail "The passwords don't match. Nothing was changed."
fi
if [[ ${#first} -le 3 ]]; then
  fail "Too short: use at least 4 characters. Nothing was changed."
fi
# Compose's own lines and set's, which name files only, show only if it
# fails, so a success prints one line.
if ! out=$(printf '%s' "$first" | docker compose --project-directory . -f prototypes/compose.yaml run --rm -T --no-deps secrets set grafana-viewer 2>&1); then
  fail "$out"
fi
printf '%s\n' "Saved the viewer's password. Sign in to Grafana as viewer."
# The password is saved, and the docs already say to restart Grafana after a
# change, so a ps that fails only loses this reminder: it prints nothing, and
# the script still succeeds. ps prints a container's ID only if Grafana runs.
if running=$(docker compose --project-directory . -f prototypes/compose.yaml ps --status running --quiet grafana 2>/dev/null) && [[ -n $running ]]; then
  printf '%s\n' "Grafana is running: restart it to use the new password: docker compose --project-directory . -f prototypes/compose.yaml restart grafana"
fi
