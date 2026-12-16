#!/bin/sh
# Makes the certificates the prototypes' servers speak TLS with, inside
# Docker. compose.yaml's certs service runs it on every up, on the secrets
# volume, after the secrets service, before the servers and their clients
# start.
#
# Each server has a CA of its own, which signs that server's certificate and
# nothing else, and which its clients trust alone. The volume holds:
# - ca/<server>/ca.key and ca.crt, the CA's key and certificate, in a folder
#   that only the secrets and certs services mount;
# - <server>/tls.pem, the server's key, its certificate, then the CA's
#   certificate, in one file, so they're replaced together;
# - <server>/ca.crt and <client>/<server>-ca.crt, the CA's certificate, for
#   the client in the server's own container and the programs on the host,
#   and for each other service that dials the server.
#
# A run makes only what's missing or unfit, so most change nothing:
# - the CA's key, if it can't be read;
# - the CA's certificate, good for 10 years, if it isn't that key's or
#   wouldn't outlast a new server's certificate;
# - the server's key and certificate, good for a year, if either can't be
#   read, the certificate isn't signed by that CA or isn't for exactly the
#   server's names, or it has 30 days or less left;
# - each copy of the CA's certificate that's missing or differs.
#
# Each file is written beside its place, then put there in one step, so a run
# that's cut short leaves the old file or none, and the next run goes on from
# there. Compose keeps one certs container a project, so no two ups overlap.
# It prints names and dates, never a key.
#
# The volume is at TELEMETRY_SECRETS_DIR, /run/secrets by default, where the
# certs service mounts it; the tests set it to a folder of their own. POSIX
# sh, with only the openssl options LibreSSL, macOS's, has too.
set -eu

dir=${TELEMETRY_SECRETS_DIR:-/run/secrets}

ca_days=3650
server_days=365
renew_days=30

lf='
'

# work is this run's own folder for what it makes a certificate from, its
# settings and its request, never a key. pending is the file being written,
# beside its place. An exit removes both.
work="$dir/ca/.work.${HOSTNAME:-local}.$$"
pending=
trap 'rm -rf "$work"; if [ -n "$pending" ]; then rm -f "$pending"; fi' EXIT
trap 'exit 1' HUP INT TERM

# say prints its arguments, names and dates only, as one line of the log.
say() {
  printf 'make-certs: %s\n' "$*"
}

# fail prints its arguments as an error and stops.
fail() {
  printf 'make-certs: %s\n' "$*" >&2
  exit 1
}

# step runs openssl with its arguments after $1, which says what for, and
# stops, with what openssl printed, if it fails. Each caller gives -out, so a
# key goes to its file and never to what's printed.
step() {
  what=$1
  shift
  if ! why=$(openssl "$@" 2>&1); then
    fail "couldn't $what: $why"
  fi
}

# start sets pending to a new file beside $1, a path under dir, named with a
# dot so no reader takes it for the file itself.
start() {
  pending="$dir/${1%/*}/.${1##*/}.new.${HOSTNAME:-local}.$$"
}

# finish moves pending to $1, a path under dir, in one step, replacing what's
# there.
finish() {
  mv -f "$pending" "$dir/$1"
  pending=
}

# read_with prints what openssl prints for its arguments, which read a file,
# or nothing if it can't: a file that can't be read is made again, so why it
# can't isn't printed. It drops the CR that a Windows build, which the tests
# may run, ends each line with.
read_with() {
  openssl "$@" 2>/dev/null | tr -d '\r'
}

# end_of prints when the first certificate in the file $1 ends.
end_of() {
  end=$(read_with x509 -in "$1" -noout -enddate)
  printf '%s' "${end#notAfter=}"
}

# outlasts succeeds if the certificate in the file $1 has more than $2 days
# left.
outlasts() {
  openssl x509 -in "$1" -noout -checkend "$(($2 * 86400))" >/dev/null 2>&1
}

# is_key_of succeeds if the file $1 holds a private key, and the file $2 a
# certificate of that key.
is_key_of() {
  public=$(read_with pkey -in "$1" -pubout)
  [ -n "$public" ] && [ "$public" = "$(read_with x509 -in "$2" -noout -pubkey)" ]
}

# fit_ca succeeds if the file $1 is the certificate of the CA whose key is in
# the file $2, and outlasts a server's certificate made now.
fit_ca() {
  is_key_of "$2" "$1" && outlasts "$1" "$server_days"
}

# fit_server succeeds if the file $1 holds what the server needs: its key, its
# certificate, for exactly the names that $2 lists as openssl prints them,
# with more than renew_days left, and then the certificate in the file $3, the
# CA that signed it.
fit_server() {
  # openssl prints the names as one indented line, which must be the whole
  # list: a name too many, first or last, makes another line.
  case $lf$(read_with x509 -in "$1" -noout -text | sed 's/^ *//')$lf in
    *"$lf$2$lf"*) ;;
    *) return 1 ;;
  esac
  case $(cat "$1") in
    *"$(cat "$3")") ;;
    *) return 1 ;;
  esac
  openssl x509 -in "$1" -out "$work/fit.crt"
  # What it prints is compared, since some versions exit 0 on a failed check.
  [ "$(read_with verify -CAfile "$3" -purpose sslserver "$work/fit.crt")" = "$work/fit.crt: OK" ] &&
    is_key_of "$1" "$1" && outlasts "$1" "$renew_days"
}

# make_key writes a new P-256 key, for $1, to pending. The key names its
# curve, which LibreSSL 3.3, stock macOS's, otherwise spells out in a form Go
# refuses. That option is read only after the curve.
make_key() {
  step "make the key of $1" genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -pkeyopt ec_param_enc:named_curve -out "$pending"
}

# make_ca makes the server $1's CA: its key, its certificate, or neither.
make_ca() {
  key=ca/$1/ca.key
  crt=ca/$1/ca.crt
  if ! openssl pkey -in "$dir/$key" -noout 2>/dev/null; then
    start "$key"
    make_key "$key"
    finish "$key"
    say "made $key"
  fi
  if fit_ca "$dir/$crt" "$dir/$key"; then
    return
  fi
  cat >"$work/ca.cnf" <<EOF
[req]
distinguished_name = dn
x509_extensions = ext
prompt = no
[dn]
CN = telemetry prototypes $1 CA
[ext]
basicConstraints = critical, CA:TRUE, pathlen:0
keyUsage = critical, keyCertSign
subjectKeyIdentifier = hash
EOF
  start "$crt"
  step "make $crt" req -new -x509 -config "$work/ca.cnf" -key "$dir/$key" -sha256 -days "$ca_days" -out "$pending"
  fit_ca "$pending" "$dir/$key" || fail "the new $crt fails its own check"
  finish "$crt"
  say "made $crt, good until $(end_of "$dir/$crt")"
}

# make_server makes the server $1's key and certificate, for $2, its names, a
# list separated by spaces, unless they're fit already.
make_server() {
  pem=$1/tls.pem
  ca=$dir/ca/$1/ca
  asked=
  printed=
  for name in $2; do
    case $name in
      *[!0-9.]*)
        asked="$asked, DNS:$name"
        printed="$printed, DNS:$name"
        ;;
      *)
        asked="$asked, IP:$name"
        printed="$printed, IP Address:$name"
        ;;
    esac
  done
  printed=${printed#, }
  if fit_server "$dir/$pem" "$printed" "$ca.crt"; then
    return
  fi
  cat >"$work/server.cnf" <<EOF
[req]
distinguished_name = dn
prompt = no
[dn]
CN = $1
[ext]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth
subjectAltName = ${asked#, }
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid
EOF
  # The key goes straight into the server's own folder, so no other ever
  # holds it.
  start "$pem"
  make_key "$pem"
  step "ask for the certificate of $pem" req -new -config "$work/server.cnf" -key "$pending" -out "$work/server.csr"
  step "sign the certificate of $pem" x509 -req -in "$work/server.csr" -CA "$ca.crt" -CAkey "$ca.key" \
    -set_serial "0x$(openssl rand -hex 8)" -extfile "$work/server.cnf" -extensions ext -sha256 -days "$server_days" -out "$work/server.crt"
  cat "$work/server.crt" "$ca.crt" >>"$pending"
  fit_server "$pending" "$printed" "$ca.crt" || fail "the new $pem fails its own check"
  # openssl lets only root read a key it makes, and the server runs as a user
  # of its own. No other service mounts the folder.
  chmod 644 "$pending"
  finish "$pem"
  say "made $pem, for $2"
}

# give_ca makes $2, a path under dir, a copy of the server $1's CA's
# certificate, unless it's one already.
give_ca() {
  if cmp -s "$dir/ca/$1/ca.crt" "$dir/$2"; then
    return
  fi
  start "$2"
  cat "$dir/ca/$1/ca.crt" >"$pending"
  finish "$2"
  say "copied ca/$1/ca.crt to $2"
}

# certify gives the server $1 a certificate for $2, the names its clients dial
# it by, and gives its CA's certificate to its own folder and to each folder
# of $3, its clients. Both lists are separated by spaces.
certify() {
  mkdir -p "$dir/ca/$1" "$dir/$1"
  make_ca "$1"
  make_server "$1" "$2"
  give_ca "$1" "$1/ca.crt"
  for client in $3; do
    mkdir -p "$dir/$client"
    give_ca "$1" "$client/$1-ca.crt"
  done
  say "$1's certificate is good until $(end_of "$dir/$1/tls.pem")"
}

if ! command -v openssl >/dev/null; then
  fail "openssl isn't on PATH"
fi
mkdir -p "$work"

# The servers, a line each.
certify clickhouse 'clickhouse localhost 127.0.0.1' 'grafana collector kafka-setup'
