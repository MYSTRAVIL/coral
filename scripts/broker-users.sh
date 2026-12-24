#!/usr/bin/env bash
# Create or rotate per-machine broker users in the mosquitto password file (run on the broker host).
#
#   sudo scripts/broker-users.sh desktop laptop       # these users (create or rotate)
#   sudo scripts/broker-users.sh coral-admin          # the purge-ghosts admin user
#   sudo scripts/broker-users.sh --delete OLD_USER    # remove a user (the old shared one)
#   sudo scripts/broker-users.sh laptop --reload      # also SIGHUP mosquitto so it re-reads the file
#
# Each generated password is printed ONCE, to the terminal, as `user<TAB>password`. Put it into that
# machine's .env as CORAL_BROKER_USER / CORAL_BROKER_PASS. The script writes passwords nowhere else:
# no log, no state file; it refuses to print when stdout is not a terminal (use --force-stdout to
# override). Rotating a user changes its password, so that machine's corald must be updated and
# restarted. The mosquitto_passwd hashes go into the password file only.
#
# Options: --file PATH (default /etc/mosquitto/coral_passwd), --delete USER (repeatable),
#          --reload, --force-stdout.
# Env: MOSQUITTO_PASSWD overrides the mosquitto_passwd binary (tests).
#
# Note: mosquitto_passwd has no stdin mode, so a password is briefly visible in this host's process
# list (argv) while that one user is written. Acceptable on a single-user host; do not run this on a
# shared one.
set -euo pipefail

PASSWD_FILE=/etc/mosquitto/coral_passwd
PASSWD_BIN=${MOSQUITTO_PASSWD:-mosquitto_passwd}
reload=0
force_stdout=0
file_given=0
users=()
deletes=()

die() { echo "broker-users: $*" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --file) [ $# -ge 2 ] || die "--file needs a path"; PASSWD_FILE=$2; file_given=1; shift 2 ;;
    --delete) [ $# -ge 2 ] || die "--delete needs a user"; deletes+=("$2"); shift 2 ;;
    --reload) reload=1; shift ;;
    --force-stdout) force_stdout=1; shift ;;
    -h|--help) sed -n '2,21p' "$0"; exit 0 ;;
    -*) die "unknown option $1" ;;
    *) users+=("$1"); shift ;;
  esac
done
if [ ${#users[@]} -eq 0 ] && [ ${#deletes[@]} -eq 0 ]; then die "name at least one user, or --delete one (see --help)"; fi

valid_user() { [[ "$1" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] && [ "${#1}" -le 64 ]; }
for u in "${users[@]}" "${deletes[@]}"; do
  valid_user "$u" || die "invalid user name '$u' (letters, digits, . _ - ; must start alphanumeric)"
done

if [ ${#users[@]} -gt 0 ] && [ "$force_stdout" -eq 0 ] && [ ! -t 1 ]; then
  die "stdout is not a terminal; passwords are printed once and must not be captured. Use --force-stdout if you mean it."
fi
command -v "$PASSWD_BIN" >/dev/null 2>&1 || [ -x "$PASSWD_BIN" ] || die "$PASSWD_BIN not found"
if [ "$file_given" -eq 0 ] && [ "$(id -u)" -ne 0 ]; then die "run as root (sudo) to edit $PASSWD_FILE"; fi

# Work on a private copy, install it atomically at the end. Passwords never touch disk in clear.
umask 077
tmp=$(mktemp "${TMPDIR:-/tmp}/coral-passwd.XXXXXX")
trap 'rm -f "$tmp"' EXIT
if [ -e "$PASSWD_FILE" ]; then cp "$PASSWD_FILE" "$tmp"; else : > "$tmp"; fi

for u in "${deletes[@]}"; do
  if grep -q "^${u}:" "$tmp"; then
    "$PASSWD_BIN" -D "$tmp" "$u"
    echo "deleted user $u" >&2
  else
    echo "user $u not present; nothing to delete" >&2
  fi
done

out=()
for u in "${users[@]}"; do
  pass=$(openssl rand -hex 24)
  if grep -q "^${u}:" "$tmp"; then action=rotated; else action=created; fi
  "$PASSWD_BIN" -b "$tmp" "$u" "$pass" >/dev/null
  echo "$action user $u" >&2
  out+=("$u"$'\t'"$pass")
done

if [ "$file_given" -eq 1 ]; then
  cp "$tmp" "$PASSWD_FILE"
else
  install -m 640 -o root -g mosquitto "$tmp" "$PASSWD_FILE"
fi
echo "wrote $PASSWD_FILE" >&2

if [ "$reload" -eq 1 ]; then
  systemctl reload mosquitto
  echo "mosquitto reloaded" >&2
fi

if [ ${#out[@]} -gt 0 ]; then
  echo "--- passwords (shown once; put each into that machine's .env as CORAL_BROKER_PASS) ---" >&2
  printf '%s\n' "${out[@]}"
fi
