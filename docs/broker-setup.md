# Broker

Coral needs one mosquitto 2.x broker (MQTT 5). Every corald connects to it. Run your own broker for
your own machines: everyone on a broker can start agents on the other machines
(see [Security](../README.md#security)).

## One machine only

Install mosquitto and leave its configuration alone:

- Windows: `winget install EclipseFoundation.Mosquitto`, then `Start-Service mosquitto` in an
  administrator PowerShell. The service also starts with Windows.
- Debian, Ubuntu and Raspberry Pi OS: `sudo apt install mosquitto`. The service starts by itself.

A mosquitto without any configuration listens on `127.0.0.1:1883` and asks for no login. That is
enough for one machine, and the defaults in `.env.example` fit it. Skip the rest of this page.

## Several machines

Use a Linux host that is always on, for example a Raspberry Pi. These steps are for Debian, where
`apt install mosquitto` gives you `mosquitto.service`.

| Repo file | Path on the broker host | Mode |
|---|---|---|
| `mosquitto/coral.conf` | `/etc/mosquitto/conf.d/coral.conf` | `root:root 644` |
| `mosquitto/coral.acl` | `/etc/mosquitto/coral.acl` | `root:mosquitto 640` |
| not in git | `/etc/mosquitto/coral_passwd` | `root:mosquitto 640` |

`/etc/mosquitto/mosquitto.conf` is the distro file. It sets the persistence (`/var/lib/mosquitto/`) and
the log (`/var/log/mosquitto/mosquitto.log`), and loads every `*.conf` in `conf.d`.

`coral.conf` listens on all interfaces, with a login and without TLS. Keep port 1883 inside your home
network or a VPN. Never forward it from the internet.

In a checkout of this repo on the broker host:

1. Create one user per machine. Use each machine's `CORAL_MACHINE` as the name:
   `sudo scripts/broker-users.sh desktop laptop pi`. It prints each password once.
2. Install the config and the ACL:

   ```
   sudo install -m 644 -o root -g root mosquitto/coral.conf /etc/mosquitto/conf.d/coral.conf
   sudo install -m 640 -o root -g mosquitto mosquitto/coral.acl /etc/mosquitto/coral.acl
   sudo systemctl restart mosquitto
   systemctl status mosquitto --no-pager
   ```

3. On each machine, set `CORAL_BROKER_URL=mqtt://<broker host>:1883`, `CORAL_BROKER_USER` and
   `CORAL_BROKER_PASS` in `.env`, and restart corald.

For a later change of the config, first keep a backup outside `conf.d`, because mosquitto loads every
`*.conf` in it. A restart drops all connections; each corald reconnects and shows itself online again.
Then check `coral graph`, and one request in each direction between two machines.

A change of the topic layout needs the new corald on all machines at once, before the new ACL. Old and
new code cannot exchange requests, so a rollback also covers all machines.

## Users and ACL

One broker user per machine. **The user name is the machine's `CORAL_MACHINE`.** Two more users are
optional:

- `coral-collector`: reads `coral/v2/#`, for a viewer that shows the whole bus.
- `coral-admin`: reads and writes `coral/v2/#`, for `scripts/purge-ghosts.mjs`. Create it when a purge is
  due. Its password goes only into the shell that runs the purge.

What a machine `<me>` may do:

- **Write:** `status/<me>/#`, `dir/<me>/#`, `presence/<me>`, `rich/<me>`, `msg/<any>/<me>`,
  `event/<any>/<id>/<me>`. So the last level of `msg` and `event` proves the publisher.
- **Read:** `status/#`, `dir/#`, `presence/#`, `msg/<me>/+`, `event/<me>/#`. It cannot read requests to
  other machines.

Good to know:

- The rules are `pattern` lines, so they apply to every user. An extra user is an extra machine
  identity. Keep only machines and the two users above in the password file.
- A denied publish never looks like a connection error. QoS 1 gets reason 0x87; QoS 0 is dropped
  silently. A denied subscription is accepted and delivers nothing. If requests vanish after an ACL
  change, read the mosquitto log first.
- A last will on another machine's topic is never delivered.

`test/broker-acl.int.test.ts` checks the real `coral.acl` on a private broker (`127.0.0.1:18831`).

## Operate

- **Add a machine, or rotate its password:** `sudo scripts/broker-users.sh <machine> --reload`. It
  prints the password once, on the terminal only. Put it into that machine's `.env`
  (`CORAL_BROKER_USER`, `CORAL_BROKER_PASS`) and restart its corald. The ACL needs no change.
- **Retire a machine:** stop and disable its corald. While its broker user still works, clear its
  topics with that user:
  `CORAL_BROKER_USER=<machine> CORAL_BROKER_PASS=<password> node scripts/purge-ghosts.mjs --machine <machine> --dry`,
  then without `--dry`. Then run `sudo scripts/broker-users.sh --delete <machine> --reload`.
- **Purge dead `test-*` machines:** `node scripts/purge-ghosts.mjs --dry` with the `coral-admin` user in
  the environment, then without `--dry`. It never touches an online machine.
