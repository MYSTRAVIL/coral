"""Coral session notifier (Hermes plugin).

On each turn (``post_llm_call``) and at session boundaries (``on_session_finalize`` /
``on_session_reset``), tell the local corald to reconcile this Hermes session so live
human-interactive sessions show up in the coral graph as ``machine/hermes/@<id>``.

Dumb by design: it only sends the session id; ALL policy + auth live in corald, which fetches
the session's metadata and decides whether to publish or clear it. The POST runs on a daemon
thread with a short timeout so it can never delay or fail a Hermes turn. Set CORAL_PLUGIN_DEBUG=1
to append diagnostics to ~/.coral/plugin.log.

Install: copy this directory to ``~/.hermes/plugins/coral-session-notify`` and
``hermes plugins enable coral-session-notify``, then restart the gateway.
"""
import json
import os
import threading
import urllib.request

_CORALD = os.environ.get("CORAL_HTTP", "http://127.0.0.1:7370").rstrip("/") + "/hermes-session-event"
_DEBUG = os.environ.get("CORAL_PLUGIN_DEBUG")


def _log(msg):
    if not _DEBUG:
        return
    try:
        with open(os.path.expanduser("~/.coral/plugin.log"), "a") as fh:
            fh.write(msg + "\n")
    except Exception:
        pass


def _notify(session_id):
    if not session_id:
        return

    def _post():
        try:
            data = json.dumps({"session": session_id}).encode("utf-8")
            req = urllib.request.Request(
                _CORALD, data=data, headers={"Content-Type": "application/json"}, method="POST",
            )
            urllib.request.urlopen(req, timeout=3).read()
            _log(f"posted session={session_id}")
        except Exception as exc:
            _log(f"post failed session={session_id}: {exc}")

    threading.Thread(target=_post, daemon=True).start()


def _on_event(**kwargs):
    _notify(kwargs.get("session_id"))


def register(ctx):
    ctx.register_hook("post_llm_call", _on_event)
    ctx.register_hook("on_session_finalize", _on_event)
    ctx.register_hook("on_session_reset", _on_event)
