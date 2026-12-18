#!/bin/sh
# The smallest useful launcher for aether-exec.toml: it says which thrall it starts and as what argv,
# then execs it. A real one would confine itself here (a user, a sandbox profile) before the exec.
#
# The lord runs it as `launcher.sh -- <argv of the thrall>`. The "--" ends the launcher's own
# options: what follows is the thrall's and must not be read as one.
if [ "$1" != "--" ]; then
  echo "usage: launcher.sh -- program [argument...]" >&2
  exit 2
fi
shift

# The name of a child started at runtime is chosen by the thrall that asked for it, so a launcher that
# picks a profile by name keeps those apart. The lord marks them with AETHER_DYNAMIC=1.
if [ "$AETHER_DYNAMIC" = 1 ]; then
  profile="runtime child"
else
  profile="manifest thrall"
fi
echo "launcher: starting $AETHER_NAME of app $AETHER_APP ($profile): $*" >&2

# exec keeps the PID: the process the lord supervises becomes the thrall itself.
exec "$@"
