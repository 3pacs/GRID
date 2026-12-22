# shellcheck shell=bash
# Load the GRID .env into the calling shell. Source it, don't run it:
#   . "$GITHUB_WORKSPACE/scripts/source_grid_env.sh" [extra candidate ...]
#
# The first file that exists wins, in the order below, and every name it sets
# is exported. Only its path is printed. With no file there, nothing is loaded
# and nothing fails, so the caller's own error is the one that shows.
#
# One list for the workflow steps on grid-svr that need it (deploy.yml,
# dad-smoke.yml, ops-exec.yml, ops-bringup.yml), which each had a copy. A
# sourced file and not a composite action: an action runs in a shell of its
# own and could only hand the values on through $GITHUB_ENV, and the runner
# prints those in the log of every later step. This repository's logs are
# public. tests/test_source_grid_env.py keeps the copies out.
for grid_env_file in \
  /data/grid_v4/grid_release/.env \
  /home/grid/grid_v4/grid_repo/.env \
  /home/grid/grid_v4/grid_repo/grid/.env \
  "$@"; do
  if [ -f "$grid_env_file" ]; then
    set -a; . "$grid_env_file"; set +a
    echo "(env sourced from $grid_env_file)"
    break
  fi
done
unset grid_env_file
