#!/usr/bin/env bash
# Start all 4 ADAS nodes in a 2x2 tmux dashboard:
#   +---------+-----------+
#   |  Nexus  | Architect |
#   +---------+-----------+
#   |  Forge  |  Sentry   |
#   +---------+-----------+
SESSION="adas"
DIR="$(cd "$(dirname "$0")" && pwd)"
tmux kill-session -t $SESSION 2>/dev/null || true

# Address panes by id (not index) so the splits can't hit the wrong pane as indexes shift
NEXUS=$(tmux new-session -d -P -F '#{pane_id}' -s $SESSION -n "dashboard" -c "$DIR" "python3 ./nexus.py")
ARCHITECT=$(tmux split-window -h -P -F '#{pane_id}' -t "$NEXUS" -c "$DIR" "python3 ./architect.py")
FORGE=$(tmux split-window -v -P -F '#{pane_id}' -t "$NEXUS" -c "$DIR" "python3 ./forge.py")
SENTRY=$(tmux split-window -v -P -F '#{pane_id}' -t "$ARCHITECT" -c "$DIR" "python3 ./sentry.py")

# Label panes and leave the cursor in Nexus, where you type
tmux set-option -t $SESSION pane-border-status top
tmux select-pane -t "$NEXUS" -T "Nexus"
tmux select-pane -t "$ARCHITECT" -T "Architect"
tmux select-pane -t "$FORGE" -T "Forge"
tmux select-pane -t "$SENTRY" -T "Sentry"
tmux select-pane -t "$NEXUS"

echo "ADAS 4-node dashboard launched in tmux session '$SESSION'."
echo "Dashboard: http://127.0.0.1:${NEXUS_PORT:-8001}"
echo "Terminal logs: tmux attach -t $SESSION"
