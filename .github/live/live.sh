#!/usr/bin/env bash
# live.sh <name> <app binary> <hc> <integrations/herdr dir> <sandbox-input.py>: one window, colby layout, real pointer.
set -uo pipefail
name=$1 app=$2 hc=$3 layer=$4 input=$5 root=/tmp/h-$1 out=$PWD/shots
mkdir -p "$root"/{home/mods,home/layouts,user,bin,run} "$out"; chmod 700 "$root/run"
ln -s "$hc" "$root/bin/hc"; cp -r "$layer"/mods/* "$root/home/mods/"; cp "$layer/layouts/colby.json" "$root/home/layouts/"
echo '{"frame.welcomed": true}' > "$root/home/shared.json"
export HC_SESSION=h-$name HERDR_APP_HOME=$root/home XDG_STATE_HOME=$root/state HERDR_APP_NO_SOUND=1 HERDR_APP_NO_UPDATE=1 XDG_RUNTIME_DIR=$root/run HOME=$root/user PATH=$root/bin:$PATH
weston --backend=headless --xwayland --socket=$name --width=1400 --height=900 --log=$root/weston.log >/dev/null 2>&1 &
for _ in $(seq 60); do d=$(grep -o 'on display :[0-9]*' "$root/weston.log" 2>/dev/null | grep -o ':[0-9]*$') && break; sleep 0.1; done
export DISPLAY=$d WAYLAND_DISPLAY=
"$app" >"$root/app.log" 2>&1 </dev/null & pid=$!
up=; for _ in $(seq 12); do timeout 4 "$app" status >/dev/null 2>&1 && { up=1; break; }; sleep 0.5; done
if [ -z "$up" ]; then
  echo "[$name] no answer"; cat "$root/app.log"; ps axo pid,ppid,stat,wchan:30,args | grep -E "herdr|hc |weston|Xway" | grep -v grep
  sudo cat /proc/$pid/stack /proc/$pid/syscall 2>/dev/null; timeout 5 hc --version; timeout 5 hc ls; import -window Herdr "$out/$name-stuck.png"; exit 1
fi
echo "[$name] up after ${SECONDS}s"
act() { "$app" do "$@" >/dev/null || echo "[$name] failed: $*"; sleep 1; }
st() { "$app" status; }
seqn() { python3 "$input" sequence "$1"; }
shot() { import -window Herdr "$out/$name-$1.png"; }
act space.new '{"name":"live","tab":"first","argv":["sh"]}'
act layout.switch '{"name":"colby"}'; sleep 2
read -r W H < <(xwininfo -name Herdr | awk '/Width/{w=$2}/Height/{print w,$2}')
echo "[$name] window ${W}x$H, status: $(st | jq -c '{layout,errors}')"
cx=$(((268 + W - 8) / 2)); cy=62
grip() { # pixels that change at the header's centre when the pointer is on the header
  seqn "[[\"move\",700,500,$((cx-160)),600]]"; sleep 0.6; import -window Herdr -crop 28x18+$((cx-14))+$((cy-9)) +repage "$root/a.png"
  seqn "[[\"move\",$((cx-160)),600,$((cx-160)),$cy]]"; sleep 0.6; import -window Herdr -crop 28x18+$((cx-14))+$((cy-9)) +repage "$root/b.png"
  shot "$1"; compare -metric AE "$root/a.png" "$root/b.png" null: 2>&1; echo
}
act space.new '{"name":"other","argv":["sh"]}'
"$app" ls > "$root/ls.json"; echo "[$name] ls: $(jq -c . "$root/ls.json" | cut -c1-700)"
echo "[$name] only tab of its space, grip pixels: $(grip lone-only-tab)"
act tab.new '{"name":"second","argv":["sh"]}'
echo "[$name] lone pane beside another tab, grip pixels: $(grip lone-two-tabs)"
panes() { "$app" ls | jq -c '[.. | objects | select(has("tabs")) | .tabs[] | {name, n: ([.. | objects | select(has("pane") or has("terminal"))] | length)}]'; }
echo "[$name] before drag: $(panes)"
seqn "[[\"move\",$cx,300,$cx,$cy],[\"sleep\",0.4],[\"press\"],[\"move\",$cx,$cy,320,30],[\"sleep\",0.9],[\"move\",320,30,300,480],[\"sleep\",0.4]]"
shot dragging
seqn "[[\"move\",320,470,300,480],[\"lift\"]]"; sleep 1; shot dropped
echo "[$name] after drag: $(panes)"
for i in $(seq 14); do "$app" do tab.new "{\"name\":\"tab number $i\",\"argv\":[\"sh\"]}" >/dev/null; done; sleep 2
shot many-tabs
echo "[$name] end errors: $(st | jq -c .errors)"; grep -iE "failed to load|did not load|panicked" "$root/app.log" | head -5
kill $pid; hc server stop >/dev/null 2>&1; exit 0
