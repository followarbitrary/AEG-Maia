#!/bin/sh
# Linux HTTP/1 proxy upload with per-worker connection and CPU accounting.
# Run from repo root. DIR contains load, cert.pem and the Maia executables.
# Usage: sh tools/http-load/pinned-upload.sh DIR RESULT ROUNDS SECONDS ORIGIN A B
# Set WORKERS=1 for a control with no competing accepts on either listener.
# Set SAMPLE_MEMORY=1 for a separate run sampling the proxy workers' smaps.
set -eu
[ "$#" -eq 7 ] || { echo "usage: $0 DIR RESULT ROUNDS SECONDS ORIGIN A B" >&2; exit 2; }
src=$(cd "$1" && pwd)
out=$src/$2.csv
rounds=$3
seconds=$4
origin_bin=$5
a=$6
b=$7
workers=${WORKERS:-2}
case "$workers" in 1|2) ;; *) echo "expected WORKERS=1 or WORKERS=2" >&2; exit 2 ;; esac
[ "$rounds" -gt 0 ] && [ "$seconds" -gt 0 ] || exit 2
[ ! -e "$out" ] || { echo "$out exists" >&2; exit 1; }
memory=
if [ "${SAMPLE_MEMORY:-0}" = 1 ]; then
    memory=$src/$2-memory.csv
    [ ! -e "$memory" ] || { echo "$memory exists" >&2; exit 1; }
    echo 'round,slot,version,sample,private_kib,rss_kib,pss_kib' > "$memory"
fi
tmp=$(mktemp -d "${TMPDIR:-/tmp}/maia-upload.XXXXXX")
tmp=$(cd "$tmp" && pwd)
cd "$tmp"
active=
origin=
client=
stop() {
    if [ -n "$1" ]; then
        kill -TERM "$1" 2>/dev/null || :
        wait "$1" || :
    fi
}
cleanup() {
    stop "$client"
    stop "$active"
    stop "$origin"
    cd /
    case "$tmp" in */maia-upload.??????) rm -rf -- "$tmp" ;; esac
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
cp "$src/load" "$src/cert.pem" .
cp "$src/$origin_bin" upstream
cp "$src/$a" A
cp "$src/$b" B
chmod +x load upstream A B
mkdir origin
export GOMAXPROCS=3
cat > maia.toml <<TOML
[process]
workers = $workers
[modules.http]
listen = ["127.0.0.1:9843"]
access_log = false
keep_alive = true
keep_alive_max_requests = 0
proxy_pool_max_idle = 128
[[modules.http.routes]]
path = "/bench"
method = "POST"
proxy_pass = "127.0.0.1:9844"
TOML
sed -e 's/9843/9844/' -e 's/^proxy_pass.*$/body="ok"/' maia.toml > origin/maia.toml
# Legacy default builds would otherwise compete for Echo's TCP port 8080.
# Probe each assembly separately because HTTP-only builds reject Echo settings.
printf '[modules.echo]\nlisten = []\n' > echo.toml
for app in upstream A B; do
    if [ "$app" = upstream ]; then
        config=origin/maia.toml
    else
        config="$app.toml"
        cp maia.toml "$config"
    fi
    if "./$app" check -c echo.toml >check.log 2>&1; then
        cat echo.toml >> "$config"
    elif ! grep -q 'unknown module "echo"' check.log; then
        cat check.log >&2
        exit 1
    fi
done
sample_memory() {
    # Sum simultaneous worker snapshots, excluding master, client and origin.
    set -- "/proc/$1/smaps_rollup" "/proc/$2/smaps_rollup"
    if [ "$workers" = 1 ]; then set -- "$1"; fi
    snapshot=$(awk '
        $1=="Private_Clean:" || $1=="Private_Dirty:" {priv+=$2}
        $1=="Rss:" {rss+=$2}
        $1=="Pss:" {pss+=$2}
        END {if (!rss || !pss) exit 1; print priv "," rss "," pss}' "$@")
    echo "$i,$slot,$version,$((tries / 16)),$snapshot" >> "$memory"
}
await_line() {
    tries=0
    until grep -q "$1" "$2"; do
        tries=$((tries + 1))
        if [ "$tries" -gt $((2000 + seconds * 200)) ] || ! kill -0 "$3" 2>/dev/null; then
            cat "$2" >&2
            exit 1
        fi
        if [ -n "$memory" ] && [ "$1" = '^done$' ] && [ "$((tries % 16))" = 0 ]; then
            sample_memory $px
        fi
        sleep .005
    done
}
bind_pair() {
    p=$1
    c1=$2
    c2=$3
    set -- $(cat "/proc/$p/task/$p/children")
    [ "$#" -eq "$workers" ] || exit 1
    taskset -apc "$c1" "$1" >/dev/null
    if [ "$workers" -eq 1 ]; then echo "$1 0"; return; fi
    taskset -apc "$c2" "$2" >/dev/null
    echo "$1 $2"
}
# Join sockets by the ephemeral port of the upstream TCP connection.
distribution() {
    for pid in "$@"; do
        if [ "$pid" = 0 ]; then continue; fi
        ls -l "/proc/$pid/fd" | awk -v id="$pid" '/socket:\[/ {gsub(/[^0-9]/,"",$NF); print $NF,id}'
    done > owners
    awk -v p="$1" -v q="$2" -v u="$3" -v v="$4" '
        NR==FNR {who[$1]=$2; next}
        $4=="01" && ($10 in who) {
            id=who[$10]
            if ($2=="0100007F:2673") down[id]++
            if ($2=="0100007F:2674") server[$3]=id
            if ($3=="0100007F:2674") peer[$2]=id
        }
        END {
            for (port in peer) {
                if (!(port in server)) exit 1
                matrix[peer[port],server[port]]++
            }
            if (down[p]+down[q] != 64) exit 1
            printf "%d,%d,%d,%d,%d,%d",down[p],down[q],matrix[p,u],matrix[p,v],matrix[q,u],matrix[q,v]
        }' owners /proc/net/tcp
}
ticks() {
    for pid in "$@"; do
        if [ "$pid" = 0 ]; then echo 0; continue; fi
        awk '{print $14+$15}' "/proc/$pid/stat"
    done
}
echo 'round,slot,version,origin,seconds,clients0,clients1,p0u0,p0u1,p1u0,p1u1,proxy0_ticks,proxy1_ticks,origin0_ticks,origin1_ticks,client_ticks,within,errors,p50_us,p99_us,rps' > "$out"
mkfifo start
exec 3<>start
i=1
while [ "$i" -le "$rounds" ]; do
    : > origin.log
    (cd origin && exec taskset -c 6,8 ../upstream run) > origin.log 2>&1 &
    origin=$!
    await_line 'active generation=1' origin.log "$origin"
    up=$(bind_pair "$origin" 6 8)
    order="A B"
    if [ "$((i % 2))" = 0 ]; then order="B A"; fi
    for slot in $order; do
        if [ "$slot" = A ]; then version=$a; else version=$b; fi
        : > server.log
        taskset -c 2,4 "./$slot" run -c "$slot.toml" > server.log 2>&1 &
        active=$!
        await_line 'active generation=1' server.log "$active"
        px=$(bind_pair "$active" 2 4)
        : > client.log
        taskset -c 10,12,14 ./load -c 64 -warmup 600ms -duration "${seconds}s" -upload-bytes 65536 <&3 > client.log 2>&1 &
        client=$!
        await_line '^ready$' client.log "$client"
        split=$(distribution $px $up)
        ticks $px $up "$client" > t0
        echo go >&3
        await_line '^done$' client.log "$client"
        ticks $px $up "$client" > t1
        cost=$(awk 'NR==FNR {a[NR]=$1;next} {printf "%s%d",FNR==1?"":",",$1-a[FNR]}' t0 t1)
        echo go >&3
        wait "$client" || { cat client.log >&2; exit 1; }
        client=
        result=$(tail -1 client.log | awk -F '[,:{}]' '{
             for(j=1;j<NF;j++) v[$j]=$(j+1)
             if(v["\"errors\""]!="0" || !(v["\"within\""]>0))exit 1
             print v["\"within\""] "," v["\"errors\""] "," v["\"p50_us\""] "," v["\"p99_us\""] "," v["\"rps\""]
        }')
        echo "$i,$slot,$version,$origin_bin,$seconds,$split,$cost,$result" | tee -a "$out"
        stop "$active"
        active=
    done
    stop "$origin"
    origin=
    i=$((i + 1))
done
