#!/usr/bin/env bash
# End-to-end drill against a running gateway (docker compose or local uvicorn).
#
#   ./scripts/demo.sh                      # defaults to http://127.0.0.1:8000
#   ./scripts/demo.sh http://127.0.0.1:18000
#
# Uses the compose service names backend-a / backend-b / backend-c by default.
# When pointing at a locally started gateway, pass the addresses via
# DRILL_A / DRILL_B / DRILL_C so the slice documents match what the gateway
# can reach.
set -euo pipefail

BASE="${1:-http://127.0.0.1:8000}"
A="${DRILL_A:-http://backend-a:9000}"
B="${DRILL_B:-http://backend-b:9000}"
C="${DRILL_C:-http://backend-c:9000}"
WARMUP_WAIT="${DRILL_DEMO_WARMUP_WAIT:-2.1}"
WINDOW_WAIT="${DRILL_DEMO_WINDOW_WAIT:-6.1}"
JQ="${JQ:-jq}"

command -v curl >/dev/null || { echo "curl is required" >&2; exit 1; }
command -v "$JQ" >/dev/null || { echo "jq is required" >&2; exit 1; }

pass() { printf '  \033[32mPASS\033[0m %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$1" >&2; exit 1; }
section() { printf '\n\033[1m== %s ==\033[0m\n' "$1"; }
post() {
  local body="${2:-}"
  [ -n "$body" ] || body='{}'
  curl -fsS -X POST "$BASE$1" -H 'content-type: application/json' -d "$body"
}
get() { curl -fsS "$BASE$1"; }
# Poll GET / until a 2xx selection comes back; a warm-up 503 means "wait the
# advertised interval and retry", mirroring what a real caller would do.
poll_selected() {
  for _ in 1 2 3 4 5 6; do
    body=$(curl -sS -w '\n%{http_code}' "$BASE/")
    code=$(printf '%s' "$body" | tail -n1)
    payload=$(printf '%s' "$body" | sed '$d')
    if [ "$code" = "200" ]; then
      printf '%s' "$payload" | "$JQ" -r .selected
      return 0
    fi
    if [ "$code" = "503" ] && printf '%s' "$payload" | "$JQ" -e '.code == "all_warming"' >/dev/null; then
      sleep "$WARMUP_WAIT"
      continue
    fi
    return 1
  done
  return 1
}

section "0. 健康检查"
get /healthz | "$JQ" -e '.status == "ok"' >/dev/null || fail "gateway unhealthy"
pass "gateway healthy"

section "1. 重置并载入双后端分片（两地址同时进入预热）"
post /admin/reset "{\"slices\":[{\"name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true},{\"address\":\"$B\",\"ready\":true}]}]}" >/dev/null
ready=$(get /status | "$JQ" -c '.ready_addresses')
[ "$ready" = "[\"$A\",\"$B\"]" ] || fail "unexpected ready set: $ready"
get /status | "$JQ" -e --arg a "$A" '.warmup.addresses[$a].warming == true' >/dev/null || fail "A should be warming"
pass "就绪地址 = $ready，均在预热窗口内"

section "2. 预热选路：每地址先免费接一次，再选需等 2 秒间隔"
[ "$(get / | "$JQ" -r .selected)" = "$A" ] || fail "first free pick should be A"
[ "$(get / | "$JQ" -r .selected)" = "$B" ] || fail "second free pick should be B"
code=$(curl -sS -o /tmp/demo-warm.json -w '%{http_code}' "$BASE/")
[ "$code" = "503" ] || fail "expected 503 while both warm, got $code"
"$JQ" -e '.code == "all_warming" and .retry_after_seconds > 0' /tmp/demo-warm.json >/dev/null \
  || fail "wrong warm 503 body"
retry_header=$(curl -sS -D - -o /dev/null "$BASE/" | tr -d '\r' | awk -F': ' 'tolower($1)=="retry-after"{print $2}')
[ "$retry_header" = "2" ] || fail "Retry-After header should be 2, got $retry_header"
pass "第三次轮询 503 all_warming，Retry-After: 2"

sleep "$WARMUP_WAIT"  # 等过 2 秒间隔
[ "$(get / | "$JQ" -r .selected)" = "$A" ] || fail "A should be selectable after the interval"
sleep "$WARMUP_WAIT"
[ "$(get / | "$JQ" -r .selected)" = "$B" ] || fail "B should be selectable after the interval"
pass "间隔过后 A、B 依次恢复接流"

section "3. 预热窗口结束（6 秒），回到普通轮询"
sleep "$WINDOW_WAIT"
mapfile -t hits < <(for _ in 1 2 3 4; do poll_selected; done)
[ "${hits[0]}" = "$A" ] && [ "${hits[1]}" = "$B" ] && [ "${hits[2]}" = "$A" ] && [ "${hits[3]}" = "$B" ] \
  || fail "round robin order was ${hits[*]}"
get /status | "$JQ" -e --arg a "$A" '.warmup.addresses[$a].warming == false' >/dev/null || fail "A should be warm now"
pass "窗口结束后顺序 ${hits[*]}"

section "4. 迁片：A 暂时同时出现在两片，轮询中仍只算一次"
sid=$(post /subscription | "$JQ" -r .session_id)
post "/subscription/$sid/events" "{\"events\":[
  {\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true},{\"address\":\"$B\",\"ready\":true}]},
  {\"kind\":\"upsert\",\"slice_name\":\"demo-slice-b\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true}]}]}" >/dev/null
sources=$(get /status | "$JQ" -r --arg a "$A" '.address_sources[$a] | length')
[ "$sources" = "2" ] || fail "expected A in 2 slices, got $sources"
mapfile -t hits < <(for _ in 1 2 3 4 5 6; do poll_selected; done)
count_a=$(printf '%s\n' "${hits[@]}" | grep -cF "$A" || true)
count_b=$(printf '%s\n' "${hits[@]}" | grep -cF "$B" || true)
[ "$count_a" = "3" ] && [ "$count_b" = "3" ] || fail "expected 3/3 split, got A=$count_a B=$count_b"
pass "A 出现在两片，6 次轮询 A/B = 3/3"

section "5. 就绪判断是各分片的 OR：仅一片说 A 就绪，A 仍接流量"
post "/subscription/$sid/events" "{\"events\":[
  {\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":false},{\"address\":\"$B\",\"ready\":false}]},
  {\"kind\":\"upsert\",\"slice_name\":\"demo-slice-b\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true}]}]}" >/dev/null
# A 始终至少被一片标为就绪，因此预热状态延续而不是重新开始；等过 2 秒间隔后可接流，
# 此时距窗口起点早已超过 6 秒，预热也已结束。
sleep "$WARMUP_WAIT"
selected=$(poll_selected)
[ "$selected" = "$A" ] || fail "expected $A, got $selected"
get /status | "$JQ" -e --arg a "$A" '.warmup.addresses[$a].warming == false' >/dev/null || fail "A should keep its warm state"
pass "仅 demo-slice-b 标 A 就绪，转发仍选中 $A（就绪未中断，预热延续）"

section "6. 无就绪地址 -> 503 no_ready_endpoint"
post "/subscription/$sid/events" '{"events":[{"kind":"delete","slice_name":"demo-slice-b"}]}' >/dev/null
post "/subscription/$sid/events" "{\"events\":[{\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":false},{\"address\":\"$B\",\"ready\":false}]}]}" >/dev/null
code=$(curl -sS -o /tmp/demo-503.json -w '%{http_code}' "$BASE/")
[ "$code" = "503" ] || fail "expected 503, got $code"
"$JQ" -e '.code == "no_ready_endpoint"' /tmp/demo-503.json >/dev/null || fail "wrong 503 body"
pass "返回 503 no_ready_endpoint"

section "7. 失去就绪的地址恢复后重新预热（即使期间没有请求）"
post "/subscription/$sid/events" "{\"events\":[{\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true}]}]}" >/dev/null
get /status | "$JQ" -e --arg a "$A" '.warmup.addresses[$a].warming == true' >/dev/null || fail "A should warm again"
[ "$(poll_selected)" = "$A" ] || fail "recovery failed"
pass "A 恢复就绪后重新预热并恢复转发"

section "8. 断线后迟到事件被拒绝且不影响转发表"
curl -fsS -X DELETE "$BASE/subscription/$sid" >/dev/null
late_code=$(curl -sS -o /tmp/demo-late.json -w '%{http_code}' -X POST "$BASE/subscription/$sid/events" \
  -H 'content-type: application/json' \
  -d "{\"events\":[{\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$B\",\"ready\":true}]}]}")
[ "$late_code" = "409" ] || fail "expected 409 for late event, got $late_code"
[ "$(get /status | "$JQ" -r '.ready_addresses[0]')" = "$A" ] || fail "late event changed table"
pass "迟到事件 409，分片表仍是 A"

section "9. 分批全量重列：收齐前用旧表，收齐后一次换表；持续就绪的 A 预热不重置"
rid=$(post /resync '{"total_batches":2,"note":"断线后全量重列"}' | "$JQ" -r .resync_id)
# 故意乱序：先交第 1 批
out=$(post "/resync/$rid/batches" "{\"batch_index\":1,\"slices\":[{\"name\":\"new-b\",\"endpoints\":[{\"address\":\"$B\",\"ready\":true}]}]}")
echo "$out" | "$JQ" -e '.complete == false and (.missing_batches == [0])' >/dev/null || fail "batch 1 should be incomplete"
[ "$(get /status | "$JQ" -c '.ready_addresses')" = "[\"$A\"]" ] || fail "should keep old table while relist pending"
sleep "$WARMUP_WAIT"  # A 上次刚被选中，等过预热间隔再验证旧表仍可转发
[ "$(poll_selected)" = "$A" ] || fail "should still forward with old table"
pass "1/2 到齐，仍用旧表转发 A"

post "/resync/$rid/batches" "{\"batch_index\":0,\"slices\":[{\"name\":\"new-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true}]}]}" >/dev/null
gen_after=$(get /status | "$JQ" -r .generation)
[ "$(get /status | "$JQ" -c '.ready_addresses')" = "[\"$A\",\"$B\"]" ] || fail "new table not installed"
[ "$(get /status | "$JQ" -r '.pending_resync')" = "null" ] || fail "pending resync should be cleared"
# A 重列前后一直就绪：预热历史保留（最近选中时间不为空）；B 是新就绪，免费一次未用。
get /status | "$JQ" -e --arg a "$A" '.warmup.addresses[$a].last_selected_seconds_ago != null' >/dev/null \
  || fail "A warm-up history should survive the re-list"
get /status | "$JQ" -e --arg b "$B" '.warmup.addresses[$b].selectable_now == true' >/dev/null \
  || fail "freshly listed B should have its free pick"
pass "2/2 到齐，新表 A/B，generation=$gen_after；A 预热延续、B 新预热"

section "10. 滚动加入新后端 $C：预热中先免费接一次，冷却时被轮询跳过"
sid2=$(post /subscription | "$JQ" -r .session_id)
post "/subscription/$sid2/events" "{\"events\":[{\"kind\":\"upsert\",\"slice_name\":\"new-c\",\"endpoints\":[{\"address\":\"$C\",\"ready\":true}]}]}" >/dev/null
get /status | "$JQ" -e --arg c "$C" '.warmup.addresses[$c].warming == true' >/dev/null || fail "C should be warming"
# 先等过 A/B 可能残留的预热间隔，保证它们都可接流；此时 C 仍在 6 秒预热窗口内。
sleep "$WARMUP_WAIT"
# A/B 已热、无间隔限制；连续轮询一轮，三个地址各被选中一次（起点取决于游标），
# 其中新加入的 C 凭预热免费名额接流一次。
mapfile -t hits < <(for _ in 1 2 3; do get / | "$JQ" -r .selected; done)
printf '%s\n' "${hits[@]}" | sort > /tmp/drillrun/hits.sorted
printf '%s\n%s\n%s\n' "$A" "$B" "$C" | sort > /tmp/drillrun/want.sorted
cmp -s /tmp/drillrun/hits.sorted /tmp/drillrun/want.sorted || fail "one rotation should cover A/B/C, got ${hits[*]}"
# C 刚被选中（毫秒级连续轮询），立即查看应处于冷却中。
get /status | "$JQ" -e --arg c "$C" '.warmup.addresses[$c].selectable_now == false' >/dev/null \
  || fail "C should be cooling right after its pick"
# 紧接着的轮询：三个地址都刚被选中过，先收到 all_warming 503（证明间隔生效）。
warm_code=$(curl -sS -o /tmp/demo-skip.json -w '%{http_code}' "$BASE/")
[ "$warm_code" = "503" ] || fail "expected a warm-up 503 right after the rotation, got $warm_code"
"$JQ" -e '.code == "all_warming"' /tmp/demo-skip.json >/dev/null || fail "wrong 503 body"
# 等过 2 秒间隔：A/B 恢复接流；而 C 在同一时刻才刚解冻，接下来的两次轮询
# 按游标先落在 A、B 上，C 仍被排在后面。
sleep "$WARMUP_WAIT"
mapfile -t hits < <(for _ in 1 2; do get / | "$JQ" -r .selected; done)
printf '%s\n' "${hits[@]}" | grep -qF "$C" && fail "cooling C should be skipped, got ${hits[*]}"
printf '%s\n%s\n' "$A" "$B" | sort > /tmp/drillrun/want.sorted
printf '%s\n' "${hits[@]}" | sort > /tmp/drillrun/hits.sorted
cmp -s /tmp/drillrun/hits.sorted /tmp/drillrun/want.sorted || fail "expected A and B while C cools, got ${hits[*]}"
pass "新后端 C 预热接流一次；冷却期间轮询跳过 C，A/B 照常接流"

section "10b. 旧后端滚出后只剩冷却中的 C -> 503 all_warming，间隔过后恢复"
# 先把 A/B 滚出，再让 C 接一次流并立即进入冷却，确保下面的 503 检查没有时间窗口偏差。
post "/subscription/$sid2/events" "{\"events\":[
  {\"kind\":\"upsert\",\"slice_name\":\"new-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":false}]},
  {\"kind\":\"upsert\",\"slice_name\":\"new-b\",\"endpoints\":[{\"address\":\"$B\",\"ready\":false}]}]}" >/dev/null
[ "$(get /status | "$JQ" -c '.ready_addresses')" = "[\"$C\"]" ] || fail "only C should remain ready"
# C 可能刚在上一轮被选过：按 Retry-After 重试直到它接流一次，随后立即进入冷却。
[ "$(poll_selected)" = "$C" ] || fail "C should take a pick on the single-address table"
warm_code=$(curl -sS -o /tmp/demo-c-warm.json -D /tmp/demo-c-warm.hdr -w '%{http_code}' "$BASE/")
[ "$warm_code" = "503" ] || fail "expected 503 while C cools, got $warm_code"
"$JQ" -e '.code == "all_warming" and .retry_after_seconds > 0' /tmp/demo-c-warm.json >/dev/null \
  || fail "wrong all_warming body"
retry_header=$(tr -d '\r' < /tmp/demo-c-warm.hdr | awk -F': ' 'tolower($1)=="retry-after"{print $2}')
[ "$retry_header" = "2" ] || fail "Retry-After should be 2, got $retry_header"
pass "仅余冷却中的 C：503 all_warming，Retry-After: 2"
sleep "$WARMUP_WAIT"  # C 的 2 秒间隔过去
[ "$(poll_selected)" = "$C" ] || fail "C should serve again after the interval"
pass "间隔过后 C 再次接流"

section "11. 未完成的重列可放弃，旧表保持"
curl -fsS -X DELETE "$BASE/subscription/$sid2" >/dev/null
before=$(get /status | "$JQ" -c '.ready_addresses')
rid2=$(post /resync '{"total_batches":3}' | "$JQ" -r .resync_id)
post "/resync/$rid2/batches" "{\"batch_index\":2,\"slices\":[{\"name\":\"zzz\",\"endpoints\":[{\"address\":\"$B\",\"ready\":true}]}]}" >/dev/null
curl -fsS -X DELETE "$BASE/resync/$rid2" | "$JQ" -e '.status == "aborted"' >/dev/null || fail "abort failed"
after=$(get /status | "$JQ" -c '.ready_addresses')
[ "$before" = "$after" ] || fail "abort changed table: $before -> $after"
pass "放弃重列后就绪集合保持 $after"

section "12. /docs 可访问"
curl -fsS -o /dev/null "$BASE/docs" || fail "/docs unavailable"
pass "/docs 200"

printf '\n\033[32mAll drill checks passed.\033[0m\n'
