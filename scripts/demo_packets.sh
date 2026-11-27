#!/usr/bin/env bash
# ECMP 排队发包演练 —— 入队 / 缓冲丢包 / 分次发送 / 结束连接 / 同号重接 走查。
#
# 用法（先 docker compose up --build，或本地起 uvicorn）：
#   bash scripts/demo_packets.sh
#   BASE_URL=http://127.0.0.1:8000 bash scripts/demo_packets.sh
#
# 同样的参数可以直接填到 http://localhost:8000/docs 的 Swagger 表单里。
# 默认速率 10 字节/毫秒、每口缓冲 4096 字节（见 compose.yaml 环境变量）。
set -u

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"

say() { printf '\n== %s ==\n' "$1"; }
post() { curl -s -X POST "$BASE_URL$1" -H 'Content-Type: application/json' -d "$2"; }
show() {
  if command -v jq >/dev/null 2>&1; then jq "$@"; else cat; fi
}

say "0. 重置并查看三个上联口的启动配置"
post /reset '{}' | show '{table, port_counts}'
curl -s "$BASE_URL/ports" | show '{items: [.items[] | {port, capacity, rate_bytes_per_ms, available_buffer_bytes}]}'

say "1. 接入两条连接：c-a 走 bucket3（默认表出口 port0），c-b 走 bucket1（port1）"
post /connections '{"connection_id":"c-a","bucket":3}' | show '{connection_id,egress_port,generation}'
post /connections '{"connection_id":"c-b","bucket":1}' | show '{connection_id,egress_port,generation}'

say "2. c-a 连续入队 3 个 100 字节报文，成功返回编号；报文按固化出口进 port0"
post /packets '{"connection_id":"c-a","bytes":100}' | show '{status,packet_id,port,buffer: .buffer.buffer_used_bytes}'
post /packets '{"connection_id":"c-a","bytes":100}' | show '{status,packet_id,port,buffer: .buffer.buffer_used_bytes}'
post /packets '{"connection_id":"c-a","bytes":100}' | show '{status,packet_id,port,buffer: .buffer.buffer_used_bytes}'

say "3. 推进 port0 共 25ms（额度 250 字节）：报文 1、2 发完，报文 3 发出 50 字节"
post /ports/advance '{"port":0,"duration_ms":25}' \
  | show '{sent_packet_ids, in_flight: .in_flight_packet.packet_id, in_flight_sent: .in_flight_packet.sent_bytes, used: .buffer.buffer_used_bytes, available: .buffer.available_buffer_bytes}'

say "4. 再推进 5ms：报文 3 剩下的 50 字节发完，整包缓冲释放"
post /ports/advance '{"port":0,"duration_ms":5}' \
  | show '{sent_packet_ids, used: .buffer.buffer_used_bytes, available: .buffer.available_buffer_bytes}'

say "5. 队列已空，再推进 10ms：剩余 100 字节额度直接作废（不结转）"
post /ports/advance '{"port":0,"duration_ms":10}' | show '{sent_packet_ids, unused_budget_bytes, budget_discarded}'

say "6. 缓冲装满后再入队返回丢包（每口 4096 字节，40 个 100 字节包装满）"
for i in $(seq 1 41); do
  post /packets '{"connection_id":"c-a","bytes":100}' >/tmp/pkt_resp.json
  status=$(python3 -c "import json;print(json.load(open('/tmp/pkt_resp.json'))['status'])" 2>/dev/null || echo queued)
  if [ "$status" = "dropped" ]; then
    echo "第 $i 个报文装不下："
    cat /tmp/pkt_resp.json | show '{status, reason, packet_id, available: .buffer.available_buffer_bytes}'
    break
  fi
done
rm -f /tmp/pkt_resp.json

say "7. c-b 在 port1 入队并推进：证明推进 port0 不影响其他口"
post /packets '{"connection_id":"c-b","bytes":200}' | show '{status,packet_id,port}'
post /ports/advance '{"port":1,"duration_ms":10}' \
  | show '{port, in_flight: .in_flight_packet.packet_id, sent_bytes: .in_flight_packet.sent_bytes}'

say "8. 结束 c-b：未发送报文丢弃，已发一半的沿原口发完"
post /connections/c-b/packets '{"connection_id":"c-b","bytes":150}' | show '{status,packet_id}'
post /connections/c-b/packets '{"connection_id":"c-b","bytes":150}' | show '{status,packet_id}'
# port1 上现在是：200 字节半发包(100/200) + 两个 150 字节未发包
curl -s -X DELETE "$BASE_URL/connections/c-b" \
  | show '{ended, generation, discarded: .traffic.discarded_packet_ids, retained_partial: [.traffic.retained_partial_packets[].packet_id], used_after: .traffic.buffer_after.buffer_used_bytes}'
post /ports/advance '{"port":1,"duration_ms":1000}' \
  | show '{sent_packet_ids, available: .buffer.available_buffer_bytes}'

say "9. 同号重接 c-b：代号 +1，新报文归新连接"
post /connections '{"connection_id":"c-b","bucket":1}' | show '{connection_id,egress_port,generation}'
post /packets '{"connection_id":"c-b","bytes":80}' | show '{status,packet_id,generation,port}'

say "10. 重置：缓冲与发送进度全部清空，报文编号归 1"
post /reset '{}' | show '{ports: [.ports[] | {port, queue_depth, used: .buffer_used_bytes, sent_count, dropped_count}]}'

say "完成。打开 $BASE_URL/docs 可在 Swagger UI 中重复以上操作。"
