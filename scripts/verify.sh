#!/bin/bash
# 采集 Spring Cloud Stream 完整实测证据
[ -f /opt/env.sh ] && source /opt/env.sh
cd "$(dirname "$0")/.."

LOGDIR=${LOGDIR:-/root/stream-logs}
mkdir -p $LOGDIR
RMQ="http://127.0.0.1:15672/api"
AUTH="guest:guest"

# 清理 RabbitMQ
curl -s -u "$AUTH" "$RMQ/exchanges/%2F" 2>/dev/null | python3 -c "
import sys, json
for e in json.load(sys.stdin):
    if e['name'] and not e['name'].startswith('amq.'):
        print(e['name'])
" 2>/dev/null | while read -r ex; do
  [ -n "$ex" ] && curl -s -u "$AUTH" -X DELETE "$RMQ/exchanges/%2F/$ex" > /dev/null
done
curl -s -u "$AUTH" "$RMQ/queues/%2F" 2>/dev/null | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    if q['name']:
        print(q['name'])
" 2>/dev/null | while read -r q; do
  [ -n "$q" ] && curl -s -u "$AUTH" -X DELETE "$RMQ/queues/%2F/$q" > /dev/null
done

pkill -f 'stream-producer.jar' 2>/dev/null
pkill -f 'stream-consumer.jar' 2>/dev/null
sleep 3

echo "=== 启动生产者（19101）与消费者（19102）==="
nohup java -jar stream-producer/target/stream-producer.jar --server.port=19101 > $LOGDIR/producer.log 2>&1 &
nohup java -jar stream-consumer/target/stream-consumer.jar --server.port=19102 > $LOGDIR/consumer.log 2>&1 &

for i in $(seq 1 45); do
  sleep 2
  p=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:19101/actuator/health 2>/dev/null)
  c=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:19102/actuator/health 2>/dev/null)
  if [ "$p" = "200" ] && [ "$c" = "200" ]; then
    echo "两个服务均已就绪（耗时约 $((i*2)) 秒）"
    break
  fi
done
sleep 3

echo ""
echo "############ 1. 绑定建立（binder 创建）############"
echo "--- 生产者 ---"
grep -E "Creating binder|Caching the binder" $LOGDIR/producer.log | head -3
echo "--- 消费者 ---"
grep -E "Creating binder|Caching the binder" $LOGDIR/consumer.log | head -3
echo "--- 是否有多函数定义警告（应为 0）---"
echo "生产者: $(grep -c 'Multiple functional beans' $LOGDIR/producer.log)  消费者: $(grep -c 'Multiple functional beans' $LOGDIR/consumer.log)"

echo ""
echo "############ 2. RabbitMQ 拓扑（生产者与消费者共用同一 exchange）############"
echo "--- exchanges ---"
curl -s -u "$AUTH" "$RMQ/exchanges/%2F" 2>/dev/null | python3 -c "
import sys, json
for e in json.load(sys.stdin):
    if e['name'] and not e['name'].startswith('amq.'):
        print('  %-26s type=%-8s durable=%s' % (e['name'], e['type'], e.get('durable')))
" 2>&1 | head -12
echo "--- queues ---"
curl -s -u "$AUTH" "$RMQ/queues/%2F" 2>/dev/null | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    if q['name']:
        print('  %-38s messages=%-5s consumers=%s' % (q['name'], q.get('messages'), q.get('consumers')))
" 2>&1 | head -14
echo "--- bindings（队列 → exchange 的 routing key）---"
curl -s -u "$AUTH" "$RMQ/bindings/%2F" 2>/dev/null | python3 -c "
import sys, json
for b in json.load(sys.stdin):
    if b.get('destination') and not b['destination'].startswith('amq.') and b.get('routing_key') not in (None,''):
        print('  %-26s -> %-38s rk=%s' % (b['source'], b['destination'][:38], b.get('routing_key')))
" 2>&1 | head -14

echo ""
echo "############ 3. /actuator/bindings（绑定的实际解析结果）############"
curl -s http://127.0.0.1:19102/actuator/bindings 2>/dev/null | python3 -c "
import sys, json
d = json.load(sys.stdin)
for v in (d if isinstance(d, list) else []):
    if isinstance(v, dict):
        print('  bindingName=%-12s group=%-18s input=%s' % (
            v.get('bindingName'), v.get('group'), v.get('input')))
" 2>&1 | head -12

echo ""
echo "############ 4. 基本调用：发送 3 条订单消息 ############"
curl -s -X POST "http://127.0.0.1:19101/producer/orders?count=3"; echo ""
sleep 4
echo "--- 消费者统计（关键：跨进程消息送达）---"
curl -s http://127.0.0.1:19102/consumer/stats; echo ""

echo ""
echo "############ 5. 消息头传递（自定义头 + contentType）############"
curl -s -X POST "http://127.0.0.1:19101/producer/with-headers?traceId=trace-abc-123&customFlag=my-flag"; echo ""
sleep 3
echo "--- 消费者侧看到的消息头 ---"
curl -s http://127.0.0.1:19102/consumer/last 2>/dev/null | python3 -c "
import sys, json
d = json.load(sys.stdin)
a = d.get('audit', {})
if isinstance(a, dict):
    for k, v in a.items():
        if k == 'allHeaders' and isinstance(v, dict):
            for hk, hv in sorted(v.items()):
                print('  %-24s = %s' % (hk, hv))
        else:
            print('  %-24s = %s' % (k, v))
" 2>&1 | head -14

echo ""
echo "############ 6. 消费者组竞争消费（groupA / groupB 同一队列）############"
curl -s -X POST "http://127.0.0.1:19101/producer/group?count=8"; echo ""
sleep 4
echo "--- 各消费者收到的条数（A+B 之和 = 发送数，且不重复）---"
curl -s http://127.0.0.1:19102/consumer/stats | python3 -c "
import sys, json
d = json.load(sys.stdin)
print('  group-A =', d.get('group-A', 0))
print('  group-B =', d.get('group-B', 0))
print('  合计     =', d.get('group-A', 0) + d.get('group-B', 0))
" 2>&1
echo "--- 队列深度（竞争消费后应被清空）---"
curl -s -u "$AUTH" "$RMQ/queues/%2F" 2>/dev/null | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    if q['name'] and 'group' in q['name']:
        print('  %-38s messages=%s consumers=%s' % (q['name'], q.get('messages'), q.get('consumers')))
" 2>&1 | head -6

echo ""
echo "############ 7. 分区消费 ############"
curl -s -X POST "http://127.0.0.1:19101/producer/partition?count=6"; echo ""
sleep 4
grep -E "\[消费者-分区\]" $LOGDIR/consumer.log | head -8

echo ""
echo "############ 8. 错误处理：重试 + 降级 ############"
curl -s -X POST "http://127.0.0.1:19101/producer/failing?orderId=ORD-FAIL-1"; echo ""
sleep 8
echo "--- 消费者日志（重试 3 次 → 最终降级）---"
grep -E "\[消费者-错误\]|\[降级\]" $LOGDIR/consumer.log | tail -8

echo ""
echo "############ 9. StreamBridge 动态发送 ############"
curl -s -X POST "http://127.0.0.1:19101/producer/bridge?target=errorOut"; echo ""
sleep 3
grep -E "\[StreamBridge\]" $LOGDIR/producer.log | head -3

echo ""
echo "############ 10. 消费者日志汇总 ############"
grep -E "\[消费者" $LOGDIR/consumer.log | head -12
