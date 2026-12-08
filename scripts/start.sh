#!/bin/bash
# 启动 Spring Cloud Stream 演示环境（生产者 + 消费者）
[ -f /opt/env.sh ] && source /opt/env.sh
cd "$(dirname "$0")/.."

LOGDIR=${LOGDIR:-/root/stream-logs}
PRODUCER_PORT=${PRODUCER_PORT:-19101}
CONSUMER_PORT=${CONSUMER_PORT:-19102}
mkdir -p "$LOGDIR"

pkill -f 'stream-producer.jar' 2>/dev/null
pkill -f 'stream-consumer.jar' 2>/dev/null
sleep 2

echo "=== 启动生产者（$PRODUCER_PORT）==="
nohup java -jar stream-producer/target/stream-producer.jar --server.port=$PRODUCER_PORT \
  > "$LOGDIR/producer.log" 2>&1 &
echo "producer pid=$!"

echo "=== 启动消费者（$CONSUMER_PORT）==="
nohup java -jar stream-consumer/target/stream-consumer.jar --server.port=$CONSUMER_PORT \
  > "$LOGDIR/consumer.log" 2>&1 &
echo "consumer pid=$!"

for i in $(seq 1 45); do
  sleep 2
  p=$(curl -s -o /dev/null -w "%{http_code}" "http://127.0.0.1:$PRODUCER_PORT/actuator/health" 2>/dev/null)
  c=$(curl -s -o /dev/null -w "%{http_code}" "http://127.0.0.1:$CONSUMER_PORT/actuator/health" 2>/dev/null)
  if [ "$p" = "200" ] && [ "$c" = "200" ]; then
    echo "两个服务均已就绪（耗时约 $((i*2)) 秒）"
    echo "日志目录: $LOGDIR"
    exit 0
  fi
done

echo "启动超时，请检查 $LOGDIR"
exit 1
