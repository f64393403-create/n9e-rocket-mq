#!/usr/bin/env bash
set -euo pipefail

# Keep the Java heap and thread counts small on a shared monitoring host.
jvm=(java -cp "$ROCKETMQ_HOME/conf:$ROCKETMQ_HOME/lib/*"
    -Drmq.logback.configurationFile=/etc/n9e-mq/logback.xml
    -XX:ActiveProcessorCount=2 -XX:+UseSerialGC -Xms32m -Xss512k)
admin() {
    "${jvm[@]}" -Xmx80m org.apache.rocketmq.tools.command.MQAdminStartup "$@"
}

# A listening broker can still be missing from the NameServer's routing table.
wait_for_admin() {
    local pattern=$1
    shift
    for attempt in {1..12}; do
        if admin "$@" | grep -F "$pattern"; then
            return 0
        fi
        sleep 3
    done
    echo "Timed out waiting for $pattern" >&2
    return 1
}

case "$1" in
    nameserver)
        exec "${jvm[@]}" -Xmx96m org.apache.rocketmq.namesrv.NamesrvStartup
        ;;
    broker)
        # There is exactly one broker network. Advertise its current IP on each start.
        read -r addr _ < <(hostname -i)
        cp /etc/n9e-mq/broker.conf /tmp/broker.conf
        printf '\nbrokerIP1=%s\nbrokerIP2=%s\n' "$addr" "$addr" >>/tmp/broker.conf
        exec "${jvm[@]}" -Xmx224m -XX:MaxDirectMemorySize=160m \
            org.apache.rocketmq.broker.BrokerStartup -c /tmp/broker.conf
        ;;
    provision)
        target=(-n rmqnamesrv:9876 -b rmqbroker:10911)
        wait_for_admin alert-broker clusterList -n rmqnamesrv:9876
        admin updateTopic "${target[@]}" -t n9e-alert-events -r 8 -w 8 | grep -F 'success.'
        admin updateSubGroup "${target[@]}" -g n9e-alert-dispatch -q 4 -r 8 | grep -F 'success.'
        wait_for_admin alert-broker topicRoute -n rmqnamesrv:9876 -t n9e-alert-events
        ;;
    admin)
        shift
        admin "$@"
        ;;
    *)
        echo "Unknown RocketMQ command" >&2
        exit 2
        ;;
esac
