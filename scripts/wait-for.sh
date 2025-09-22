#!/usr/bin/env bash
HOSTPORT=$1
TIMEOUT=${2:-60}
DELAY=2
END=$((SECONDS+TIMEOUT))

host=${HOSTPORT%%:*}
port=${HOSTPORT##*:}

echo "Waiting for $host:$port up to ${TIMEOUT}s..."

while ! (echo > /dev/tcp/$host/$port) 2>/dev/null; do
  if [ $SECONDS -ge $END ]; then
    echo "Timeout waiting for $host:$port" >&2
    exit 1
  fi
  sleep $DELAY
done

echo "$host:$port is up."
