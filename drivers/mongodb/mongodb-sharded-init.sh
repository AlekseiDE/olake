#!/bin/bash
# Runs a whole sharded cluster in one container for the driver's sharded unit tests: a config server
# replica set, two shard replica sets and mongos, each a single member on localhost. Only mongos is
# published, on the same port as inside the container, so a client on the host reaches it directly.
# Safe to rerun on the same volume: every init step skips what is already done.

set -euo pipefail

MONGOS_PORT=27030
CONFIG_PORT=27031
SHARD_PORTS=(27032 27033)
KEYFILE=/data/keyfile
ADMIN_USER=admin
ADMIN_PASSWORD=password

# Internal auth between members needs a keyfile; it lives on the data volume so a restart reuses it.
if [ ! -f "$KEYFILE" ]; then
    openssl rand -base64 756 >"$KEYFILE"
fi
chmod 400 "$KEYFILE"

# start_mongod forks one single-member replica set member.
start_mongod() {
    local name=$1 port=$2 role=$3
    mkdir -p "/data/$name"
    mongod "$role" --replSet "$name" --port "$port" --bind_ip localhost --dbpath "/data/$name" \
        --keyFile "$KEYFILE" --fork --logpath "/data/$name.log"
}

# initiate_rs starts a single-member replica set unless it already runs, then waits for its primary.
# The localhost exception allows this before any user exists; after the first start, it authenticates.
initiate_rs() {
    local name=$1 port=$2
    mongosh --quiet --port "$port" --eval "
        try { rs.status() } catch (e) {
            if (e.codeName === 'NotYetInitialized') {
                rs.initiate({_id: '$name', members: [{_id: 0, host: 'localhost:$port'}]})
            } else if (e.codeName !== 'Unauthorized') { throw e }
        }" >/dev/null
    until mongosh --quiet --port "$port" --eval "quit(db.hello().isWritablePrimary ? 0 : 1)" >/dev/null 2>&1; do
        sleep 1
    done
}

start_mongod cfg "$CONFIG_PORT" --configsvr
initiate_rs cfg "$CONFIG_PORT"
for i in "${!SHARD_PORTS[@]}"; do
    start_mongod "shard$i" "${SHARD_PORTS[$i]}" --shardsvr
    initiate_rs "shard$i" "${SHARD_PORTS[$i]}"
done

mongos --configdb "cfg/localhost:$CONFIG_PORT" --port "$MONGOS_PORT" --bind_ip_all --keyFile "$KEYFILE" &
MONGOS_PID=$!

until mongosh --quiet --port "$MONGOS_PORT" --eval "db.adminCommand('ping')" >/dev/null 2>&1; do
    sleep 1
done

# The first user goes through the localhost exception, which allows only createUser and closes once a
# user exists, so on a rerun the call is refused as unauthorized.
mongosh --quiet --port "$MONGOS_PORT" --eval "
    try {
        db.getSiblingDB('admin').createUser({user: '$ADMIN_USER', pwd: '$ADMIN_PASSWORD', roles: [{role: 'root', db: 'admin'}]})
    } catch (e) {
        if (e.codeName !== 'Unauthorized') { throw e }
    }" >/dev/null

# addShard of a shard that is already in the cluster is a no-op.
for i in "${!SHARD_PORTS[@]}"; do
    mongosh --quiet --port "$MONGOS_PORT" -u "$ADMIN_USER" -p "$ADMIN_PASSWORD" --authenticationDatabase admin \
        --eval "sh.addShard('shard$i/localhost:${SHARD_PORTS[$i]}')" >/dev/null
done
echo "sharded cluster is ready on port $MONGOS_PORT"

wait "$MONGOS_PID"
