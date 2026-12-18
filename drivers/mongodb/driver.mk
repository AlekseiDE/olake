# mongodb fragment for the root Makefile (see the driver-fragment contract there).

# The replica set, and the sharded cluster once mongos lists both shards.
PROBE.mongodb = docker exec primary_mongo mongosh --host localhost --port 27017 -u mongodb -p secure_password123 --authenticationDatabase admin --eval "db.adminCommand('ping')" && docker exec sharded_mongo mongosh --quiet --port 27030 -u admin -p password --authenticationDatabase admin --eval "quit(db.adminCommand({listShards: 1}).shards.length === 2 ? 0 : 1)"
