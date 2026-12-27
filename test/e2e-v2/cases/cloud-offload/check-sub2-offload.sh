#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Subsystem 2 E2E: Measure schema + expired point ingestion -> MinIO offload -> local prune -> _monitoring_log.
#
#   check-sub2-offload.sh <liaison-http-host:port> <liaison-grpc-host:port>

set -euo pipefail
http_addr=${1:?usage: check-sub2-offload.sh <liaison-http-host:port> <liaison-grpc-host:port>}
grpc_addr=${2:?usage: check-sub2-offload.sh <liaison-http-host:port> <liaison-grpc-host:port>}
deadline=$((SECONDS + 300))

# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

wait_healthz "$http_addr" "liaison"
since=$(now_utc -600)

create_measure_schema "$http_addr" "$grpc_addr" "$CLOUD_GROUP" "$CLOUD_MEASURE"
schema_created=true

# Backdate points 48h in the past (expired past ttl: 1h).
ts_48h=$(now_utc -172800)
write_measure_point "$grpc_addr" "$CLOUD_GROUP" "$CLOUD_MEASURE" "$ts_48h" "svc-alpha" "42" "1001"
write_measure_point "$grpc_addr" "$CLOUD_GROUP" "$CLOUD_MEASURE" "$ts_48h" "svc-beta" "84" "1002"
points_written=true

data0_cid=$(container_of data0)

# Poll MinIO until both .snp manifest and parts/ appear for the measure group.
remote_manifest=false
remote_parts=false
while :; do
	listing=$(mc_ls "measure/${CLOUD_GROUP}/")
	if grep -qE '/manifests/[^/]+\.snp$' <<<"$listing"; then
		remote_manifest=true
	fi
	if grep -q '/parts/' <<<"$listing"; then
		remote_parts=true
	fi
	if [[ "$remote_manifest" == true && "$remote_parts" == true ]]; then
		break
	fi
	echo "waiting for MinIO manifest and parts under measure/${CLOUD_GROUP}/" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 3
done

# Verify local segment under /tmp/measure/data/<group>/seg-* on data0 is pruned.
local_pruned=false
while :; do
	segs=$(docker exec "$data0_cid" sh -c "ls -d /tmp/measure/data/${CLOUD_GROUP}/seg-* 2>/dev/null || true")
	if [[ -z "$segs" ]]; then
		local_pruned=true
		break
	fi
	echo "waiting for local segments on data0 to be pruned: ${segs}" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 3
done

# Query _monitoring_log for LIFECYCLE.CLOUD-OFFLOAD summary (pruned: true, op_id non-empty).
offload_logged=false
while :; do
	rows_json=$(query_lifecycle_logs "$http_addr" "$since" | decode_log_rows)
	if [[ -n "$rows_json" ]] && jq -se --arg g "$CLOUD_GROUP" '
		any(.[]; .module == "LIFECYCLE.CLOUD-OFFLOAD"
			and .fields_obj.group == $g
			and .fields_obj.pruned == true
			and ((.fields_obj.op_id // "") | length > 0))
	' <<<"$rows_json" >/dev/null 2>&1; then
		offload_logged=true
		break
	fi
	echo "waiting for LIFECYCLE.CLOUD-OFFLOAD log row for ${CLOUD_GROUP}" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 3
done

echo "schemaCreated: ${schema_created}"
echo "pointsWritten: ${points_written}"
echo "remoteManifestPresent: ${remote_manifest}"
echo "remotePartsPresent: ${remote_parts}"
echo "localSegmentPruned: ${local_pruned}"
echo "offloadLogRecorded: ${offload_logged}"
