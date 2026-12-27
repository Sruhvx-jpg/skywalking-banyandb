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

# Subsystem 3 E2E: halted checkpoint group isolation, bydbctl lifecycle resume,
# kill -9 crash recovery, and LIFECYCLE.CLOUD-RECOVERY native log emission.
#
#   check-sub3-recovery.sh <liaison-http-host:port> <liaison-grpc-host:port>

set -euo pipefail
http_addr=${1:?usage: check-sub3-recovery.sh <liaison-http-host:port> <liaison-grpc-host:port>}
grpc_addr=${2:?usage: check-sub3-recovery.sh <liaison-http-host:port> <liaison-grpc-host:port>}
deadline=$((SECONDS + 360))

# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

wait_healthz "$http_addr" "liaison"
since=$(now_utc -300)

liaison_cid=$(container_of liaison)
data0_cid=$(container_of data0)
lifecycle_cid=$(container_of lifecycle0)

# Create a dedicated recovery group so halt isolation is observable per group.
cloud_group_yaml "$CLOUD_RECOVERY_GROUP" "$CLOUD_BUCKET" | \
	docker exec -i "$liaison_cid" /bydbctl group create --config=- --addr=http://127.0.0.1:17913 --verify-cloud-storage -f - >/dev/null
create_measure_schema "$http_addr" "$grpc_addr" "$CLOUD_RECOVERY_GROUP" "$CLOUD_MEASURE"

# Stop lifecycle0 while seeding a halted checkpoint for cloud_recovery and a healthy
# expired segment (now - 47h) for cloud_metrics.
docker stop "$lifecycle_cid" >/dev/null

ts_48h=$(now_utc -172800)
ts_47h=$(now_utc -169200)
write_measure_point "$grpc_addr" "$CLOUD_RECOVERY_GROUP" "$CLOUD_MEASURE" "$ts_48h" "svc-rec" "77" "2001"
write_measure_point "$grpc_addr" "$CLOUD_GROUP" "$CLOUD_MEASURE" "$ts_47h" "svc-healthy" "99" "2002"

seg_suffix=""
while :; do
	seg_path=$(docker exec "$data0_cid" sh -c "ls -d /tmp/measure/data/${CLOUD_RECOVERY_GROUP}/seg-* 2>/dev/null | head -n 1 || true")
	if [[ -n "$seg_path" ]]; then
		seg_suffix=$(basename "$seg_path" | sed 's/^seg-//')
		break
	fi
	echo "waiting for local segment under ${CLOUD_RECOVERY_GROUP}" >&2
	[[ $SECONDS -ge $deadline ]] && fail "timed out waiting for ${CLOUD_RECOVERY_GROUP} segment on data0"
	sleep 2
done

healthy_suffix=""
while :; do
	h_path=$(docker exec "$data0_cid" sh -c "ls -d /tmp/measure/data/${CLOUD_GROUP}/seg-* 2>/dev/null | head -n 1 || true")
	if [[ -n "$h_path" ]]; then
		healthy_suffix=$(basename "$h_path" | sed 's/^seg-//')
		break
	fi
	echo "waiting for healthy segment under ${CLOUD_GROUP}" >&2
	[[ $SECONDS -ge $deadline ]] && fail "timed out waiting for ${CLOUD_GROUP} segment on data0"
	sleep 2
done

tmp_cp=$(mktemp)
trap 'rm -f "$tmp_cp"' EXIT
cat >"$tmp_cp" <<EOF
{
  "catalog": "measure",
  "group": "${CLOUD_RECOVERY_GROUP}",
  "segment": "seg-${seg_suffix}",
  "shard_id": 0,
  "node_id": "data0:17912",
  "status": "HALTED",
  "halted": true,
  "retry_count": 4,
  "completed_files": {}
}
EOF
docker cp "$tmp_cp" "${lifecycle_cid}:/var/lib/lifecycle/${CLOUD_RECOVERY_GROUP}_${seg_suffix}_shard-0_cloud_offload_progress.json"

docker start "$lifecycle_cid" >/dev/null

# Verify healthy group offloads normally while halted group remains frozen with no manifest.
healthy_not_blocked=false
halted_frozen=false
while :; do
	h_listing=$(mc_ls "measure/${CLOUD_GROUP}/seg-${healthy_suffix}/")
	if grep -qE '/manifests/[^/]+\.snp$' <<<"$h_listing"; then
		healthy_not_blocked=true
	fi
	r_logs=$(docker logs "$lifecycle_cid" 2>&1 || true)
	r_listing=$(mc_ls "measure/${CLOUD_RECOVERY_GROUP}/")
	if grep -Fq "cloud offload halted due to interrupted session" <<<"$r_logs" && ! grep -qE '/manifests/[^/]+\.snp$' <<<"$r_listing"; then
		halted_frozen=true
	fi
	if [[ "$healthy_not_blocked" == true && "$halted_frozen" == true ]]; then
		break
	fi
	echo "waiting for healthy=${healthy_not_blocked} halted=${halted_frozen}" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 3
done

# Release the halted checkpoint via bydbctl lifecycle resume --mode auto.
resume_released=false
resume_out=$(docker exec "$lifecycle_cid" /bydbctl lifecycle resume \
	--group "$CLOUD_RECOVERY_GROUP" \
	--segment "$seg_suffix" \
	--mode auto \
	--progress-dir /var/lib/lifecycle 2>&1)
if jq -e --arg g "$CLOUD_RECOVERY_GROUP" '.group == $g and .action == "reset_for_auto_resume" and (.released | length > 0)' <<<"$resume_out" >/dev/null 2>&1; then
	resume_released=true
else
	echo "unexpected lifecycle resume output: ${resume_out}" >&2
fi

# Verify offload completes and local segment is pruned after resume.
recovery_completed=false
while :; do
	r_listing=$(mc_ls "measure/${CLOUD_RECOVERY_GROUP}/seg-${seg_suffix}/")
	r_local=$(docker exec "$data0_cid" sh -c "ls -d /tmp/measure/data/${CLOUD_RECOVERY_GROUP}/seg-${seg_suffix} 2>/dev/null || true")
	if grep -qE '/manifests/[^/]+\.snp$' <<<"$r_listing" && [[ -z "$r_local" ]]; then
		recovery_completed=true
		break
	fi
	echo "waiting for ${CLOUD_RECOVERY_GROUP} offload completion after resume" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 3
done

# Verify _monitoring_log records LIFECYCLE.CLOUD-RECOVERY for auto recovery before SIGKILL
# interrupts the periodic native log sink flush.
recovery_logged=false
while :; do
	rows_json=$(query_lifecycle_logs "$http_addr" "$since" | decode_log_rows)
	if [[ -n "$rows_json" ]] && jq -se --arg g "$CLOUD_RECOVERY_GROUP" '
		any(.[]; .module == "LIFECYCLE.CLOUD-RECOVERY"
			and .fields_obj.group == $g
			and .fields_obj.mode == "auto"
			and ((.fields_obj.op_id // "") | length > 0))
	' <<<"$rows_json" >/dev/null 2>&1; then
		recovery_logged=true
		break
	fi
	echo "waiting for LIFECYCLE.CLOUD-RECOVERY log row for ${CLOUD_RECOVERY_GROUP}" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 3
done

# Verify SIGKILL + restart recovers cleanly without wedging lifecycle0.
pre_kill_lines=$(docker logs "$lifecycle_cid" 2>&1 | wc -l)
docker kill -s KILL "$lifecycle_cid" >/dev/null
docker start "$lifecycle_cid" >/dev/null
kill_restart_recovered=false
while :; do
	running=$(docker inspect -f '{{.State.Running}}' "$lifecycle_cid" 2>/dev/null || echo false)
	if [[ "$running" == true ]] && docker logs "$lifecycle_cid" 2>&1 | tail -n "+$((pre_kill_lines + 1))" | grep -qE "lifecycle migration completed successfully|wrote comprehensive migration report"; then
		kill_restart_recovered=true
		break
	fi
	echo "waiting for lifecycle0 to recover after SIGKILL + start" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 3
done

echo "healthyGroupNotBlocked: ${healthy_not_blocked}"
echo "haltedGroupFrozen: ${halted_frozen}"
echo "resumeReleased: ${resume_released}"
echo "recoveryCompleted: ${recovery_completed}"
echo "killRestartRecovered: ${kill_restart_recovered}"
echo "recoveryLogRecorded: ${recovery_logged}"
