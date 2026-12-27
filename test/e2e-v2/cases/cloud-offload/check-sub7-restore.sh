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

# Subsystem 7 E2E: S3 schema mirror check + zero-state DR restore via bydbctl restore from-remote + idempotency.
#
#   check-sub7-restore.sh <dr-target-http-host:port>

set -euo pipefail
dr_http_addr=${1:?usage: check-sub7-restore.sh <dr-target-http-host:port>}
deadline=$((SECONDS + 300))

# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

wait_healthz "$dr_http_addr" "dr_target"
dr_cid=$(container_of dr_target)

# Verify remote schema snapshots (latest.json + rev-*.json) exist in MinIO.
remote_latest=false
remote_rev=false
while :; do
	schema_listing=$(mc_ls "measure/${CLOUD_GROUP}/schemas/")
	if grep -qE '(^|[ /])latest\.json$' <<<"$schema_listing"; then
		remote_latest=true
	fi
	if grep -qE '(^|[ /])rev-[0-9]+\.json$' <<<"$schema_listing"; then
		remote_rev=true
	fi
	if [[ "$remote_latest" == true && "$remote_rev" == true ]]; then
		break
	fi
	echo "waiting for remote schema snapshots under measure/${CLOUD_GROUP}/schemas/" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 3
done

# Confirm dr-target starts with an empty metadata store.
dr_empty=false
pre_status=$(curl -s -m 10 -o /dev/null -w '%{http_code}' "http://${dr_http_addr}/api/v1/group/schema/${CLOUD_GROUP}")
if [[ "$pre_status" == "404" ]]; then
	dr_empty=true
else
	echo "expected dr-target to return 404 before restore, got HTTP ${pre_status}" >&2
fi

# Run bydbctl restore from-remote into dr-target.
restore_ok=false
if docker exec "$dr_cid" /bydbctl restore from-remote \
	--addr=http://127.0.0.1:17913 \
	--provider=s3 \
	--target="$CLOUD_BUCKET" \
	--prefix="$CLOUD_PREFIX" \
	--s3-endpoint=http://minio:9000 \
	--s3-use-path-style=true >/dev/null; then
	restore_ok=true
fi

# Verify group and measure schemas exist on dr-target via HTTP API.
restored_group=false
group_body=$(curl -s -m 10 "http://${dr_http_addr}/api/v1/group/schema/${CLOUD_GROUP}" || true)
if jq -e --arg g "$CLOUD_GROUP" '.group.metadata.name == $g' <<<"$group_body" >/dev/null 2>&1; then
	restored_group=true
else
	echo "dr-target group schema response: ${group_body}" >&2
fi

restored_measure=false
measure_body=$(curl -s -m 10 "http://${dr_http_addr}/api/v1/measure/schema/${CLOUD_GROUP}/${CLOUD_MEASURE}" || true)
if jq -e --arg g "$CLOUD_GROUP" --arg m "$CLOUD_MEASURE" '.measure.metadata.group == $g and .measure.metadata.name == $m' <<<"$measure_body" >/dev/null 2>&1; then
	restored_measure=true
else
	echo "dr-target measure schema response: ${measure_body}" >&2
fi

# Re-run bydbctl restore from-remote to verify idempotency.
restore_idempotent=false
if docker exec "$dr_cid" /bydbctl restore from-remote \
	--addr=http://127.0.0.1:17913 \
	--provider=s3 \
	--target="$CLOUD_BUCKET" \
	--prefix="$CLOUD_PREFIX" \
	--s3-endpoint=http://minio:9000 \
	--s3-use-path-style=true >/dev/null; then
	restore_idempotent=true
fi

echo "remoteLatestSchemaPresent: ${remote_latest}"
echo "remoteRevisionSchemaPresent: ${remote_rev}"
echo "drTargetInitiallyEmpty: ${dr_empty}"
echo "restoreSucceeded: ${restore_ok}"
echo "restoredGroupExists: ${restored_group}"
echo "restoredMeasureExists: ${restored_measure}"
echo "restoreIdempotent: ${restore_idempotent}"
