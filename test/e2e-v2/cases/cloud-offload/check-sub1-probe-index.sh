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

# Subsystem 1 E2E: preflight S3 probe (negative + positive) and cloud_groups_index.json sync.
#
#   check-sub1-probe-index.sh <liaison-http-host:port>

set -euo pipefail
http_addr=${1:?usage: check-sub1-probe-index.sh <liaison-http-host:port>}
deadline=$((SECONDS + 300))

# shellcheck source=common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

wait_healthz "$http_addr" "liaison"
wait_data0

liaison_cid=$(container_of liaison)
data0_cid=$(container_of data0)

# Negative probe: missing S3 bucket must be rejected with FailedPrecondition and not persisted.
neg_group="cloud_probe_missing"
set +e
neg_out=$(cloud_group_yaml "$neg_group" "missing-bucket-e2e" | \
	docker exec -i "$liaison_cid" /bydbctl group create --config=- --addr=http://127.0.0.1:17913 --verify-cloud-storage -f - 2>&1)
neg_rc=$?
set -e

negative_rejected=false
if [[ $neg_rc -ne 0 ]] && grep -Eiq "FailedPrecondition|NoSuchBucket|cloud storage verification failed" <<<"$neg_out"; then
	negative_rejected=true
else
	echo "unexpected negative probe result (rc=${neg_rc}): ${neg_out}" >&2
fi

neg_status=$(curl -s -m 10 -o /dev/null -w '%{http_code}' "http://${http_addr}/api/v1/group/schema/${neg_group}")
negative_absent=false
if [[ "$neg_status" == "404" ]]; then
	negative_absent=true
else
	echo "negative probe group ${neg_group} returned HTTP ${neg_status}, expected 404" >&2
fi

# Positive probe: valid MinIO bucket succeeds and creates the group.
positive_created=false
if pos_out=$(cloud_group_yaml "$CLOUD_GROUP" "$CLOUD_BUCKET" | \
	docker exec -i "$liaison_cid" /bydbctl group create --config=- --addr=http://127.0.0.1:17913 --verify-cloud-storage -f - 2>&1); then
	if grep -Fq "group ${CLOUD_GROUP} is created" <<<"$pos_out"; then
		positive_created=true
	fi
else
	echo "positive probe failed: ${pos_out}" >&2
fi

# Verify data0's default <property-root-path>/property/cloud/cloud_groups_index.json lists the new group.
index_updated=false
while :; do
	index_json=$(docker exec "$data0_cid" cat /tmp/property/cloud/cloud_groups_index.json 2>/dev/null || true)
	if [[ -n "$index_json" ]] && jq -e --arg g "$CLOUD_GROUP" --arg b "$CLOUD_BUCKET" --arg p "$CLOUD_PREFIX" \
		'.groups[]? | select(.name == $g and .provider == "s3" and .target == $b and .prefix == $p)' <<<"$index_json" >/dev/null 2>&1; then
		index_updated=true
		break
	fi
	echo "waiting for ${CLOUD_GROUP} in /tmp/property/cloud/cloud_groups_index.json" >&2
	[[ $SECONDS -ge $deadline ]] && break
	sleep 2
done

echo "negativeProbeRejected: ${negative_rejected}"
echo "negativeGroupAbsent: ${negative_absent}"
echo "positiveProbeCreated: ${positive_created}"
echo "indexUpdated: ${index_updated}"
