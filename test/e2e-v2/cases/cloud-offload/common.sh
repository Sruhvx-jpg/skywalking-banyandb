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

# Shared helpers for the cloud-offload Docker Compose E2E suite.

CLOUD_BUCKET="banyandb-e2e"
CLOUD_PREFIX="e2e-cloud"
CLOUD_GROUP="cloud_metrics"
CLOUD_RECOVERY_GROUP="cloud_recovery"
CLOUD_MEASURE="cpu_usage"
LIFECYCLE_NODE="lifecycle0"
API_DESCRIPTOR_SET="${CLOUD_OFFLOAD_DESCRIPTOR_SET:-/tmp/cloud-offload-api.bin}"

fail() {
	echo "$*" >&2
	exit 1
}

container_of() {
	local ids
	ids="$(docker ps -a --filter "label=com.docker.compose.service=$1" --format '{{.ID}}')"
	case "$(echo "$ids" | grep -c .)" in
	1) echo "$ids" ;;
	0) echo "no compose container found for service $1" >&2; return 1 ;;
	*) echo "several compose containers found for service $1: $ids" >&2; return 1 ;;
	esac
}

wait_healthz() {
	local addr=$1
	local label=$2
	until curl -sf -m 5 "http://${addr}/api/healthz" 2>/dev/null | grep -q SERVING; do
		if [[ $SECONDS -ge $deadline ]]; then
			fail "${label} (${addr}) did not become healthy"
		fi
		sleep 2
	done
}

wait_data0() {
	local cid
	cid=$(container_of data0)
	until docker exec "$cid" /bydbctl health --config=- --addr=http://127.0.0.1:17913 >/dev/null 2>&1; do
		if [[ $SECONDS -ge $deadline ]]; then
			fail "data0 did not become healthy"
		fi
		sleep 2
	done
}

now_utc() {
	local t=$(( $(date +%s) + ${1:-0} ))
	date -u -d "@${t}" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "${t}" +%Y-%m-%dT%H:%M:%SZ
}

cloud_group_yaml() {
	local group_name=$1
	local bucket=$2
	cat <<EOF
metadata:
  name: ${group_name}
catalog: CATALOG_MEASURE
resource_opts:
  shard_num: 1
  segment_interval:
    unit: UNIT_HOUR
    num: 1
  ttl:
    unit: UNIT_HOUR
    num: 1
  stages:
    - name: cold
      shard_num: 1
      segment_interval:
        unit: UNIT_HOUR
        num: 1
      ttl:
        unit: UNIT_HOUR
        num: 1
      close: true
      cloud_storage:
        provider: s3
        target: ${bucket}
        prefix: ${CLOUD_PREFIX}
EOF
}

create_measure_schema() {
	local http_addr=$1
	local grpc_addr=$2
	local group_name=$3
	local measure_name=$4
	local body
	body=$(printf '{"measure":{"metadata":{"group":"%s","name":"%s"},"entity":{"tagNames":["service_id"]},"tagFamilies":[{"name":"default","tags":[{"name":"service_id","type":"TAG_TYPE_STRING"}]}],"fields":[{"name":"usage","fieldType":"FIELD_TYPE_INT","encodingMethod":"ENCODING_METHOD_GORILLA","compressionMethod":"COMPRESSION_METHOD_ZSTD"}]}}' \
		"$group_name" "$measure_name")

	until curl -sf -m 10 -XPOST -H 'Content-Type: application/json' \
		"http://${http_addr}/api/v1/measure/schema" -d "$body" >/dev/null; do
		if [[ $SECONDS -ge $deadline ]]; then
			fail "failed to create measure schema ${group_name}.${measure_name}"
		fi
		sleep 2
	done

	local barrier
	barrier=$(printf '{"keys":[{"kind":"group","name":"%s"},{"kind":"measure","group":"%s","name":"%s"}],"minRevisions":["0","0"]}' \
		"$group_name" "$group_name" "$measure_name")
	local applied
	applied=$(printf '%s\n' "$barrier" | timeout 30s grpcurl -plaintext -protoset "${API_DESCRIPTOR_SET}" \
		-d @ "${grpc_addr}" banyandb.schema.v1.SchemaBarrierService/AwaitSchemaApplied)
	grep -Fq '"applied": true' <<<"$applied" || fail "schema ${group_name}.${measure_name} did not converge"
}

write_measure_point() {
	local grpc_addr=$1
	local group_name=$2
	local measure_name=$3
	local ts=$4
	local service_id=$5
	local val=$6
	local msg_id=$7
	local payload resp
	payload=$(printf '{"metadata":{"group":"%s","name":"%s"},"messageId":"%s","dataPoint":{"timestamp":"%s","tagFamilies":[{"tags":[{"str":{"value":"%s"}}]}],"fields":[{"int":{"value":"%s"}}]}}' \
		"$group_name" "$measure_name" "$msg_id" "$ts" "$service_id" "$val")
	resp=$(printf '%s\n' "$payload" | timeout 30s grpcurl -plaintext -protoset "${API_DESCRIPTOR_SET}" \
		-d @ "${grpc_addr}" banyandb.measure.v1.MeasureService/Write)
	grep -Fq '"status": "STATUS_SUCCEED"' <<<"$resp" || fail "measure write failed for ${group_name}.${measure_name}: ${resp}"
}

mc_ls() {
	local path=$1
	docker exec "$(container_of minio-cli)" mc ls --recursive "local/${CLOUD_BUCKET}/${CLOUD_PREFIX}/${path}" 2>/dev/null || true
}

query_lifecycle_logs() {
	local http_addr=$1
	local begin=$2
	local end
	end=$(now_utc 600)
	curl -s -m 30 -XPOST -H 'Content-Type: application/json' \
		"http://${http_addr}/api/v1/stream/data" -d "{
		  \"name\": \"log\",
		  \"groups\": [\"_monitoring_log\"],
		  \"limit\": 900,
		  \"criteria\": {
		    \"condition\": {
		      \"name\": \"node_id\",
		      \"op\": \"BINARY_OP_EQ\",
		      \"value\": {\"str\": {\"value\": \"${LIFECYCLE_NODE}\"}}
		    }
		  },
		  \"timeRange\": {\"begin\": \"${begin}\", \"end\": \"${end}\"},
		  \"projection\": {\"tagFamilies\": [
		    {\"name\": \"searchable\", \"tags\": [\"node_id\", \"node_type\", \"module\", \"level\", \"message\"]},
		    {\"name\": \"data\", \"tags\": [\"fields\"]}
		  ]}
		}"
}

# decode_log_rows extracts {module, level, message, fields_obj} from _monitoring_log elements.
decode_log_rows() {
	jq -c '
	  if (.elements | not) then empty
	  else .elements[]
	    | ([.tagFamilies[].tags[]] | reduce .[] as $t ({};
	        .[$t.key] = ($t.value.str.value // $t.value.binaryData // null)
	      )) as $row
	    | $row + {
	        fields_obj: (
	          if ($row.fields | type == "string" and length > 0)
	          then ($row.fields | @base64d | try fromjson catch {})
	          else {}
	          end
	        )
	      }
	  end'
}
