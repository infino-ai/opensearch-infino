#!/usr/bin/env bash
# Records how the security plugin's rules and audit log apply to an
# Infino-backed index, as a transcript a reviewer can read without running it.
#
# Against a running node with the security plugin on (docker compose up), it:
#   1. creates an Infino-backed index of sample payments and loads it;
#   2. sets up a role with a document rule, a hidden field and a masked field,
#      and two users: one under that role, one who reads the index whole;
#   3. turns on the audit log's read history for the index;
#   4. sends the same requests as each user, and a few the rules refuse;
#   5. withdraws the restricted user's role and sends one more request;
#   6. reads back what the audit log recorded for the restricted user.
#
#   OPENSEARCH_ADMIN_PASSWORD=... bench/security-evidence/run.sh [out-dir]
#
# Writes <out-dir>/transcript.md (every request and its response) and
# <out-dir>/audit.json (the audit records). Refuses to run when the index or
# the users already exist, so it never changes a cluster it did not set up.
set -euo pipefail

: "${OPENSEARCH_ADMIN_PASSWORD:?set OPENSEARCH_ADMIN_PASSWORD}"
URL=${OPENSEARCH_URL:-https://localhost:9200}
OUT=${1:-security-evidence-out}
INDEX=payments
ANALYST=analyst_north
AUDITOR=auditor
# Sample users only, on a test node: the passwords are printed in the transcript.
USER_PASSWORD='Sample-Passw0rd!'

mkdir -p "$OUT"
T="$OUT/transcript.md"
: > "$T"

admin() { curl -sk -u "admin:$OPENSEARCH_ADMIN_PASSWORD" -H 'Content-Type: application/json' "$@"; }
# A setup request: any status of 400 or more stops the run with the response.
must() { curl -sk --fail-with-body -u "admin:$OPENSEARCH_ADMIN_PASSWORD" -H 'Content-Type: application/json' "$@" || { echo "setup request failed: $*" >&2; exit 1; }; }
pretty() { python3 -I -c 'import json,sys
raw=sys.stdin.read()
try: print(json.dumps(json.loads(raw), indent=2, ensure_ascii=False))
except Exception: print(raw)'; }

# One request as a user, written to the transcript with its HTTP status.
step() {
  local title=$1 user=$2 pass=$3 method=$4 path=$5 body=${6:-}
  local args=(-sk -u "$user:$pass" -X "$method" -H 'Content-Type: application/json' -w '\n%{http_code}' "$URL$path")
  [ -n "$body" ] && args+=(-d "$body")
  local resp code
  resp=$(curl "${args[@]}")
  code=${resp##*$'\n'}
  resp=${resp%$'\n'*}
  {
    echo "### $title"
    echo
    echo "As \`$user\`: \`$method $path\`"
    if [ -n "$body" ]; then echo; echo '```json'; echo "$body" | pretty; echo '```'; fi
    echo
    echo "HTTP $code"
    echo
    echo '```json'
    echo "$resp" | pretty
    echo '```'
    echo
  } >> "$T"
  echo "$title: HTTP $code"
}

note() { printf '%s\n' "$@" >> "$T"; echo >> "$T"; }

if [ "$(admin -o /dev/null -w '%{http_code}' "$URL/$INDEX")" != 404 ]; then
  echo "index $INDEX already exists; refusing to run" >&2; exit 1
fi
for u in "$ANALYST" "$AUDITOR"; do
  if [ "$(admin -o /dev/null -w '%{http_code}' "$URL/_plugins/_security/api/internalusers/$u")" != 404 ]; then
    echo "user $u already exists; refusing to run" >&2; exit 1
  fi
done

version=$(admin "$URL" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["version"]["number"])')
plugins=$(admin "$URL/_cat/plugins?h=component,version" | grep -E 'infino|security' | tr -s ' ' | paste -sd ';' -)
{
  echo "# Security rules and audit log on an Infino-backed index"
  echo
  echo "Recorded $(date -u +%Y-%m-%dT%H:%MZ) on OpenSearch $version ($plugins), by bench/security-evidence/run.sh."
  echo
} >> "$T"

# 1. The index and its sample rows.
must -X PUT "$URL/$INDEX" -d '{
  "settings": {"number_of_shards": 1, "number_of_replicas": 0, "index.infino.enabled": true},
  "mappings": {"properties": {
    "branch": {"type": "keyword"}, "account": {"type": "keyword"}, "customer": {"type": "keyword"},
    "national_id": {"type": "keyword"}, "amount": {"type": "long"}, "note": {"type": "text"}}}}' -o /dev/null
bulk=$(must -X POST "$URL/_bulk?refresh=true" --data-binary @- <<'EOF'
{"index":{"_index":"payments","_id":"p1"}}
{"branch":"north","account":"A-1001","customer":"Ada Obi","national_id":"22100000001","amount":250000,"note":"School fees transfer"}
{"index":{"_index":"payments","_id":"p2"}}
{"branch":"north","account":"A-1002","customer":"Bayo Lawal","national_id":"22100000002","amount":9800000,"note":"Cash deposit split across branches"}
{"index":{"_index":"payments","_id":"p3"}}
{"branch":"north","account":"A-1003","customer":"Chidi Eze","national_id":"22100000003","amount":1200000,"note":"Supplier invoice payment"}
{"index":{"_index":"payments","_id":"p4"}}
{"branch":"south","account":"A-2001","customer":"Dami Ade","national_id":"22100000004","amount":4300000,"note":"Cash deposit at counter"}
{"index":{"_index":"payments","_id":"p5"}}
{"branch":"south","account":"A-2002","customer":"Efe Okoro","national_id":"22100000005","amount":75000,"note":"Utility bill payment"}
{"index":{"_index":"payments","_id":"p6"}}
{"branch":"south","account":"A-2003","customer":"Femi Bello","national_id":"22100000006","amount":15000000,"note":"Property purchase transfer"}
EOF
)
case "$bulk" in *'"errors":false'*) ;; *) echo "bulk load failed: $bulk" >&2; exit 1;; esac
settings=$(admin "$URL/$INDEX/_settings?filter_path=*.settings.index.infino" | tr -d '\n ')
note "## Setup" "" "Index \`$INDEX\`, six sample payments, two branches. Its Infino settings: \`$settings\`."

# 2. The rules: the analyst reads the north branch only, never sees the
# national id, and sees customer names as a hash.
must -X PUT "$URL/_plugins/_security/api/roles/payments_north" -d '{
  "index_permissions": [{
    "index_patterns": ["payments"],
    "allowed_actions": ["read"],
    "dls": "{\"term\": {\"branch\": \"north\"}}",
    "fls": ["~national_id"],
    "masked_fields": ["customer"]}]}' -o /dev/null
must -X PUT "$URL/_plugins/_security/api/roles/payments_all" -d '{
  "index_permissions": [{"index_patterns": ["payments"], "allowed_actions": ["read"]}]}' -o /dev/null
for u in "$ANALYST" "$AUDITOR"; do
  must -X PUT "$URL/_plugins/_security/api/internalusers/$u" -d "{\"password\": \"$USER_PASSWORD\"}" -o /dev/null
done
must -X PUT "$URL/_plugins/_security/api/rolesmapping/payments_north" -d "{\"users\": [\"$ANALYST\"]}" -o /dev/null
must -X PUT "$URL/_plugins/_security/api/rolesmapping/payments_all" -d "{\"users\": [\"$AUDITOR\"]}" -o /dev/null
note "Role \`payments_north\` (user \`$ANALYST\`): read on \`$INDEX\`, document rule \`branch = north\`, field \`national_id\` hidden, field \`customer\` masked. Role \`payments_all\` (user \`$AUDITOR\`): read on \`$INDEX\`, no rules."
admin "$URL/_plugins/_security/api/roles/payments_north" | pretty | sed 's/^/    /' >> "$T"; echo >> "$T"

# 3. The audit log: privileges granted and refused, and every document read
# from the index, with its fields.
must -X PUT "$URL/_plugins/_security/api/audit/config" -d '{
  "enabled": true,
  "audit": {"enable_rest": true, "disabled_rest_categories": ["AUTHENTICATED"],
            "enable_transport": true, "disabled_transport_categories": ["AUTHENTICATED"],
            "resolve_bulk_requests": false, "log_request_body": true, "resolve_indices": true,
            "exclude_sensitive_headers": true, "ignore_users": ["kibanaserver"], "ignore_requests": []},
  "compliance": {"enabled": true, "internal_config": false, "external_config": false,
                 "read_metadata_only": false, "read_watched_fields": {"payments": ["*"]},
                 "read_ignore_users": ["kibanaserver"], "write_metadata_only": true,
                 "write_log_diffs": false, "write_watched_indices": [], "write_ignore_users": ["kibanaserver"]}}' -o /dev/null
note "Audit log: on, recording granted and refused privileges, and the read history of \`$INDEX\` with every field."
started=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
sleep 2

# 4. The same requests as each user.
P=$USER_PASSWORD
note "## Requests"
search='{"sort": [{"amount": "desc"}]}'
step "Search: every payment, as the auditor" "$AUDITOR" "$P" GET "/$INDEX/_search" "$search"
step "Search: every payment, as the analyst" "$ANALYST" "$P" GET "/$INDEX/_search" "$search"
step "Keyword search for cash deposits, as the analyst" "$ANALYST" "$P" GET "/$INDEX/_search" '{"query": {"match": {"note": "cash deposit"}}}'
step "Totals by branch, as the analyst" "$ANALYST" "$P" GET "/$INDEX/_search" '{"size": 0, "aggs": {"by_branch": {"terms": {"field": "branch"}, "aggs": {"total": {"sum": {"field": "amount"}}}}}}'
step "Get a south-branch payment, as the analyst" "$ANALYST" "$P" GET "/$INDEX/_doc/p6"
step "Search on the hidden field, as the analyst" "$ANALYST" "$P" GET "/$INDEX/_search" '{"query": {"term": {"national_id": "22100000006"}}}'
step "Sort by the masked field, as the analyst" "$ANALYST" "$P" GET "/$INDEX/_search" '{"sort": [{"customer": "asc"}]}'
step "SQL totals by branch, as the analyst" "$ANALYST" "$P" POST "/_plugins/_infino/sql" '{"query": "SELECT branch, count(*) AS payments, sum(amount) AS total FROM payments GROUP BY branch"}'
step "SQL totals by branch, as the auditor" "$AUDITOR" "$P" POST "/_plugins/_infino/sql" '{"query": "SELECT branch, count(*) AS payments, sum(amount) AS total FROM payments GROUP BY branch"}'
step "A wrong password" "$ANALYST" "not-the-password" GET "/$INDEX/_search"

# 5. Access withdrawn.
must -X PUT "$URL/_plugins/_security/api/rolesmapping/payments_north" -d '{"users": []}' -o /dev/null
note "## Access withdrawn" "" "The analyst's role mapping is emptied; the next request follows at once."
step "Search after the role is withdrawn, as the analyst" "$ANALYST" "$P" GET "/$INDEX/_search"

# 6. What the audit log recorded for the analyst.
sleep 10
admin -X POST "$URL/_refresh" -o /dev/null
admin "$URL/security-auditlog-*/_search" -d "{
  \"size\": 100,
  \"sort\": [{\"@timestamp\": \"asc\"}],
  \"query\": {\"bool\": {\"filter\": [
    {\"range\": {\"@timestamp\": {\"gte\": \"$started\"}}},
    {\"bool\": {\"should\": [
      {\"term\": {\"audit_request_effective_user\": \"$ANALYST\"}},
      {\"term\": {\"audit_request_effective_user.keyword\": \"$ANALYST\"}}]}}]}}}" \
  | python3 -I -c 'import json,sys; print(json.dumps([h["_source"] for h in json.load(sys.stdin)["hits"]["hits"]], indent=2, ensure_ascii=False))' > "$OUT/audit.json"
count=$(python3 -I -c 'import json,sys; print(len(json.load(open(sys.argv[1]))))' "$OUT/audit.json")
summary=$(python3 -I - "$OUT/audit.json" <<'EOF'
import json, sys
rows = json.load(open(sys.argv[1]))
print("| Time | Category | Action or document | Indices | Fields read |")
print("| --- | --- | --- | --- | --- |")
for r in rows:
    doc = r.get("audit_trace_doc_id", "")
    fields = ""
    if r.get("audit_category") == "COMPLIANCE_DOC_READ":
        try:
            fields = ", ".join(sorted(json.loads(r.get("audit_request_body", "{}")).keys()))
        except Exception:
            fields = r.get("audit_request_body", "")
    what = doc or r.get("audit_transport_request_type") or r.get("audit_rest_request_path", "")
    idx = ",".join(r.get("audit_trace_indices") or r.get("audit_trace_resolved_indices") or [])
    print(f"| {r.get('@timestamp','')} | {r.get('audit_category','')} | {what} | {idx} | {fields} |")
EOF
)
note "## Audit log" "" "The audit log's $count records for \`$ANALYST\` from this run, in order (the full records are in audit.json):" "" "$summary"
echo "wrote $T and $OUT/audit.json ($count audit records)"
