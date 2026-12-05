#!/usr/bin/env bash
set -euo pipefail

url_var=${WOW_GATE_URL_VAR:-OMP_WEBHOOK_URL}
secret_var=${WOW_GATE_SECRET_VAR:-OMP_WEBHOOK_KEY}
if [[ ! $url_var =~ ^[A-Za-z_][A-Za-z0-9_]*$ || ! $secret_var =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
  echo "invalid webhook variable name" >&2
  exit 1
fi

# Read simple KEY=VALUE entries without evaluating them as shell code.
# Process environment variables take precedence over values in webhook_env.
webhook_env=${WOW_GATE_WEBHOOK_ENV:-$HOME/.config/omp-delegate/webhook.env}
if [[ -f $webhook_env ]]; then
  while IFS= read -r line || [[ -n $line ]]; do
    [[ $line =~ ^[[:space:]]*# || $line != *=* ]] && continue
    key=${line%%=*}
    value=${line#*=}
    key=${key//[[:space:]]/}
    value=${value#"${value%%[![:space:]]*}"}
    value=${value%"${value##*[![:space:]]}"}
    if [[ $value == \"*\" && $value == *\" ]]; then
      value=${value:1:${#value}-2}
    elif [[ $value == \'*\' && $value == *\' ]]; then
      value=${value:1:${#value}-2}
    fi
    [[ $key =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || continue
    if [[ $key == "$url_var" || $key == "$secret_var" ]] && [[ -z ${!key:-} ]]; then
      export "$key=$value"
    fi
  done < "$webhook_env"
fi

url=${!url_var:-}
secret=${!secret_var:-}
if [[ -z $url || -z $secret ]]; then
  echo "webhook URL or secret is missing" >&2
  exit 1
fi
if [[ $url != https://* ]] && ! { [[ ${WOW_GATE_ALLOW_HTTP:-0} == 1 && $url == http://* ]]; }; then
  echo "webhook URL must use https://" >&2
  exit 1
fi

# Generate curl config on stdin so neither URL nor secret ever appears in argv/ps.
WOW_GATE_HOOK_URL=$url WOW_GATE_HOOK_SECRET=$secret python3 - <<'PY' | curl -fsS --max-time 10 --config -
import hashlib, hmac, json, os, sys, time

def safe_curl_quote(s: str) -> str:
    if "\r" in s or "\n" in s:
        sys.stderr.write("webhook value contains newline\n")
        sys.exit(1)
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'

url = os.environ["WOW_GATE_HOOK_URL"]
secret = os.environ["WOW_GATE_HOOK_SECRET"]
mode = os.environ.get("WOW_GATE_WEBHOOK_AUTH_MODE", "sender_key")
sig_header = os.environ.get("WOW_GATE_SIGNATURE_HEADER", "X-Webhook-Signature")

ts_raw = os.environ.get("WOW_GATE_TS", "").strip()
ts = int(ts_raw) if ts_raw.isdigit() else int(time.time() * 1000)
job_id = os.environ.get("WOW_GATE_JOB_ID", "")
state = os.environ.get("WOW_GATE_STATE", "")
p = {
    "job_id": job_id,
    "state": state,
    "lane": os.environ.get("WOW_GATE_LANE", ""),
    "ts": ts,
}
coord = os.environ.get("WOW_GATE_COORDINATOR", "").strip()
if coord:
    p["coordinator"] = coord
payload = json.dumps(p, separators=(",", ":"))

if mode == "sender_key":
    auth_hdr = f"Authorization: Bearer {secret}"
elif mode == "hmac_stripe":
    t = str(int(time.time()))
    v1 = hmac.new(secret.encode("utf-8"), f"{t}.{payload}".encode("utf-8"), hashlib.sha256).hexdigest()
    auth_hdr = f"{sig_header}: t={t},v1={v1}"
else:
    sys.stderr.write("unsupported webhook auth mode\n")
    sys.exit(1)

lines = [
    f"url = {safe_curl_quote(url)}",
    'request = "POST"',
    f"header = {safe_curl_quote(auth_hdr)}",
    'header = "Content-Type: application/json"',
]
if job_id and state:
    lines.append(f"header = {safe_curl_quote(f'Idempotency-Key: {job_id}:{state}')}")
lines.append(f"data = {safe_curl_quote(payload)}")
sys.stdout.write("\n".join(lines) + "\n")
PY
