## Webhook signature verification

Run the HTTP source with a base64-encoded standard signing key:

```sh
export WEBHOOK_SECRET='whsec_c2VjcmV0'
EB_CONFIG_FILE_PATH=config.yaml ./bin/events-bridge
```

In another shell, sign the exact request body with the decoded key (`secret` in this example):

```sh
body='hello'
id='evt_1'
timestamp=$(date +%s)
signature=$(printf '%s' "$id.$timestamp.$body" | openssl dgst -sha256 -hmac 'secret' -binary | openssl base64 -A)
curl -X POST http://localhost:8080/webhook \
  -H "webhook-id: $id" -H "webhook-timestamp: $timestamp" \
  -H "webhook-signature: v1,$signature" --data-binary "$body"
```

Use a securely generated provider key in production. Invalid requests receive HTTP 401 and are not enqueued.
