# Human access to a worker

Run a separate `was-scheduler` for operators in the tenant’s private IPC namespace. It accepts only named deployment and deletion requests. Use the [SPIFFE listener](workload-identity.md) for running functions and submitting jobs.

## Configure the identity provider

Use a dedicated interactive OpenID Connect client. Restrict it to human login and disable client credentials. Configure the provider to issue [JWT access tokens](https://www.rfc-editor.org/rfc/rfc9068.html) with the following fields.

* Use RS256, an explicit key ID and type `at+jwt`.
* Set one audience, `urn:was:operator:east` for tenant `east`. Include `iss`, `sub`, `client_id`, `jti`, `iat` and `exp`. Limit lifetime to 15 minutes.
* Grant only the required scopes, `was:deploy` or `was:delete`. The server also checks its local grants.

Provision the issuer’s public RS256 signing keys in a trusted JWKS file. During rotation, install both keys and restart the listener before issuing new tokens. Remove the old key and restart again when old tokens expire. Emergency revocation requires changing the keys or grants and restarting the listener. There is no online introspection.

## Start the listener

Create a private directory with mode `0700` for the journal. Replace the example addresses, paths and subject. Use the stable subject from the issuer.

```json
{
  "listen": "192.0.2.10:8443",
  "tls_cert": "/etc/was/server.pem",
  "tls_key": "/etc/was/server.key",
  "nodes": [{"address": "shm://worker", "capacity": 1}],
  "operator": {
    "tenant": "east",
    "issuer": "https://login.example.org/team",
    "client_id": "was-console",
    "jwks_file": "/etc/was/operator-keys.json",
    "audit_db": "/var/lib/was/operator/audit.db",
    "grants": [{"subject": "user-41", "worker": "worker", "deploy": ["inc"]}]
  }
}
```

Start `target/was-scheduler operator.json` without shared tokens or SPIFFE configuration. Give the worker private storage if changes need to survive a restart.

## Deploy

Use the provider’s login tool to obtain an access token. Supply it through `WAS_OPERATOR_TOKEN` in the CLI process environment. ID tokens cannot authorize API calls.

```sh
WAS_TLS_CA=/etc/was/ca.pem target/was -operator -node https://192.0.2.10:8443 \
    -worker worker -create-only deploy inc target/increment.wasm
```

This example permits deploying `inc` only. Deletion requires a `delete` list and the matching scope. The journal records allowed and denied changes by verified subjects. Invalid credentials return 401 before a decision. If the result is unknown, inspect worker state before retrying.

## Rehearse on two hosts

Build both checkouts. From the server host run `python3 tests/operator_peer.py USER@PEER /absolute/peer/checkout SERVER_IPV4`. The client needs network access to a temporary TLS port. The test issues disposable signed credentials, deploys a guest, checks a denied deletion and then deletes it with the correct scope.

The test also copies a journal export over SSH. It compares a digest kept on the source with the remote copy before and after a deliberate edit. Both test copies are temporary. For retention, keep an independent protected digest and retain the original journal until the archive has been verified. This rehearsal does not exercise a live login provider or immutable storage.
