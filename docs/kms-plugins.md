<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 The Karakoram Authors -->
# Writing a KMS plugin

**Losing the KMS key or access to it makes all encrypted cluster data, including
backups, permanently unrecoverable.** Keep old key versions available for every
retained cluster keyring and backup. See [ADR 0071](adr/0071-encryption-at-rest.md)
for the key hierarchy and threat model.

## Contract and trust boundary

A compiled-in plugin is one package under `internal/kms/<name>`. Its `init`
registers a `kms.Plugin`; `internal/kms/plugins` blank-imports every implementation.
The executable imports that registry once, registering the same implementations
in both control-plane and member-agent roles. No dynamically loaded code is used.

The control-plane half normalizes public JSON, validates credential shape and
opens a `kms.Keystore`. Its operations are:

- `Identity`: public key name, latest version, minimum decryptable version and
  rewrap capability; also the health probe.
- `Wrap`: encrypt a cluster root key, authenticating the supplied associated data.
- `Unwrap`: decrypt for the **create-time escrow check only**. The caller compares
  the key and zeroes it. Routine unlock must not call this operation.
- `Rewrap`: change the wrapping key version without exposing plaintext to the
  control plane. Return `ErrUnsupported` if the KMS cannot do this.
- `Delegate`: ask the KMS for a short-lived, single-use handle for one decryption.
  TTL is supplied by the caller, not stored in public configuration. The caller
  receives no plaintext. Return the handle and its actual expiry.
- `Close`: zero owned credential and token byte buffers and close idle transports.
  Every successful `Open` must immediately be paired with `defer keystore.Close()`.
  Clear serialized credential-bearing request buffers after use; never retain
  credentials or session tokens in immutable strings.

The agent half, `Redeem(ctx, public, handle, aad)`, receives **only public
configuration, the delegation handle and the expected associated data**. It must
obtain plaintext directly from the KMS, without a reusable KMS credential, and
authenticate the binding before returning a key. Both `Unwrap` and `Redeem` MUST
return `ErrKeyMismatch` for wrong associated data or malformed binding envelopes.
A second redemption or expired handle fails. Callers zero returned key bytes and
check the key check value before starting the engine.

Plugins never see engine keys, the agent-side KV broker or backup contents. Public
configuration is API-visible and delivered to agents: never include credentials in
it. Reject unknown fields and return deterministic, idempotently normalized JSON.
Credentials are opaque bytes supplied separately; `ValidateCredential` checks
shape only, without contacting the KMS. The automatic-mode credential is sealed
by the control plane; a manual credential is used once and never persisted.
Retain credentials only for the opened keystore's lifetime.

A plugin unable to delegate returns `ErrUnsupported`, never disguises a plaintext
key as a handle. Such a provider cannot satisfy the normal unlock contract. Any
future explicitly approved plaintext-relay design must document its weaker
property: the control plane sees the root key on every unlock, unlike native
single-use KMS delegation. It must not be introduced as a silent fallback.

### Errors and sensitive material

Use `errors.Is`-compatible errors wrapping the sentinels in `internal/kms/kms.go`:

| Sentinel | Meaning |
| --- | --- |
| `ErrInvalidConfig` | Invalid public configuration or credential shape |
| `ErrUnreachable` | Transport failure, timeout, server failure or malformed server response |
| `ErrDenied` | KMS authentication or authorization failure |
| `ErrKeyMismatch` | Wrong key, tampered ciphertext or wrong associated data |
| `ErrDelegationSpent` | Single-use handle redeemed already, invalid or expired |
| `ErrUnsupported` | Optional capability not implemented |

The control plane maps `ErrUnreachable` to `kms_unreachable`, `ErrDenied` to
`kms_denied`, and other key-operation failures to `kms_error`, all with HTTP
**424 Failed Dependency**. A required KMS operation failed, not Karakoram
authentication; using a non-5xx status keeps the structured diagnostics intact
through ingress that replaces server-error bodies. Invalid configuration and
unsupported capabilities remain HTTP 400 `invalid_request`. Clients should use
the stable code, not infer a KMS failure category from status alone; correct
connectivity, access or key configuration before retrying.

Never log credentials, plaintext, ciphertext, delegation handles, raw requests or
responses. Do not wrap transport errors or server response bodies in diagnostics:
URLs, headers and bodies can contain sensitive material. The same prohibition
applies to events, audit details, operation checkpoints and error strings. Keep
errors static and classified; use public key identity for operator diagnostics.
Use bounded responses, request deadlines, authenticated TLS and explicit redirect
policy. Do not forward credentials across redirects.

## Vault and OpenBao reference

Plugin type: `vault`. It uses the HTTP API directly, supporting HashiCorp Vault and
OpenBao Transit with token or AppRole authentication. Required key types are
`aes256-gcm96` (recommended), `aes128-gcm96` or `chacha20-poly1305`. Other key types
are refused by `Identity`.

Vault 2.2.2 and OpenBao 2.7.1 enforce native `associated_data` on encrypt/decrypt,
but their Transit rewrap does not support it: rewrapping ciphertext encrypted
with nonempty native AAD fails. The plugin therefore does **not** send native
`associated_data`. It encrypts an authenticated plaintext envelope instead:
ASCII `kkw1`, unsigned-varint byte length of the caller's AAD, the AAD bytes,
then the key bytes. The complete envelope is encrypted by Transit AEAD. `Unwrap`
and agent-side `Redeem` validate the format and compare the embedded binding
in constant time before returning only the key. Envelope buffers are zeroed.
Native rewrap preserves the entire encrypted binding without exposing plaintext
to the control plane. A binding mismatch on redemption consumes that delegation
and fails closed. This is not a plaintext-relay fallback.
The [Transit API reference](https://developer.hashicorp.com/vault/api-docs/secret/transit#rewrap-data)
lists the native rewrap parameters. The integration suite probes native AAD
enforcement separately from the envelope-based full lifecycle.

Example public configuration:

```json
{
  "address": "https://kms.example.com:8200",
  "transitMount": "transit",
  "keyName": "karakoram",
  "auth": "token"
}
```

`transitMount` defaults to `transit`. Optional fields: `namespace` (sent as
`X-Vault-Namespace`), `caPEM` (PEM CA bundle replacing system roots) and
`tlsServerName` (certificate verification name). HTTPS and TLS 1.2 or newer are
required; loopback `http://127.0.0.1` or `http://localhost` is permitted only for
local testing. Do not put a token, secret-id or `delegationTTL` into this JSON.
The credential for `auth: token` is the raw token string.

Create the Transit key using an administrative credential:

```sh
vault secrets enable transit
vault write transit/keys/karakoram type=aes256-gcm96
```

### Least-privilege policies

Automatic-mode policy (only the named key; no rotate, export, mount management,
KV access or wildcard paths):

```hcl
path "transit/encrypt/karakoram" { capabilities = ["update"] }
path "transit/decrypt/karakoram" { capabilities = ["update"] }
path "transit/rewrap/karakoram" { capabilities = ["update"] }
path "transit/keys/karakoram" { capabilities = ["read"] }
```

Create a token without the default policy and securely supply it as the provider's
write-only credential. Do not paste issued credentials into shell history, logs or
configuration returned by the API.

A manual-mode **unlock-only** token needs just:

```hcl
path "transit/decrypt/karakoram" { capabilities = ["update"] }
```

The create-time escrow check also needs encrypt, decrypt and read-key permission;
manual rotation needs rewrap permission. Use an appropriately scoped one-time
credential for those operations. The unlock token does not need permission on
`sys/wrapping/*`: the KMS-issued wrapping token itself authorizes its lookup and
single-use redemption.

Human unlock authorizes only data members with a fresh `Locked` report and binds
each delegation to that agent process's session. If no member qualifies, the API
returns `409`, with non-secret per-member state reasons only for callers that can also read the cluster; a partial unlock returns
only the members actually authorized. An agent/container restart requires a new human request.

`Delegate` sends `X-Vault-Wrap-TTL` on Transit decrypt and accepts only wrapping
metadata, not plaintext. `Redeem` checks `sys/wrapping/lookup` for the exact
`<transitMount>/decrypt/<keyName>` creation path before calling
`sys/wrapping/unwrap`. These calls authenticate with the wrapping token only.
A wrong origin fails closed without redeeming it.

### AppRole

Enable AppRole, install the narrow policy above as `karakoram`, then configure a
role using an administrative credential:

```sh
vault auth enable approle
vault write auth/approle/role/karakoram \
  token_policies=karakoram token_no_default_policy=true
vault read auth/approle/role/karakoram/role-id
vault write -f auth/approle/role/karakoram/secret-id
```

Set public fields `auth: "approle"`, `roleId: "<public role-id>"`, and optionally
`approleMount` (default `approle`). Supply the **secret-id alone** as the private
credential. The keystore logs in at `auth/<approleMount>/login`, caches its session
token in memory and retries login once after a 403. Secret-id usage/expiry must
permit those logins for the intended operation lifetime; single-use secret-ids
cannot support a later re-login. No session or secret-id is sent to member agents.

### Rotation

Rotate the external key with an independently authorized administrative identity:

```sh
vault write -f transit/keys/karakoram/rotate
```

Then invoke Karakoram's cluster encryption rotation operation
(`POST /clusters/{cluster}/encryption/rotate`; supply a one-time credential in
manual mode). Karakoram rewraps every keyring entry under the newest Transit key
version without reading the root keys. Keep older versions decryptable while any
retained ciphertext or backup still references them. This does not rotate the
cluster root key itself.

## Adding another implementation

For example, an AWS KMS integration would live entirely in `internal/kms/awskms`
and register from its package initializer:

```go
func init() {
    kms.Register(kms.Plugin{
        Type: "awskms",
        Description: "AWS KMS",
        Normalize: normalize,
        ValidateCredential: validateCredential,
        Open: open,
        Redeem: redeem,
    })
}
```

Implement those four functions and a type satisfying `kms.Keystore` in that same
package. Keep provider-specific clients and configuration there. Add one blank
import of that package to `internal/kms/plugins/plugins.go`; no control-plane or
agent dispatch switch is needed. Evaluate actual KMS delegation semantics before
claiming support: a decrypt API alone is not single-use delegation. Unsupported
capabilities must return the sentinel rather than emulate stronger guarantees.

### Test expectations

Use HTTP fakes for normalization, unknown fields, credentials, every operation,
authenticated binding envelopes (including malformed and mismatched bindings),
namespace/TLS handling, timeout/transport and error
classification, malformed/oversized responses, AppRole caching and bounded
re-login, wrong delegation origin and single-use redemption failure. Never print
sensitive fixtures on failure.

The Vault integration test starts disposable loopback dev servers, enables
Transit, creates an AEAD key, installs a narrow policy and creates an AppRole. It
exercises native associated-data enforcement separately, plus token and AppRole
identity, envelope wrap/unwrap and wrong-binding rejection, external
rotation/rewrap and delegate/redeem/second-redeem failure on each binary.
It is skipped unless these variables are set:

```sh
KARAKORAM_TEST_VAULT_BIN=/path/to/vault \
KARAKORAM_TEST_OPENBAO_BIN=/path/to/bao \
go test ./internal/kms/... -run TestTransitIntegration -v
```

Run unit tests with `go test ./internal/kms/...` and build the executable to check
registration with `go build ./cmd/karakoram`. Test each supported server version
with real associated-data tampering before shipping a plugin.
