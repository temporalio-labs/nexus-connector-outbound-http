# Encryption

The Outbound Connector can encrypt every payload it sends to Temporal and decrypt every payload it
reads, so your requests and responses reach Temporal, and Temporal Cloud, only encrypted. It uses a
**payload codec**, the standard Temporal mechanism: the same codec your own workers use, and the
same codec server the Temporal UI uses to show payloads decrypted.

```
 your workflow ──encrypt──▶ Temporal ──▶ Outbound Connector ──decrypt──▶ HTTP API
 (codec)                    (ciphertext)  (same codec)
```

**Everything that reads these payloads must use the same codec and keys**: your callers' workers,
the Outbound Connector, and the codec server behind the Temporal UI if you want to read payloads
there. The connector sees plaintext, since it sends your request to the HTTP API, so run it where
you would run any code that handles the data.

## Turn it on

### With a codec server (no code)

Point the Outbound Connector at your codec server:

```bash
export TEMPORAL_CODEC_ENDPOINT=https://codec.example.com
export TEMPORAL_CODEC_AUTH="Bearer <token>"     # if the server wants an Authorization header
```

Or set them in the temporal CLI's profile file, which the Outbound Connector reads like the CLI
does:

```toml
[profile.default.codec]
endpoint = "https://codec.example.com"
auth = "Bearer <token>"
```

At startup the connector checks the codec works, and waits, logging why, until it does. Keep the
codec server up while the connector runs, and close to it: each request makes a few calls to it. If
the codec server is down when a response needs encrypting, the attempt is retried, and **the request
is sent again**, a `POST` included.

### With a codec compiled in

To skip the codec server, build the Outbound Connector with your codec. Add a file to the `codec`
package, such as `nexus-connector-shared/codec/mycodec.go`:

```go
package codec

import "example.com/yourcompany/temporalcodec"

func init() { PayloadCodecs = append(PayloadCodecs, temporalcodec.New()) }
```

then build as usual (`go build -o bin/ ./cmd/outbound`).

## What is encrypted

Each request and response, and each error's message and details (including the HTTP response). Not
encrypted: whether an error is retryable, the activity ID, and the endpoint, service and operation
names. The HTTP API gets the request decrypted, so use `https` URLs.

**To read encrypted errors, your workers need the matching failure converter:**
`temporal.NewDefaultFailureConverter` with your data converter and `EncodeCommonAttributes: true`.
Without it, a worker sees the message `Encoded failure`.

API keys are never in payloads at all: a request names a secret, and its value stays on the
connector (see [API keys and secrets](usage.md#api-keys-and-secrets)).

## Try it in the demo

The test workflow ([Testing](testing.md#test-workflow)) can run encrypted end to end, with a demo
codec and codec server. They are for the demo only: a real codec gets its keys from a key
management service.

1. Pick a passphrase and use it in every terminal below:

   ```bash
   export DEMO_ENCRYPTION_KEY="correct horse battery staple"
   ```

2. Start the demo codec server (its own terminal):

   ```bash
   go run ./nexus-connector-shared/test/encryption/codecserver     # serves http://localhost:8089
   ```

3. Start Temporal with the UI using it ([Setup](setup.md#1-start-temporal) step 1, with one more
   flag):

   ```bash
   temporal server start-dev \
     --dynamic-config-value activity.enableCallbacks=true \
     --namespace connectors \
     --namespace http-testcaller \
     --ui-codec-endpoint http://localhost:8089
   ```

4. Create the endpoint and start the Outbound Connector as in [Setup](setup.md), with this in the
   Outbound Connector's terminal:

   ```bash
   export TEMPORAL_CODEC_ENDPOINT=http://localhost:8089
   ```

   Then run the test workflow as in [Testing](testing.md#test-workflow), with `DEMO_ENCRYPTION_KEY`
   set in the test caller's worker's and starter's terminals.

5. See that Temporal holds only ciphertext. The UI shows payloads decrypted; the CLI shows what
   Temporal stores:

   ```bash
   temporal workflow show --namespace http-testcaller --workflow-id <the ID the starter printed> --output json | grep -m3 encoding
   ```

   Each payload's `encoding` is `binary/encrypted`.

The demo's encryption is in `testcaller/client.go`, between `BEGIN ENCRYPTION (optional)` and
`END ENCRYPTION (optional)`, plus an import marked `ENCRYPTION (optional)`. Delete them to copy the
test caller without encryption, or replace the demo codec with yours.

## Troubleshooting

- **`Can't use the payload codec yet`** at startup: the codec server isn't reachable, or refused the
  request (`Unauthorized`: check `TEMPORAL_CODEC_AUTH`). The connector waits; fix it and it carries
  on.
- **A worker fails to decode payloads with encoding `binary/encrypted`**: that worker has no codec,
  or a different one. Give every worker the same codec and keys.
- **The UI shows `binary/encrypted` payloads**: start it with the codec server
  (`--ui-codec-endpoint` for the dev server; on Temporal Cloud, set the codec server in the UI's
  settings).
