# cloudbench

A small local AWS emulator: one Go binary, standard library only, serving SQS
and S3 on localhost with in-memory state. State is lost when the process exits.

## Run

```sh
make build
./bin/cloudbench                      # listens on 127.0.0.1:4566
./bin/cloudbench -addr 127.0.0.1:0    # pick a free port; the address is logged to stderr
```

Point any SDK or the AWS CLI at it. Credentials are accepted but never verified.

```sh
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:4566 --no-cli-pager sqs create-queue --queue-name demo
aws --endpoint-url http://127.0.0.1:4566 --no-cli-pager s3api create-bucket --bucket demo-bucket
```

**Warning:** the server has no authentication. Keep it on loopback (the default).
Binding to a non-loopback address such as `-addr 0.0.0.0:4566` exposes an
unauthenticated, writable server to every host that can reach it.

S3 is path-style only. Requests with an `X-Amz-Target` header starting
`AmazonSQS.` go to SQS; everything else goes to S3.

## Develop

```sh
make test    # go vet + go test -race
make smoke   # builds, starts the binary on a free port, drives it with the aws CLI v2
```

## Supported operations

| Service | Operations |
| ------- | ---------- |
| SQS (AWS JSON 1.0) | CreateQueue (idempotent), GetQueueUrl, ListQueues (`QueueNamePrefix`), DeleteQueue, SendMessage (non-empty `MessageBody` only), ReceiveMessage (1-10 messages, `VisibilityTimeout`, long polling via `WaitTimeSeconds`), DeleteMessage (`ReceiptHandle` required), ChangeMessageVisibility, GetQueueAttributes (`ApproximateNumberOfMessages`, `ApproximateNumberOfMessagesNotVisible`, `VisibilityTimeout`), PurgeQueue |
| S3 (REST XML, path-style only) | ListBuckets, CreateBucket, HeadBucket, DeleteBucket, PutObject (including `aws-chunked` bodies, signed and `STREAMING-UNSIGNED-PAYLOAD-TRAILER`), GetObject (single `Range`), HeadObject, DeleteObject, ListObjectsV2 (`list-type=2` with `prefix`, `delimiter`, `max-keys`, `continuation-token`, `start-after`, `encoding-type=url`, `fetch-owner`) |

Receipt handles change on every receive, so a stale handle cannot delete a
message that was received again. Request bodies are bounded (`s3.DefaultMaxBodyBytes`,
`sqs.MaxRequestBytes`) and bucket and queue names are validated.

## Unsupported requests are rejected

Anything outside the table above fails loudly instead of being ignored, so a
test never passes against behaviour the emulator does not have:

- S3: any query sub-resource (`?acl`, `?tagging`, `?uploads`, `?versions`,
  `?versionId`, `?uploadId`, `?location`, ...), the `x-amz-copy-source` header
  (CopyObject), and ListObjects V1 (a bucket GET without `list-type=2`) return
  `501 NotImplemented` and change no state. The SDK's `x-id=<Operation>` query
  is accepted.
- S3: virtual-hosted-style requests (a multi-label DNS `Host` such as
  `bkt.localhost` or `bkt.s3.amazonaws.com`) return `501 NotImplemented`; use
  path-style addressing (`127.0.0.1:port`, `localhost:port` or `[::1]:port`).
- S3: `encoding-type=url` is implemented for ListObjectsV2; any other
  `encoding-type` value is `400 InvalidArgument`.
- SQS: `SendMessage` with `DelaySeconds` (other than 0), `MessageAttributes`,
  `MessageSystemAttributes` or FIFO fields, and `CreateQueue` with any attribute
  other than `VisibilityTimeout` (or with tags), return a 400 error.

## Not implemented yet

- DynamoDB
- FIFO and dead-letter queues
- Batch calls (SendMessageBatch, DeleteMessageBatch, ...)
- Multipart upload, CopyObject, tagging, ACLs, versioning, ListObjects V1
- Message delay, message attributes, per-queue retention/redrive settings
- Presigned URLs
- Persistence
- Signature verification

## License

MIT, see `LICENSE`.
