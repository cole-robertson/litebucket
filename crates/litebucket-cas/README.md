# litebucket-cas

Zero-dependency AWS SigV4 S3 / Cloudflare R2 / Laravel Cloud Object Storage client with conditional CAS (`If-None-Match: *` and `If-Match`), HTTP Range GETs, and fenced distributed leases.

Part of [LiteBucket](https://litebucket.dev).

## Features

- Pure-Rust AWS SigV4 signing (path-style and virtual-hosted-style).
- Conditional CAS PUTs (`put_if_none_match`, `put_if_match`) without unsafe auto-retries on ambiguous transport errors.
- Automatic environment discovery across `LITEBUCKET_*`, `S3_*`, `FILESYSTEM_*` (Laravel Cloud Object Storage), and `AWS_*`.
- Fenced distributed leases (`FencedLease` / `BlockingFencedLease`).

## License

MIT
