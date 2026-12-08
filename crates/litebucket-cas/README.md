# litebucket-cas

Zero-dependency AWS SigV4 S3 / Cloudflare R2 / Laravel Cloud Object Storage client with conditional CAS (`If-None-Match: *` and `If-Match`), HTTP Range GETs, and fenced distributed leases.

Part of [LiteBucket](https://litebucket.dev).

## Features

- Pure-Rust AWS SigV4 signing (path-style and virtual-hosted-style) with secret buffer zeroization.
- Conditional CAS PUTs (`put_if_none_match`, `put_if_match`) without unsafe auto-retries on ambiguous transport errors, plus conditional `If-None-Match` GETs (`get_object_if_none_match`) returning `304 Not Modified` with 0 bytes downloaded for unchanged manifest/lease polls.
- 3-env-var AWS S3 defaults (`LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` — endpoint defaults to `https://s3.<region>.amazonaws.com`), automatic `LARAVEL_CLOUD_DISK_CONFIG` discovery (with `LITEBUCKET_DISK` selector), automatic hostname detection for AWS S3 (`*.amazonaws.com`, virtual-hosted) vs. Cloudflare R2 (`*.r2.cloudflarestorage.com`, path-style, `auto` region) / MinIO, and isolated `LITEBUCKET_*` credential groups so unrelated `AWS_*` vars never bleed across.
- Fenced distributed leases (`FencedLease` / `BlockingFencedLease`), SSRF peer URL validation, and bounded/prefix-checked `ListObjectsV2` pagination.

## License

MIT
