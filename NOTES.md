# Notes

Team: Baimakhan Almaz (solo)

**How to run my image:**

```sh
git clone https://github.com/Kraken1239/cdc-lab2.git
cd cdc-lab2
export IMAGE=ghcr.io/kraken1239/cdc-lab2:$(git rev-parse HEAD)
docker pull "$IMAGE"
docker compose up -d
```

To build and test locally, run `./test.sh`.

**One design decision and why:**

I use a separate FIFO queue and background HTTP worker for each peer. A node updates its local state and answers immediately, even if another node is unreachable. The worker retries the same envelope until it is acknowledged; a sender ID and sequence number prevent duplicate processing. FIFO delivery also ensures that a snapshot marker cannot pass an earlier transfer on the same channel.

**One bug I had, how I found it, and a link to the commit that fixed it:**

A connection could close while the server flushed HTTP response headers, but only the response body write was protected against a broken pipe. A regression test simulated a disconnect at `end_headers()` and reproduced the exception. The fix protects the complete response write. See [implementation with the fix](https://github.com/Kraken1239/cdc-lab2/commit/080aa56710e121e57d0647d791bcdd144dc043b5).

**Verification:** All 14 original test functions passed on a local three-node HTTP harness with simulated network partitions, including both snapshot tests. GitHub Actions runs the original Docker-based suite and publishes the image.
