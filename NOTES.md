# Notes

Team: Ali Kadirzhan, Sanzhar Nurseit

**How to run my image:**
Pull the published image from GHCR (replacing `<SHA>` with the latest commit SHA on `main`) and start the three-node cluster with `compose.yml`:

    docker pull ghcr.io/326poooower/cdc-lab2-mcs-2501-ali-kadirzhan---sanzhar-nurseit:<SHA>
    IMAGE=ghcr.io/326poooower/cdc-lab2-mcs-2501-ali-kadirzhan---sanzhar-nurseit:<SHA> docker compose up

Each container exposes port `8000` (mapped to `8001`, `8002`, and `8003` on `127.0.0.1`) and reads `NODE_ID` and `PEERS` from the environment.

**One design decision and why:**
We used one dedicated FIFO background worker (`PeerSender`) per peer with short HTTP timeouts (`0.25s`) and `Connection: close`, instead of blocking client handlers or spawning an unbounded retry thread per message. During blackhole network cuts, client calls (`/say`, `PUT /kv/<key>`, `/transfer`) still answer immediately without hanging, retries recover quickly after `heal()`, and each peer link stays strictly FIFO—which Chandy-Lamport snapshots require so markers do not overtake in-flight transfers.

**One bug I had, how I found it, and a link to the commit that fixed it:**
Initially, `test_lamport_clock`, `test_vector_clock`, and `test_causal_order` all timed out after 20 seconds because `_can_deliver()` compared the sender's vector clock counter (which increments on both sends and receives) against `seen[sender] + 1` (which only counts sent messages), deadlocking replies in the pending buffer. We also missed `do_PUT` (causing HTTP 501 on `/kv/<key>`) and marked snapshots `"done": True` before receiving all peer markers. Running `./test.sh` exposed each failure, and fixing `_can_deliver()` to check only `msg["seen"]`, adding `do_PUT`, and tracking per-channel marker receipt fixed all 14 tests in commit [`ab4e14c`](https://github.com/326poooower/cdc-lab2-MCS-2501-Ali-Kadirzhan/commit/ab4e14c59742e648d49a2a78556bff15fc4459d6).
