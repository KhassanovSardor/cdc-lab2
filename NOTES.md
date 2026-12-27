# Notes

Team: Sardor Khassanov (solo)

**How to run my image:**

The tag is the full SHA of the commit. From the repository root:

```bash
export IMAGE=ghcr.io/khassanovsardor/cdc-lab2:$(git rev-parse HEAD)
docker compose up -d     # node-a, node-b, node-c on ports 8001-8003
curl -X POST localhost:8001/say -d '{"text":"hi"}'
curl localhost:8002/log
docker compose down
One design decision and why:

Causal delivery does not use the vector clock. The vector clock counts both sends and receives, so a jump
in it cannot show whether a message is missing. Each message therefore also carries its sender's sequence
number and the number of messages the sender had delivered from each node. A receiver holds a message until
it has the sender's previous message and all of those dependencies. The public vc keeps the meaning the
assignment asks for, and delivery order stays easy to check.

One bug I had, how I found it, and a link to the commit that fixed it:

After my Part 5 changes, two tests that cover earlier parts failed. In test_vector_clock, the message
"second" had the wrong vc: I was sending the delivery counters, which ignore receive events. In
test_causal_order, node-c showed "answer" while it was cut off from node-a, because node-b re-sent other
nodes' messages and so passed "question" on to node-c. I fixed it by keeping the vector clock and the
delivery counters separate and by having each node replicate only its own messages.

Fix: https://github.com/KhassanovSardor/cdc-lab2/commit/a1d2336ebbd23d57eb821640315cbef4d8033056
