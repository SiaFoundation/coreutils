---
default: patch
---

# Fixed inbound peers exceeding the inbound peer limit

Peers are now tracked by their unique ID, so distinct peers behind the same address no longer replace each other, and the inbound limit is rechecked after the handshake.
