---
default: patch
---

# Fixed inbound peers exceeding the inbound peer limit

Peers whose address is already connected are now rejected instead of replacing the existing peer, and the inbound limit is rechecked after the handshake.
