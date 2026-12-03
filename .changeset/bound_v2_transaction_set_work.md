---
default: patch
---

# Bound the work done when adding v2 transaction sets to the pool

Sets containing transactions that spend no elements, invalid ephemeral outputs or invalid file contract revisions are now rejected before locking the chain manager, and sets with duplicate transactions or whose new transactions exceed the max block weight are rejected before their proofs are updated.
