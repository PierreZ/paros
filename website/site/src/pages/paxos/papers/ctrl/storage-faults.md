---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: storage-faults
scenes: "storage-faults storage-faults-2"
description: A few blocks return an error or wrong bytes, and the file system often passes the fault on.
---

A crash stops a whole machine. A disk can fail in a smaller way: the machine runs, but a few blocks are
bad. What does the storage system see?

<div data-scene="storage-faults"><p class="aside">The animation needs JavaScript.</p></div>

**A bad block shows itself in one of two ways: as an error, or as wrong bytes with no error. The storage
system must handle both.**

| Fault | What happens |
|---|---|
| Block error (latent sector error) | The device finds a problem with a block and returns an error at the access. |
| Corruption | The block has wrong data. The cause can be a lost or a misdirected write, which the device may not detect. |

<div data-scene="storage-faults-2"><p class="aside">The animation needs JavaScript.</p></div>

## How often, and why?

Such faults are rarer than failures of a whole machine. But in a large system, rare failures become
common.

- Studies show that block errors are common, on flash and on hard drives. Studies and reports also show
  corruption in the real world.
- The causes are media errors, program and read disturbance, and bugs in firmware, device drivers and file
  systems.

## Why not RAID on each node?

RAID-like storage keeps several copies on each node. But many deployments want cheap disks, and the
data is already on several nodes. More copies on each node are a waste, so the system must use the copies
that it has.

All of this is section 2.1. The blocks of the second drawing are our example.

<aside class="callout" data-tag="In paros">
<p>The store checks its records when it loads. A running node also
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs">reads its store again in small parts</a> (the scrub). A damaged entry stops the
node, and after the restart the node repairs it from its peers.</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../fault-model/">Which faults does CTRL expect?</a>, <a href="../detect/">How does a node detect a faulty item?</a></nav>
