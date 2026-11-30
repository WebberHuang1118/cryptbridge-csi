# Architecture

```mermaid
flowchart LR
    W[Workload PVC] --> C[CryptBridge CSI]
    C --> B[Backing block PVC]
    B --> D[Base CSI driver]
    D --> H[Helper pod: /dev/base]
    H --> E[Private host device export]
    E --> L[LUKS2 / dm-crypt]
    L --> F[Filesystem or decrypted block]
    F --> W
```

The controller creates a `CryptVolume` record and a backing block PVC with a
deterministic name. Kubernetes provisions the PVC using `baseStorageClass`.
The record pins PVC/PV UIDs, which prevents adopting a replacement volume after
an accidental deletion. Binding rejects topology-restricted PVs, non-CSI PVs,
and devices that do not satisfy the backing-capacity requirement.

`ControllerPublishVolume` reserves a single node and attachment generation in
the record. The helper is scheduled onto that node and consumes the backing PVC
through the standard `volumeDevices` interface. It bind-mounts `/dev/base` into
`/var/lib/cryptbridge/exports/<volume>/<generation>/device`. A sibling JSON file
records the volume, PVC, helper, node, generation, and device identities.

The node plugin checks both the live helper and this handoff. It does not inspect
the base driver's private kubelet paths or call its CSI socket. `NodeStageVolume`
records initialization intent, verifies or formats LUKS2, verifies the supplied
passphrase, opens the mapper, and prepares a filesystem or block staging mount.
`NodePublishVolume` binds the prepared object into the workload target.

The cryptsetup policy is LUKS2, AES-XTS with a 512-bit key, 4 KiB sectors, a 16 MiB
data offset, Argon2id, a 64 MiB PBKDF memory budget, and one PBKDF worker. Commands
use argument arrays and standard input for passphrases. No shell interprets keys.

Filesystem format/mount and resize operations use Kubernetes `mount-utils`.
The mapper size is capped to granted payload capacity even if the backing driver
rounds allocations upward. Expansion first grows the backing PVC, waits for its
PV capacity, then waits for the actual node device to grow before resizing the
mapper and filesystem.

## Durable state

`CryptVolume.spec` contains immutable provisioning identity and a monotonically
increasing requested capacity. Its `status` field contains backing identities,
confirmed capacity, attachment ownership, and initialization progress. Both are
updated transactionally through the main custom-resource endpoint; there is no
separate status subresource. Kubernetes resource versions detect conflicting
updates. The controller runs as one replica using a Recreate deployment strategy.

Per-volume host file locks serialize node operations across container restarts.
Actual mounts and device-mapper state remain authoritative. Unstage checks kernel
mount information for outstanding consumers before closing a mapper.

Cleanup is ordered: workload bind mounts, staging mount, dm-crypt mapping, helper
export, helper pod, base attachment, backing PVC, then volume record. A volume
record finalizer prevents accidental garbage collection during this process.
Controller retries and a bounded reconciliation loop repair helper creation and
complete requested deletion. They never infer permission to detach from a timeout.

## Backend contract

- Fresh, empty raw block volumes; no prepopulated images or restored data.
- A registered CSI driver and an expandable Immediate-binding StorageClass.
- No PV node affinity or zonal/local accessibility restrictions.
- Exclusive single-node use, with attachment and expansion working for a raw
  block PVC held by a long-lived helper pod.
- Backend reclaim policy controls what happens after deletion of the backing PVC.

Supporting another backend requires exercising the integration suite against it.
Generic Kubernetes APIs make the implementation independent of Longhorn, but
they do not establish compatibility with every driver without testing.
