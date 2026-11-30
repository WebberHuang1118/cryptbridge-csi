# Validation

Validation uses `ipxe.yaml`: three amd64 Harvester nodes, Kubernetes
`v1.36.6+rke2r1`, Longhorn `v1.13.0`, and the existing `longhorn` StorageClass
with the v1 engine, immediate binding, three replicas, and expansion enabled.
The earlier test installation on `95.yaml` was removed when the lab changed.

The development image is published as `webberhuang/cryptbridge-csi:dev-ipxe1`.
The final release digest and completed integration results will be recorded after
the release candidate passes the suite.

Completed checks so far:

- Unit and Unix-socket CSI contract tests under Go's race detector; `go vet`.
- Helm lint, CRD API-server validation, and installation on all three nodes.
- Real disposable loop-device LUKS2 initialization, wrong-key rejection, UUID
  checks, mapper sizing and expansion, shrink rejection, interrupted initialization
  handling, and rejection of an existing filesystem signature.
- ext4 provisioning, online expansion while writing, controller/node/helper
  restarts, helper eviction protection, same-node consumers, wrong-key recovery,
  orderly movement to another node, and deletion.

XFS, raw block, exclusive-consumer, missing-Secret, and final release checks are
still in progress. Destructive node-loss and infrastructure fencing are not run
on this shared lab. No CSI conformance certification or compatibility claim for
other backends is implied by these tests.
