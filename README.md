# CryptBridge CSI

CryptBridge adds LUKS2 encryption over a compatible Kubernetes block CSI driver.
Workloads request an ordinary PVC and receive an ext4/XFS filesystem or a decrypted
raw block device. The backing CSI driver stores ciphertext and handles its own
provisioning, replication, and transport.

Release image: `docker.io/webberhuang/cryptbridge-csi:v0.1.0`.

The initial implementation targets Linux amd64 and Kubernetes 1.36 or newer.
Longhorn's v1 engine is the integration backend. Other drivers must provide fresh,
empty raw block volumes, immediate binding, expansion, and access from every node
eligible to run CryptBridge. Local/zonal storage, RWX, snapshots, clones, imports,
key rotation, and Windows are not implemented.

## Install

The chart deploys a controller, node DaemonSet, pinned standard CSI sidecars, RBAC,
and the `CryptVolume` CRD. The node plugin needs device-mapper/dm-crypt support in
the host kernel, privileged containers, host IPC, and bidirectional mount
propagation. Cryptsetup and filesystem utilities are included in the image.

```sh
helm upgrade --install cryptbridge charts/cryptbridge-csi \
  --namespace cryptbridge-system --create-namespace

kubectl create namespace encrypted-app
openssl rand -base64 32 | kubectl -n encrypted-app create secret generic cryptbridge-key \
  --from-file=passphrase=/dev/stdin
kubectl apply -f examples/storageclass.yaml
kubectl -n encrypted-app apply -f examples/filesystem.yaml
```

Set `baseStorageClass` in the example to your existing backing StorageClass.
The example uses `longhorn` for the Harvester lab. Its CDI annotations let Harvester
accept the class; they are inert on ordinary Kubernetes clusters. Change
`csi.storage.k8s.io/fstype` to `xfs` in a separate StorageClass for XFS.

Use [the raw block example](examples/block.yaml) for `volumeMode: Block`.
The driver supports single-node writer modes, including ReadWriteOncePod. It does
not provide a shared filesystem or enable VM live migration.

The chart pins the release image by digest. Set `image.digest=sha256:...` to
select another digest, or clear `image.digest` when overriding `image.tag`. Registry,
tag, pull Secret, kubelet root, state directory, resource limits, and scheduling
settings are configurable in [values.yaml](charts/cryptbridge-csi/values.yaml).
One installation per cluster is supported; run the controller with one replica.

## Keys and data

The `passphrase` Secret is supplied by Kubernetes to `NodeStageVolume` and
`NodeExpandVolume`. The controller and attachment helper do not receive it. The
driver passes its exact bytes to cryptsetup through standard input and does not
log request bodies or key material. Each LUKS volume gets its own randomly
generated volume key, even if several volumes use one passphrase Secret.

Back up Secrets and CryptVolume records independently of Helm. Kubernetes Secrets
require appropriate API access controls and encryption at rest in the cluster.
Losing a key or its LUKS header can make the volume unrecoverable. Editing a Secret
does not rotate a volume's passphrase: restore the original value to unlock it.

The encryption boundary is the backing block device. Workloads and privileged
node administrators can access decrypted data while it is mapped. Discards are
not enabled on the dm-crypt mapping.

The backing request includes a 16 MiB LUKS header; the decrypted device exposes
the requested payload capacity, rounded to 4 KiB. Filesystem metadata consumes
part of that capacity, as with ordinary filesystem PVCs.

## Operation

```sh
kubectl -n cryptbridge-system get cryptvolumes
kubectl -n cryptbridge-system logs deployment/cryptbridge-controller -c driver
kubectl -n cryptbridge-system logs daemonset/cryptbridge-node -c driver
kubectl -n encrypted-app patch pvc encrypted-fs --type merge \
  -p '{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}'
```

Each attached volume has one helper pod in `cryptbridge-system`. Its PDB prevents
voluntary eviction while the workload is using storage. Remove consuming workloads
first when draining a node; CryptBridge then closes the mapper and removes the
helper. Directly deleting helper pods bypasses this protection and can interrupt
storage. Container restarts keep the backing PVC attached.

Backing credentials referenced by a base StorageClass must be available in the
namespace its templates resolve to. `${pvc.namespace}` in the **base** class is
`cryptbridge-system`; the same token in the **outer** class is the workload's
namespace. CryptBridge does not copy Secrets between namespaces.

See [architecture](docs/architecture.md) and [recovery](docs/recovery.md) for
attachment ordering, restart recovery, retention, and node-loss handling.

## Build and test

```sh
make test lint build chart
make image VERSION=dev-local
make push VERSION=dev-local
make integration KUBECONFIG=/path/to/lab.yaml
```

The integration command uses the explicitly supplied cluster and the `longhorn` base
class by default. It creates a labelled test namespace and StorageClasses, runs
filesystem/block, cross-node reattachment, and recovery scenarios, and removes its test resources on
success. Failed resources remain available for diagnosis. Clean a failed run
using the printed run ID:

```sh
python3 tests/integration.py --kubeconfig /path/to/lab.yaml \
  --cleanup --run cb-e2e-EXACT-RUN-ID
```

The opt-in `make device-test` requires a privileged Linux environment and creates
only its own sparse file and loop device. It never selects an existing disk.
See [validation](docs/validation.md) for executed checks and remaining coverage.

## Uninstall

Delete workloads and allow their volumes to unstage before removing the chart.
Delete or deliberately retain their PVCs, then run `helm uninstall cryptbridge
-n cryptbridge-system`. Helm leaves the CRD, CryptVolume records, backing PVCs,
and operator-managed keys in place. Keep the namespace while any retained volume
exists. Removing the driver while volumes are active prevents normal CSI cleanup.
