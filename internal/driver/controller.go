package driver

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (d *Driver) CreateVolume(
	ctx context.Context,
	req *csi.CreateVolumeRequest,
) (*csi.CreateVolumeResponse, error) {
	if req.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	if req.VolumeContentSource != nil {
		return nil, status.Error(codes.InvalidArgument, "snapshots and clones are unsupported")
	}
	if err := checkTopology(req.AccessibilityRequirements); err != nil {
		return nil, err
	}
	mode, fs, err := checkCaps(req.VolumeCapabilities)
	if err != nil {
		return nil, err
	}
	size, err := volumeSize(req.CapacityRange, fs)
	if err != nil {
		return nil, err
	}
	base := req.Parameters["baseStorageClass"]
	if base == "" {
		return nil, status.Error(codes.InvalidArgument, "baseStorageClass is required")
	}
	id := volumeID(req.Name)
	unlock, err := d.lock(ctx, id)
	if err != nil {
		return nil, err
	}
	defer unlock()
	vol, err := d.store.Get(ctx, id)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, err
	}
	if apierrors.IsNotFound(err) {
		if _, err := d.baseClass(ctx, base); err != nil {
			return nil, err
		}
		vol, err = d.store.Create(ctx, &Volume{
			ObjectMeta: metav1.ObjectMeta{Name: id, Namespace: d.cfg.Namespace},
			Spec: VolumeSpec{
				Name:      req.Name,
				BaseClass: base,
				Mode:      mode,
				FS:        fs,
				Bytes:     size,
				UUID:      uuid.NewString(),
			},
		})
		if apierrors.IsAlreadyExists(err) {
			vol, err = d.store.Get(ctx, id)
		}
		if err != nil {
			return nil, err
		}
	}
	if vol.Status.Deleting || !vol.DeletionTimestamp.IsZero() {
		return nil, status.Error(codes.Aborted, "volume is deleting")
	}
	if vol.Spec.Name != req.Name || vol.Spec.BaseClass != base || vol.Spec.Mode != mode ||
		vol.Spec.FS != fs ||
		vol.Spec.Bytes < req.CapacityRange.GetRequiredBytes() ||
		req.CapacityRange.GetLimitBytes() > 0 && vol.Spec.Bytes > req.CapacityRange.GetLimitBytes() {
		return nil, status.Error(codes.AlreadyExists, "name exists with incompatible parameters or capacity")
	}
	if err := d.ensurePVC(ctx, vol); err != nil {
		return nil, err
	}
	err = wait(ctx, func() (bool, error) {
		return d.bindPVC(ctx, vol.Name)
	})
	if err != nil {
		return nil, err
	}
	vol, err = d.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	topology, err := d.volumeTopology(ctx, vol, req.AccessibilityRequirements)
	if err != nil {
		return nil, err
	}
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{
		VolumeId: vol.Name, CapacityBytes: vol.Spec.Bytes, AccessibleTopology: topology,
	}}, nil
}

func (d *Driver) baseClass(ctx context.Context, name string) (*storage.StorageClass, error) {
	sc, err := d.kube.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if sc.Provisioner == d.cfg.Name {
		return nil, status.Error(codes.InvalidArgument, "recursive baseStorageClass is forbidden")
	}
	if sc.VolumeBindingMode != nil && *sc.VolumeBindingMode != storage.VolumeBindingImmediate {
		return nil, status.Error(
			codes.InvalidArgument,
			"base class must use Immediate binding",
		)
	}
	if sc.AllowVolumeExpansion == nil || !*sc.AllowVolumeExpansion {
		return nil, status.Error(codes.InvalidArgument, "base class must allow expansion")
	}
	if _, err := d.kube.StorageV1().CSIDrivers().Get(ctx, sc.Provisioner, metav1.GetOptions{}); err != nil {
		return nil, fmt.Errorf("base CSI driver is unavailable: %w", err)
	}
	return sc, nil
}

func owner(vol *Volume) []metav1.OwnerReference {
	return []metav1.OwnerReference{
		{APIVersion: Group + "/v1alpha1", Kind: "CryptVolume", Name: vol.Name, UID: vol.UID},
	}
}

func (d *Driver) ensurePVC(ctx context.Context, vol *Volume) error {
	api := d.kube.CoreV1().PersistentVolumeClaims(d.cfg.Namespace)
	pvc, err := api.Get(ctx, vol.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// Once a PVC has an identity it may never be silently replaced with an empty volume.
		if vol.Status.PVCUID != "" {
			return status.Error(codes.FailedPrecondition, "backing PVC disappeared")
		}
		mode := core.PersistentVolumeBlock
		pvc, err = api.Create(ctx, &core.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: vol.Name, Namespace: d.cfg.Namespace,
				Labels: map[string]string{Group + "/volume": vol.Name}, OwnerReferences: owner(vol)},
			Spec: core.PersistentVolumeClaimSpec{StorageClassName: &vol.Spec.BaseClass, VolumeMode: &mode,
				AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce},
				Resources: core.VolumeResourceRequirements{Requests: core.ResourceList{
					core.ResourceStorage: *resource.NewQuantity(vol.Spec.Bytes+HeaderBytes, resource.BinarySI),
				}},
			},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			pvc, err = api.Get(ctx, vol.Name, metav1.GetOptions{})
		}
	}
	if err != nil {
		return err
	}
	if err := checkPVC(vol, pvc); err != nil {
		return err
	}
	_, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
		if v.Status.PVCUID != "" && v.Status.PVCUID != string(pvc.UID) {
			return status.Error(codes.FailedPrecondition, "backing PVC identity changed")
		}
		v.Status.PVCUID = string(pvc.UID)
		return nil
	})
	return err
}

func checkPVC(vol *Volume, pvc *core.PersistentVolumeClaim) error {
	owned := false
	for _, ref := range pvc.OwnerReferences {
		if ref.UID == vol.UID {
			owned = true
		}
	}
	if !owned || pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != vol.Spec.BaseClass ||
		pvc.Spec.VolumeMode == nil || *pvc.Spec.VolumeMode != core.PersistentVolumeBlock ||
		vol.Status.PVCUID != "" && string(pvc.UID) != vol.Status.PVCUID {
		return status.Error(codes.FailedPrecondition, "backing PVC identity or configuration differs")
	}
	if !pvc.DeletionTimestamp.IsZero() {
		return status.Error(codes.FailedPrecondition, "backing PVC is deleting")
	}
	return nil
}

func (d *Driver) bindPVC(ctx context.Context, id string) (bool, error) {
	vol, err := d.store.Get(ctx, id)
	if err != nil {
		return false, err
	}
	pvc, err := d.kube.CoreV1().PersistentVolumeClaims(d.cfg.Namespace).Get(ctx, id, metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	if err := checkPVC(vol, pvc); err != nil {
		return false, err
	}
	if pvc.Status.Phase != core.ClaimBound {
		return false, nil
	}
	pv, err := d.kube.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	sc, err := d.baseClass(ctx, vol.Spec.BaseClass)
	if err != nil {
		return false, err
	}
	if err := checkPV(vol, pv, sc.Provisioner); err != nil {
		return false, err
	}
	capacity := pv.Spec.Capacity[core.ResourceStorage]
	if capacity.Value() < vol.Spec.Bytes+HeaderBytes {
		return false, nil
	}
	_, err = d.store.Change(ctx, id, func(v *Volume) error {
		if v.Status.PVUID != "" && v.Status.PVUID != string(pv.UID) {
			return status.Error(codes.FailedPrecondition, "backing PV identity changed")
		}
		v.Status.PV, v.Status.PVUID = pv.Name, string(pv.UID)
		// Capacity is confirmed by the base controller, not merely its PVC request.
		if capacity.Value() >= v.Spec.Bytes+HeaderBytes {
			v.Status.Bytes = v.Spec.Bytes
		}
		return nil
	})
	return err == nil, err
}

func checkPV(vol *Volume, pv *core.PersistentVolume, provisioner string) error {
	if pv.Spec.CSI == nil || provisioner != "" && pv.Spec.CSI.Driver != provisioner ||
		pv.Spec.CSI.VolumeHandle == "" ||
		pv.Spec.VolumeMode == nil || *pv.Spec.VolumeMode != core.PersistentVolumeBlock ||
		pv.Spec.ClaimRef == nil || string(pv.Spec.ClaimRef.UID) != vol.Status.PVCUID {
		return status.Error(codes.FailedPrecondition, "base PV must be a CSI block volume bound to the backing PVC")
	}
	if vol.Status.PVUID != "" && (string(pv.UID) != vol.Status.PVUID || pv.Name != vol.Status.PV) {
		return status.Error(codes.FailedPrecondition, "backing PV identity changed")
	}
	return nil
}

func (d *Driver) backingPV(ctx context.Context, vol *Volume) (*core.PersistentVolume, error) {
	if vol.Status.PV == "" || vol.Status.PVUID == "" {
		return nil, status.Error(codes.FailedPrecondition, "backing volume is not provisioned")
	}
	pv, err := d.kube.CoreV1().PersistentVolumes().Get(ctx, vol.Status.PV, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	// The pinned PV source was checked at binding and is immutable. A later
	// StorageClass deletion must not prevent attaching an existing volume.
	if err := checkPV(vol, pv, ""); err != nil {
		return nil, err
	}
	return pv, nil
}

func (d *Driver) DeleteVolume(
	ctx context.Context,
	req *csi.DeleteVolumeRequest,
) (*csi.DeleteVolumeResponse, error) {
	if err := checkID(req.VolumeId); err != nil {
		return nil, err
	}
	unlock, err := d.lock(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	defer unlock()
	_, err = d.store.Change(ctx, req.VolumeId, func(v *Volume) error {
		if v.Status.Node != "" || v.Status.Stage != "" {
			return status.Error(codes.FailedPrecondition, "volume is still attached")
		}
		v.Status.Deleting = true
		return nil
	})
	if apierrors.IsNotFound(err) {
		return &csi.DeleteVolumeResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	err = wait(ctx, func() (bool, error) { return d.deleteBacking(ctx, req.VolumeId) })
	if err != nil {
		return nil, err
	}
	return &csi.DeleteVolumeResponse{}, nil
}

func (d *Driver) deleteBacking(ctx context.Context, id string) (bool, error) {
	vol, err := d.store.Get(ctx, id)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !vol.Status.Deleting || vol.Status.Node != "" {
		return false, nil
	}
	api := d.kube.CoreV1().PersistentVolumeClaims(d.cfg.Namespace)
	pvc, err := api.Get(ctx, id, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if vol.Status.PV != "" {
			pv, err := d.kube.CoreV1().PersistentVolumes().Get(ctx, vol.Status.PV, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				return false, err
			}
			if err == nil && string(pv.UID) == vol.Status.PVUID &&
				pv.Spec.PersistentVolumeReclaimPolicy == core.PersistentVolumeReclaimDelete {
				return false, nil
			}
		}
		err = d.store.Delete(ctx, id)
		return err == nil || apierrors.IsNotFound(err), err
	}
	if err != nil {
		return false, err
	}
	if vol.Status.PVCUID != "" && string(pvc.UID) != vol.Status.PVCUID {
		return false, status.Error(codes.FailedPrecondition, "refusing to delete a replacement PVC")
	}
	if vol.Status.PVCUID == "" {
		if err := checkPVC(vol, pvc); err != nil {
			return false, err
		}
	}
	if !pvc.DeletionTimestamp.IsZero() {
		return false, nil
	}
	err = api.Delete(ctx, id, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pvc.UID}})
	return false, err
}

func (d *Driver) ControllerExpandVolume(
	ctx context.Context,
	req *csi.ControllerExpandVolumeRequest,
) (*csi.ControllerExpandVolumeResponse, error) {
	if req.CapacityRange == nil {
		return nil, status.Error(codes.InvalidArgument, "capacity range is required")
	}
	if err := checkID(req.VolumeId); err != nil {
		return nil, err
	}
	unlock, err := d.lock(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	defer unlock()
	vol, err := d.store.Get(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	if req.VolumeCapability != nil {
		if err := matchCap(vol, req.VolumeCapability); err != nil {
			return nil, err
		}
	}
	size, err := volumeSize(req.CapacityRange, vol.Spec.FS)
	if err != nil {
		return nil, err
	}
	if vol.Status.Deleting {
		return nil, status.Error(codes.FailedPrecondition, "volume is deleting")
	}
	if req.CapacityRange.GetLimitBytes() > 0 && vol.Spec.Bytes > req.CapacityRange.GetLimitBytes() {
		return nil, status.Error(codes.OutOfRange, "volume cannot shrink")
	}
	vol, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
		if size > v.Spec.Bytes {
			v.Spec.Bytes = size
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	api := d.kube.CoreV1().PersistentVolumeClaims(d.cfg.Namespace)
	pvc, err := api.Get(ctx, vol.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if err := checkPVC(vol, pvc); err != nil {
		return nil, err
	}
	want := vol.Spec.Bytes + HeaderBytes
	have := pvc.Spec.Resources.Requests[core.ResourceStorage]
	if have.Value() < want {
		pvc.Spec.Resources.Requests[core.ResourceStorage] = *resource.NewQuantity(want, resource.BinarySI)
		if _, err := api.Update(ctx, pvc, metav1.UpdateOptions{}); err != nil {
			return nil, err
		}
	}
	if err := wait(ctx, func() (bool, error) { return d.bindPVC(ctx, vol.Name) }); err != nil {
		return nil, err
	}
	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes:         vol.Spec.Bytes,
		NodeExpansionRequired: true,
	}, nil
}

func (d *Driver) ValidateVolumeCapabilities(
	ctx context.Context,
	req *csi.ValidateVolumeCapabilitiesRequest,
) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if err := checkID(req.VolumeId); err != nil {
		return nil, err
	}
	if len(req.VolumeCapabilities) == 0 {
		return nil, status.Error(codes.InvalidArgument, "capabilities are required")
	}
	vol, err := d.store.Get(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	for _, cap := range req.VolumeCapabilities {
		if err := matchCap(vol, cap); err != nil {
			return &csi.ValidateVolumeCapabilitiesResponse{Message: "unsupported capability"}, nil
		}
	}
	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeCapabilities: req.VolumeCapabilities, VolumeContext: req.VolumeContext, Parameters: req.Parameters,
		},
	}, nil
}

func (d *Driver) ControllerGetCapabilities(
	context.Context,
	*csi.ControllerGetCapabilitiesRequest,
) (*csi.ControllerGetCapabilitiesResponse, error) {
	resp := &csi.ControllerGetCapabilitiesResponse{}
	for _, cap := range []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
	} {
		resp.Capabilities = append(resp.Capabilities, &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{Rpc: &csi.ControllerServiceCapability_RPC{Type: cap}},
		})
	}
	return resp, nil
}

func (d *Driver) reconcile(ctx context.Context) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			vols, err := d.store.List(ctx)
			if err != nil {
				slog.Warn("volume reconciliation unavailable")
				continue
			}
			for _, vol := range vols {
				unlock, ok := d.tryLock(vol.Name)
				if !ok {
					continue
				}
				// Reconciliation is bounded so one unavailable backend cannot block all volumes.
				job, cancel := context.WithTimeout(ctx, 4*time.Second)
				if vol.Status.Deleting {
					_, _ = d.deleteBacking(job, vol.Name)
				}
				if vol.Status.Node != "" && !vol.Status.Detaching && !vol.Status.Deleting {
					_, _ = d.ensureHelper(job, vol)
				}
				cancel()
				unlock()
			}
		}
	}
}
