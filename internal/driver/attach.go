package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func helperName(vol *Volume) string { return vol.Name + "-" + strconv.FormatInt(vol.Status.Epoch, 10) }

func (d *Driver) exportPath(vol *Volume) string {
	return filepath.Join(d.cfg.Root, "exports", vol.Name, strconv.FormatInt(vol.Status.Epoch, 10))
}

func (d *Driver) ControllerPublishVolume(
	ctx context.Context,
	req *csi.ControllerPublishVolumeRequest,
) (*csi.ControllerPublishVolumeResponse, error) {
	if err := checkID(req.VolumeId); err != nil {
		return nil, err
	}
	if req.NodeId == "" {
		return nil, status.Error(codes.InvalidArgument, "node ID is required")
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
	if err := d.checkAccess(ctx, vol, req.NodeId); err != nil {
		return nil, err
	}
	vol, err = d.store.Change(ctx, req.VolumeId, func(v *Volume) error {
		if err := matchCap(v, req.VolumeCapability); err != nil {
			return err
		}
		if v.Status.Deleting || v.Status.Detaching || !v.DeletionTimestamp.IsZero() {
			return status.Error(codes.Aborted, "volume is detaching or deleting")
		}
		if v.Status.Node != "" && v.Status.Node != req.NodeId {
			return status.Errorf(codes.FailedPrecondition, "volume is attached to node %s", v.Status.Node)
		}
		if v.Status.PVUID == "" {
			return status.Error(codes.FailedPrecondition, "backing volume is not provisioned")
		}
		if v.Status.Node == "" {
			v.Status.Node = req.NodeId
			v.Status.Epoch++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = wait(ctx, func() (bool, error) {
		pod, err := d.ensureHelper(ctx, vol)
		if err != nil {
			return false, err
		}
		return podReady(pod), nil
	})
	if err != nil {
		return nil, err
	}
	return &csi.ControllerPublishVolumeResponse{PublishContext: map[string]string{
		"epoch": strconv.FormatInt(vol.Status.Epoch, 10),
	}}, nil
}

func podReady(pod *core.Pod) bool {
	if !pod.DeletionTimestamp.IsZero() {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == core.PodReady && cond.Status == core.ConditionTrue {
			return true
		}
	}
	return false
}

func (d *Driver) ensureHelper(ctx context.Context, want *Volume) (*core.Pod, error) {
	vol, err := d.store.Get(ctx, want.Name)
	if err != nil {
		return nil, err
	}
	if vol.Status.Node != want.Status.Node || vol.Status.Epoch != want.Status.Epoch || vol.Status.Detaching ||
		vol.Status.Deleting {
		return nil, status.Error(codes.Aborted, "attachment changed")
	}
	if err := d.ensureBudget(ctx, vol); err != nil {
		return nil, err
	}
	api := d.kube.CoreV1().Pods(d.cfg.Namespace)
	pod, err := api.Get(ctx, helperName(vol), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if vol.Status.HelperUID != "" && vol.Status.Stage != "" {
			return nil, status.Error(
				codes.FailedPrecondition,
				"active helper disappeared; unstage before replacement",
			)
		}
		pod, err = api.Create(ctx, d.helperPod(vol), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			pod, err = api.Get(ctx, helperName(vol), metav1.GetOptions{})
		}
	}
	if err != nil {
		return nil, err
	}
	if pod.Labels[Group+"/volume"] != vol.Name || len(pod.OwnerReferences) != 1 ||
		pod.OwnerReferences[0].UID != vol.UID {
		return nil, status.Error(codes.FailedPrecondition, "helper ownership differs")
	}
	if pod.Spec.NodeName != "" && pod.Spec.NodeName != vol.Status.Node {
		return nil, status.Error(codes.FailedPrecondition, "helper is on the wrong node")
	}
	_, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
		if v.Status.Node != vol.Status.Node || v.Status.Epoch != vol.Status.Epoch || v.Status.Detaching {
			return status.Error(codes.Aborted, "attachment changed")
		}
		if v.Status.HelperUID != "" && v.Status.HelperUID != string(pod.UID) && v.Status.Stage != "" {
			return status.Error(codes.FailedPrecondition, "active helper identity changed")
		}
		v.Status.HelperUID = string(pod.UID)
		return nil
	})
	return pod, err
}

func (d *Driver) helperPod(vol *Volume) *core.Pod {
	privileged, noToken := true, false
	grace := int64(60)
	dir := core.HostPathDirectoryOrCreate
	labels := map[string]string{Group + "/volume": vol.Name, Group + "/helper": helperName(vol)}
	resources := core.ResourceList{
		core.ResourceCPU:    resource.MustParse(d.cfg.HelperCPU),
		core.ResourceMemory: resource.MustParse(d.cfg.HelperMemory),
	}
	pod := &core.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: helperName(vol), Namespace: d.cfg.Namespace,
			Labels: labels, OwnerReferences: owner(vol),
			Annotations: map[string]string{"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"}},
		Spec: core.PodSpec{
			ServiceAccountName: "cryptbridge-helper", AutomountServiceAccountToken: &noToken,
			RestartPolicy: core.RestartPolicyAlways, TerminationGracePeriodSeconds: &grace,
			Affinity: &core.Affinity{NodeAffinity: &core.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &core.NodeSelector{
					NodeSelectorTerms: []core.NodeSelectorTerm{{
						MatchFields: []core.NodeSelectorRequirement{
							{
								Key:      "metadata.name",
								Operator: core.NodeSelectorOpIn,
								Values:   []string{vol.Status.Node},
							},
						},
					}},
				},
			}},
			Tolerations: []core.Toleration{
				{
					Key:      "node.kubernetes.io/not-ready",
					Operator: core.TolerationOpExists,
					Effect:   core.TaintEffectNoExecute,
				},
				{
					Key:      "node.kubernetes.io/unreachable",
					Operator: core.TolerationOpExists,
					Effect:   core.TaintEffectNoExecute,
				},
			},
			Containers: []core.Container{
				{Name: "helper", Image: d.cfg.Image, ImagePullPolicy: core.PullIfNotPresent,
					Command: []string{"/cryptbridge"}, Args: []string{
						"helper", "--root=/export", "--id=" + vol.Name, "--volume-uid=" + string(vol.UID),
						"--pvc-uid=" + vol.Status.PVCUID, "--epoch=" + strconv.FormatInt(vol.Status.Epoch, 10),
						"--node=" + vol.Status.Node,
					},
					Env: []core.EnvVar{
						{
							Name: "POD_UID",
							ValueFrom: &core.EnvVarSource{
								FieldRef: &core.ObjectFieldSelector{FieldPath: "metadata.uid"},
							},
						},
					},
					SecurityContext: &core.SecurityContext{Privileged: &privileged},
					Resources:       core.ResourceRequirements{Requests: resources, Limits: resources},
					VolumeDevices:   []core.VolumeDevice{{Name: "backing", DevicePath: "/dev/base"}},
					VolumeMounts: []core.VolumeMount{
						{Name: "export", MountPath: "/export", MountPropagation: propagation()},
					},
					ReadinessProbe: &core.Probe{ProbeHandler: core.ProbeHandler{Exec: &core.ExecAction{
						Command: []string{"/bin/sh", "-ec", "test -b /export/device && test -s /export/ready.json"},
					}}, PeriodSeconds: 2, TimeoutSeconds: 2},
				},
			},
			Volumes: []core.Volume{
				{
					Name: "backing",
					VolumeSource: core.VolumeSource{
						PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: vol.Name},
					},
				},
				{
					Name: "export",
					VolumeSource: core.VolumeSource{
						HostPath: &core.HostPathVolumeSource{Path: d.exportPath(vol), Type: &dir},
					},
				},
			},
		},
	}
	pod.Spec.Tolerations = append(pod.Spec.Tolerations, d.cfg.Tolerations...)
	if d.cfg.PullSecret != "" {
		pod.Spec.ImagePullSecrets = []core.LocalObjectReference{{Name: d.cfg.PullSecret}}
	}
	return pod
}

func propagation() *core.MountPropagationMode {
	mode := core.MountPropagationBidirectional
	return &mode
}

func (d *Driver) ensureBudget(ctx context.Context, vol *Volume) error {
	min := intstr.FromInt32(1)
	_, err := d.kube.PolicyV1().PodDisruptionBudgets(d.cfg.Namespace).Create(ctx, &policy.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:            helperName(vol),
			Namespace:       d.cfg.Namespace,
			OwnerReferences: owner(vol),
		},
		Spec: policy.PodDisruptionBudgetSpec{MinAvailable: &min, Selector: &metav1.LabelSelector{
			MatchLabels: map[string]string{Group + "/helper": helperName(vol)},
		}},
	}, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (d *Driver) ControllerUnpublishVolume(
	ctx context.Context,
	req *csi.ControllerUnpublishVolumeRequest,
) (*csi.ControllerUnpublishVolumeResponse, error) {
	if err := checkID(req.VolumeId); err != nil {
		return nil, err
	}
	unlock, err := d.lock(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	defer unlock()
	vol, err := d.store.Get(ctx, req.VolumeId)
	if apierrors.IsNotFound(err) {
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	if vol.Status.Node == "" || req.NodeId != "" && vol.Status.Node != req.NodeId {
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}
	vol, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
		if v.Status.Stage != "" {
			return status.Error(codes.FailedPrecondition, "node must unstage before backing detach")
		}
		v.Status.Detaching = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = wait(ctx, func() (bool, error) { return d.releaseHelper(ctx, vol) })
	if err != nil {
		return nil, err
	}
	_, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
		if v.Status.Epoch != vol.Status.Epoch || v.Status.Stage != "" {
			return status.Error(codes.Aborted, "attachment changed")
		}
		v.Status.Node, v.Status.HelperUID, v.Status.Path = "", "", ""
		v.Status.Detaching = false
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

func (d *Driver) releaseHelper(ctx context.Context, vol *Volume) (bool, error) {
	api := d.kube.CoreV1().Pods(d.cfg.Namespace)
	pod, err := api.Get(ctx, helperName(vol), metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	if err == nil {
		if vol.Status.HelperUID != "" && string(pod.UID) != vol.Status.HelperUID {
			return false, status.Error(codes.FailedPrecondition, "helper identity changed")
		}
		if !pod.DeletionTimestamp.IsZero() {
			return false, nil
		}
		err = api.Delete(
			ctx,
			pod.Name,
			metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}},
		)
		return false, err
	}
	attachments, err := d.kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, err
	}
	for _, attachment := range attachments.Items {
		if attachment.Spec.Source.PersistentVolumeName != nil &&
			*attachment.Spec.Source.PersistentVolumeName == vol.Status.PV &&
			attachment.Spec.NodeName == vol.Status.Node {
			return false, nil
		}
	}
	err = d.kube.PolicyV1().
		PodDisruptionBudgets(d.cfg.Namespace).
		Delete(ctx, helperName(vol), metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("delete helper budget: %w", err)
	}
	return true, nil
}
