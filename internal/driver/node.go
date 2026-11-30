package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/mount-utils"
)

func (d *Driver) nodeLock(ctx context.Context, id string) (func(), error) {
	if err := checkID(id); err != nil {
		return nil, err
	}
	dir := filepath.Join(d.cfg.Root, "locks")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return fileLock(ctx, filepath.Join(dir, id))
}

func (d *Driver) nodeVolume(ctx context.Context, id string) (*Volume, error) {
	vol, err := d.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if vol.Status.Node != d.cfg.Node || vol.Status.Detaching || vol.Status.Deleting {
		return nil, status.Error(codes.FailedPrecondition, "volume is not attached to this node")
	}
	return vol, nil
}

func (d *Driver) backingDevice(ctx context.Context, vol *Volume) (string, error) {
	pod, err := d.kube.CoreV1().Pods(d.cfg.Namespace).Get(ctx, helperName(vol), metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	if !podReady(pod) || string(pod.UID) != vol.Status.HelperUID || pod.Spec.NodeName != d.cfg.Node {
		return "", status.Error(codes.Unavailable, "attachment helper is not ready on this node")
	}
	root := d.exportPath(vol)
	export, err := CheckExport(root)
	if err != nil {
		return "", status.Error(codes.Unavailable, "attachment export is not ready")
	}
	if export.Volume != vol.Name || export.VolumeUID != string(vol.UID) || export.PVCUID != vol.Status.PVCUID ||
		export.PodUID != string(pod.UID) || export.Node != d.cfg.Node ||
		export.Epoch != vol.Status.Epoch {
		return "", status.Error(codes.FailedPrecondition, "attachment export identity differs")
	}
	return filepath.Join(root, "device"), nil
}

func secret(secrets map[string]string) (string, error) {
	key := secrets["passphrase"]
	if key == "" {
		return "", status.Error(codes.InvalidArgument, "Secret must contain passphrase")
	}
	return key, nil
}

func (d *Driver) NodeStageVolume(
	ctx context.Context,
	req *csi.NodeStageVolumeRequest,
) (*csi.NodeStageVolumeResponse, error) {
	if err := checkPath(req.StagingTargetPath, d.cfg.Kubelet); err != nil {
		return nil, err
	}
	unlock, err := d.nodeLock(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	defer unlock()
	vol, err := d.nodeVolume(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	if err := matchCap(vol, req.VolumeCapability); err != nil {
		return nil, err
	}
	if req.PublishContext["epoch"] != strconv.FormatInt(vol.Status.Epoch, 10) {
		return nil, status.Error(codes.FailedPrecondition, "attachment generation differs")
	}
	key, err := secret(req.Secrets)
	if err != nil {
		return nil, err
	}
	device, err := d.backingDevice(ctx, vol)
	if err != nil {
		return nil, err
	}
	size, err := deviceSize(ctx, device)
	if err != nil {
		return nil, err
	}
	if size < vol.Status.Bytes+HeaderBytes || vol.Status.Bytes == 0 {
		return nil, status.Error(codes.Unavailable, "backing capacity is not ready")
	}
	vol, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
		if v.Status.Node != d.cfg.Node || v.Status.Epoch != vol.Status.Epoch || v.Status.Detaching ||
			v.Status.Deleting {
			return status.Error(codes.Aborted, "attachment changed")
		}
		if v.Status.Path != "" && v.Status.Path != req.StagingTargetPath {
			return status.Error(codes.AlreadyExists, "volume is staged at a different path")
		}
		if v.Status.Stage == "" {
			v.Status.Stage = "staging"
		}
		v.Status.Path = req.StagingTargetPath
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := d.stage(ctx, vol, req, device, key); err != nil {
		if vol.Status.Stage != "staged" {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
			_ = d.unstage(cleanup, vol.Name, req.StagingTargetPath)
			cancel()
		}
		return nil, err
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (d *Driver) stage(ctx context.Context, vol *Volume, req *csi.NodeStageVolumeRequest, device, key string) error {
	if err := d.initCrypt(ctx, vol, device, key); err != nil {
		return err
	}
	_, err := os.Stat(mapper(vol.Name))
	fresh := errors.Is(err, os.ErrNotExist)
	if err != nil && !fresh {
		return err
	}
	if err := openCrypt(ctx, vol, device, key); err != nil {
		return err
	}
	// The backend may round allocations up. Only expose the granted payload size.
	if err := resizeCrypt(ctx, vol.Name, key, vol.Status.Bytes, fresh); err != nil {
		return err
	}
	if err := os.MkdirAll(req.StagingTargetPath, 0750); err != nil {
		return err
	}
	if vol.Spec.Mode == "Filesystem" {
		if err := d.stageFS(ctx, vol, req); err != nil {
			return err
		}
	} else {
		if err := bind(d.mount, mapper(vol.Name), filepath.Join(req.StagingTargetPath, "block"), true, false); err != nil {
			return err
		}
	}
	_, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
		v.Status.Init, v.Status.Stage = "ready", "staged"
		return nil
	})
	if err != nil {
		return err
	}
	return nil
}

func (d *Driver) stageFS(ctx context.Context, vol *Volume, req *csi.NodeStageVolumeRequest) error {
	path := req.StagingTargetPath
	ok, err := mounted(path)
	if err != nil {
		return err
	}
	if ok {
		return checkMount(vol.Name, path, false)
	}
	format, err := d.mount.GetDiskFormat(mapper(vol.Name))
	if err != nil {
		return err
	}
	if format != "" && format != vol.Spec.FS {
		return status.Error(codes.FailedPrecondition, "decrypted device has a different filesystem")
	}
	if format == "" {
		if vol.Status.FSInit != "" {
			return status.Error(
				codes.FailedPrecondition,
				"filesystem initialization is incomplete; refusing to reformat",
			)
		}
		_, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
			if v.Status.FSInit != "" {
				return status.Error(codes.Aborted, "filesystem state changed")
			}
			v.Status.FSInit = "started"
			return nil
		})
		if err != nil {
			return err
		}
	}
	options := append([]string{"noatime"}, req.VolumeCapability.GetMount().MountFlags...)
	if err := d.mount.FormatAndMount(mapper(vol.Name), path, vol.Spec.FS, options); err != nil {
		return err
	}
	if _, err := mount.NewResizeFs(d.mount.Exec).Resize(mapper(vol.Name), path); err != nil {
		return err
	}
	_, err = d.store.Change(ctx, vol.Name, func(v *Volume) error { v.Status.FSInit = "ready"; return nil })
	return err
}

func checkMount(id, path string, block bool) error {
	if block {
		return sameDevice(mapper(id), path)
	}
	major, minor, err := deviceID(mapper(id))
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return err
	}
	if unix.Major(uint64(st.Dev)) != major || unix.Minor(uint64(st.Dev)) != minor {
		return status.Error(codes.FailedPrecondition, "mount belongs to another device")
	}
	return nil
}

func (d *Driver) NodePublishVolume(
	ctx context.Context,
	req *csi.NodePublishVolumeRequest,
) (*csi.NodePublishVolumeResponse, error) {
	if err := checkPath(req.TargetPath, d.cfg.Kubelet); err != nil {
		return nil, err
	}
	if err := checkPath(req.StagingTargetPath, d.cfg.Kubelet); err != nil {
		return nil, err
	}
	unlock, err := d.nodeLock(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	defer unlock()
	vol, err := d.nodeVolume(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	if err := matchCap(vol, req.VolumeCapability); err != nil {
		return nil, err
	}
	if vol.Status.Stage != "staged" || vol.Status.Path != req.StagingTargetPath {
		return nil, status.Error(codes.FailedPrecondition, "volume must be staged first")
	}
	block := vol.Spec.Mode == "Block"
	source := req.StagingTargetPath
	if block {
		source = filepath.Join(source, "block")
	}
	if err := checkMount(vol.Name, source, block); err != nil {
		return nil, err
	}
	if req.VolumeCapability.AccessMode.Mode == csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER {
		exists, err := mounted(req.TargetPath)
		if err != nil {
			return nil, err
		}
		if !exists {
			if err := checkConsumers(vol.Name, req.StagingTargetPath); err != nil {
				return nil, err
			}
		}
	}
	if err := bind(d.mount, source, req.TargetPath, block, req.Readonly); err != nil {
		return nil, err
	}
	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *Driver) NodeUnpublishVolume(
	ctx context.Context,
	req *csi.NodeUnpublishVolumeRequest,
) (*csi.NodeUnpublishVolumeResponse, error) {
	if err := checkPath(req.TargetPath, d.cfg.Kubelet); err != nil {
		return nil, err
	}
	unlock, err := d.nodeLock(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	defer unlock()
	ok, err := mounted(req.TargetPath)
	if err != nil {
		return nil, err
	}
	if ok {
		st, err := os.Stat(req.TargetPath)
		if err != nil {
			return nil, err
		}
		if err := checkMount(req.VolumeId, req.TargetPath, !st.IsDir()); err != nil {
			return nil, err
		}
	}
	if err := unmount(d.mount, req.TargetPath); err != nil {
		return nil, err
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (d *Driver) NodeUnstageVolume(
	ctx context.Context,
	req *csi.NodeUnstageVolumeRequest,
) (*csi.NodeUnstageVolumeResponse, error) {
	if err := checkPath(req.StagingTargetPath, d.cfg.Kubelet); err != nil {
		return nil, err
	}
	unlock, err := d.nodeLock(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := d.unstage(ctx, req.VolumeId, req.StagingTargetPath); err != nil {
		return nil, err
	}
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// unstage is called with the node's per-volume lock held.
func (d *Driver) unstage(ctx context.Context, id, path string) error {
	vol, err := d.store.Get(ctx, id)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err == nil && vol.Status.Node != "" && vol.Status.Node != d.cfg.Node {
		return status.Error(codes.FailedPrecondition, "volume belongs to another node")
	}
	if err == nil && vol.Status.Path != "" && vol.Status.Path != path {
		return status.Error(codes.FailedPrecondition, "staging path differs")
	}
	if _, err := os.Stat(mapper(id)); err == nil {
		if vol == nil {
			return status.Error(codes.FailedPrecondition, "cannot verify mapper without volume record")
		}
		if _, err := mapperDir(vol); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := checkConsumers(id, path); err != nil {
		return err
	}
	// A filesystem may contain a user file named "block". Only remove our device
	// staging file when it is outside a mounted filesystem and really is ours.
	fsMounted, err := mounted(path)
	if err != nil {
		return err
	}
	if !fsMounted {
		block := filepath.Join(path, "block")
		isMount, err := mounted(block)
		if err != nil {
			return err
		}
		if isMount {
			if err := checkMount(id, block, true); err != nil {
				return err
			}
		}
		if err := unmount(d.mount, filepath.Join(path, "block")); err != nil {
			return err
		}
	}
	if fsMounted {
		if err := checkMount(id, path, false); err != nil {
			return err
		}
	}
	if err := unmount(d.mount, path); err != nil {
		return err
	}
	if err := closeCrypt(ctx, id); err != nil {
		return err
	}
	if vol != nil {
		_, err = d.store.Change(ctx, vol.Name, func(v *Volume) error {
			if v.Status.Node != "" && v.Status.Node != d.cfg.Node {
				return status.Error(codes.Aborted, "attachment changed")
			}
			v.Status.Stage, v.Status.Path = "", ""
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Inspect kernel mounts instead of an in-memory target count, including bind-mounted device files.
func checkConsumers(id, stage string) error {
	major, minor, err := deviceID(mapper(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	path, err := filepath.EvalSymlinks(mapper(id))
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return err
	}
	list, err := mount.ParseMountInfo("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	for _, entry := range list {
		fs := entry.Major == int(major) && entry.Minor == int(minor)
		block := entry.Major == int(unix.Major(uint64(st.Dev))) &&
			entry.Minor == int(unix.Minor(uint64(st.Dev))) &&
			entry.Root == "/"+filepath.Base(path)
		if !fs && !block {
			continue
		}
		if entry.MountPoint == stage || entry.MountPoint == filepath.Join(stage, "block") {
			continue
		}
		// /dev mounts expose the device node but are not workload bind mounts.
		if entry.Root == "/" {
			if !fs {
				continue
			}
		}
		return status.Error(codes.FailedPrecondition, "volume still has published mounts")
	}
	return nil
}

func (d *Driver) NodeExpandVolume(
	ctx context.Context,
	req *csi.NodeExpandVolumeRequest,
) (*csi.NodeExpandVolumeResponse, error) {
	if req.CapacityRange == nil {
		return nil, status.Error(codes.InvalidArgument, "capacity range is required")
	}
	if err := checkPath(req.VolumePath, d.cfg.Kubelet); err != nil {
		return nil, err
	}
	unlock, err := d.nodeLock(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	defer unlock()
	vol, err := d.nodeVolume(ctx, req.VolumeId)
	if err != nil {
		return nil, err
	}
	if req.VolumeCapability != nil {
		if err := matchCap(vol, req.VolumeCapability); err != nil {
			return nil, err
		}
	}
	if vol.Status.Stage != "staged" {
		return nil, status.Error(codes.FailedPrecondition, "volume is not staged")
	}
	if req.CapacityRange.GetRequiredBytes() > vol.Status.Bytes {
		return nil, status.Error(codes.Unavailable, "backing expansion is pending")
	}
	if req.CapacityRange.GetLimitBytes() > 0 && vol.Status.Bytes > req.CapacityRange.GetLimitBytes() {
		return nil, status.Error(codes.OutOfRange, "volume exceeds requested limit")
	}
	key, err := secret(req.Secrets)
	if err != nil {
		return nil, err
	}
	device, err := d.backingDevice(ctx, vol)
	if err != nil {
		return nil, err
	}
	size, err := deviceSize(ctx, device)
	if err != nil {
		return nil, err
	}
	if size < vol.Status.Bytes+HeaderBytes {
		return nil, status.Error(codes.Unavailable, "backing device expansion is pending")
	}
	if err := checkHeader(ctx, device, vol.Spec.UUID); err != nil {
		return nil, err
	}
	if err := openCrypt(ctx, vol, device, key); err != nil {
		return nil, err
	}
	if err := resizeCrypt(ctx, vol.Name, key, vol.Status.Bytes, false); err != nil {
		return nil, err
	}
	if vol.Spec.Mode == "Filesystem" {
		if err := checkMount(vol.Name, vol.Status.Path, false); err != nil {
			return nil, err
		}
		if _, err := mount.NewResizeFs(d.mount.Exec).Resize(mapper(vol.Name), vol.Status.Path); err != nil {
			return nil, err
		}
	}
	return &csi.NodeExpandVolumeResponse{CapacityBytes: vol.Status.Bytes}, nil
}

func (d *Driver) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{NodeId: d.cfg.Node, AccessibleTopology: nodeTopology(d.cfg.Node)}, nil
}

func (d *Driver) NodeGetCapabilities(
	context.Context,
	*csi.NodeGetCapabilitiesRequest,
) (*csi.NodeGetCapabilitiesResponse, error) {
	resp := &csi.NodeGetCapabilitiesResponse{}
	for _, cap := range []csi.NodeServiceCapability_RPC_Type{
		csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
		csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
		csi.NodeServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
	} {
		resp.Capabilities = append(resp.Capabilities, &csi.NodeServiceCapability{
			Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: cap}},
		})
	}
	return resp, nil
}

func (d *Driver) NodeGetVolumeStats(
	ctx context.Context,
	req *csi.NodeGetVolumeStatsRequest,
) (*csi.NodeGetVolumeStatsResponse, error) {
	if err := checkID(req.VolumeId); err != nil {
		return nil, err
	}
	if err := checkPath(req.VolumePath, d.cfg.Kubelet); err != nil {
		return nil, err
	}
	st, err := os.Stat(req.VolumePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, status.Error(codes.NotFound, "volume path is missing")
	}
	if err != nil {
		return nil, err
	}
	if err := checkMount(req.VolumeId, req.VolumePath, !st.IsDir()); err != nil {
		return nil, err
	}
	if !st.IsDir() {
		size, err := deviceSize(ctx, req.VolumePath)
		if err != nil {
			return nil, err
		}
		return &csi.NodeGetVolumeStatsResponse{
			Usage: []*csi.VolumeUsage{{Total: size, Unit: csi.VolumeUsage_BYTES}},
		}, nil
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(req.VolumePath, &fs); err != nil {
		return nil, err
	}
	return &csi.NodeGetVolumeStatsResponse{Usage: []*csi.VolumeUsage{
		{
			Total:     int64(fs.Blocks) * fs.Bsize,
			Available: int64(fs.Bavail) * fs.Bsize,
			Used:      int64(fs.Blocks-fs.Bfree) * fs.Bsize,
			Unit:      csi.VolumeUsage_BYTES,
		},
		{
			Total:     int64(fs.Files),
			Available: int64(fs.Ffree),
			Used:      int64(fs.Files - fs.Ffree),
			Unit:      csi.VolumeUsage_INODES,
		},
	}}, nil
}

// ValidateRoots prevents ambiguous host-path mappings before the driver starts.
func ValidateRoots(cfg Config) error {
	for _, path := range []string{cfg.Root, cfg.Kubelet} {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
			return fmt.Errorf("invalid host root %q", path)
		}
	}
	if strings.HasPrefix(cfg.Root+"/", cfg.Kubelet+"/") || strings.HasPrefix(cfg.Kubelet+"/", cfg.Root+"/") {
		return errors.New("driver state and kubelet roots must not overlap")
	}
	return nil
}
