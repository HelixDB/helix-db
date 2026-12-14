//! What backs a directory: its filesystem and, for a filesystem on block
//! devices, the kind of disk underneath.
//!
//! Linux only. The filesystem is the mount in `/proc/self/mountinfo` whose
//! device number is the directory's; the disk comes from `/sys/dev/block`.
//! A partition reports its whole disk. Speed and durability are reported
//! apart: a device-mapper or RAID device is as slow as its slowest disk,
//! ranked rotational, then network-attached, then local SSD, and as
//! ephemeral as any one of its disks.
//!
//! A disk is a local SSD the cloud erases when the instance stops when its
//! model is a cloud's ephemeral local NVMe (Amazon EC2 instance store, Google
//! Cloud Local SSD, Azure NVMe Direct Disk), and network-attached when it is
//! a cloud block-storage model (Amazon EBS, Google Persistent Disk, Azure
//! managed disks). Any other disk with a model is a local SSD unless it is
//! rotational. A disk without a model, such as a Xen or virtio disk, could be
//! either, and virtio disks report themselves rotational whatever backs
//! them, so it is [`Backing::Unknown`].

use std::path::{Path, PathBuf};

/// What a directory is stored on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Backing {
    /// A RAM-backed filesystem such as tmpfs: it holds memory and loses its
    /// contents on restart.
    Memory { filesystem: String },
    /// A container's writable layer, such as overlay: it is deleted with
    /// the container.
    ContainerLayer { filesystem: String },
    /// A network, FUSE, or VM-shared filesystem.
    Remote { filesystem: String },
    /// A filesystem on block devices, named by the device it is mounted
    /// from: `disk` is its slowest disk, and `ephemeral` the model of a disk
    /// the cloud erases when the instance stops, if it is built on one.
    Block {
        device: String,
        disk: Disk,
        ephemeral: Option<String>,
    },
    /// The backing could not be determined.
    Unknown { reason: String },
}

/// How fast a disk under a block filesystem is, slowest first.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Disk {
    /// A rotational hard disk.
    Rotational,
    /// Network-attached block storage, such as Amazon EBS.
    Network { model: String },
    /// A local SSD or NVMe drive, including a cloud's instance storage.
    LocalSsd { model: String },
}

/// Classifies the storage behind `path`.
#[cfg(target_os = "linux")]
pub(crate) fn classify(path: &Path) -> Backing {
    use std::os::unix::fs::MetadataExt;

    let device = match std::fs::metadata(path) {
        Ok(metadata) => metadata.dev(),
        Err(error) => {
            return Backing::Unknown {
                reason: format!("cannot read `{}`: {error}", path.display()),
            };
        }
    };
    match std::fs::read_to_string("/proc/self/mountinfo") {
        Ok(mountinfo) => classify_device(
            (rustix::fs::major(device), rustix::fs::minor(device)),
            &mountinfo,
            Path::new("/sys"),
        ),
        Err(error) => Backing::Unknown {
            reason: format!("cannot read /proc/self/mountinfo: {error}"),
        },
    }
}

/// Classifies the storage behind `path`; only Linux exposes it.
#[cfg(not(target_os = "linux"))]
pub(crate) fn classify(path: &Path) -> Backing {
    Backing::Unknown {
        reason: format!(
            "cannot tell what stores `{}`: storage detection needs Linux",
            path.display()
        ),
    }
}

/// Classifies the filesystem with device number `(major, minor)`, given
/// the text of `/proc/self/mountinfo` and the sysfs root.
fn classify_device(device: (u32, u32), mountinfo: &str, sys: &Path) -> Backing {
    let number = format!("{}:{}", device.0, device.1);
    // Bind mounts of one filesystem share its device number; the last such
    // line is the most recent mount.
    let Some((filesystem, source)) = mountinfo.lines().rev().find_map(|line| {
        // `id parent major:minor root mount-point options [optional...] -
        // fstype source super-options`
        let (fields, filesystem) = line.split_once(" - ")?;
        (fields.split(' ').nth(2)? == number).then(|| {
            let mut filesystem = filesystem.split(' ');
            (
                filesystem.next().unwrap_or_default().to_owned(),
                filesystem.next().unwrap_or_default().to_owned(),
            )
        })
    }) else {
        return Backing::Unknown {
            reason: format!("no mount has device {number}"),
        };
    };
    match filesystem.as_str() {
        "tmpfs" | "ramfs" => return Backing::Memory { filesystem },
        "overlay" | "aufs" | "fuse-overlayfs" => return Backing::ContainerLayer { filesystem },
        "nfs" | "nfs4" | "cifs" | "smb3" | "smbfs" | "ceph" | "glusterfs" | "lustre" | "9p"
        | "virtiofs" | "fuse" => return Backing::Remote { filesystem },
        remote if remote.starts_with("fuse.") => return Backing::Remote { filesystem },
        _block => {}
    }
    let Ok(device_dir) = sys.join("dev/block").join(&number).canonicalize() else {
        return Backing::Unknown {
            reason: format!("{filesystem} filesystem `{source}` has no block device {number}"),
        };
    };
    let device_dir = whole_disk(device_dir);
    let device = device_dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or(number);
    match disks(&device_dir) {
        Ok((disk, ephemeral)) => Backing::Block {
            device,
            disk,
            ephemeral,
        },
        Err(reason) => Backing::Unknown { reason },
    }
}

/// The disk a partition belongs to, or `device_dir` itself.
fn whole_disk(device_dir: PathBuf) -> PathBuf {
    if !device_dir.join("partition").exists() {
        return device_dir;
    }
    device_dir
        .parent()
        .map_or(device_dir.clone(), Path::to_path_buf)
}

/// The slowest disk under `device_dir`, and the model of an ephemeral one:
/// the device itself, or the devices it is built on.
fn disks(device_dir: &Path) -> Result<(Disk, Option<String>), String> {
    let members = std::fs::read_dir(device_dir.join("slaves"))
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter_map(|entry| entry.path().canonicalize().ok())
                .map(whole_disk)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if members.is_empty() {
        return disk(device_dir);
    }
    members
        .iter()
        .map(|member| disks(member))
        .collect::<Result<Vec<_>, _>>()
        .map(|members| {
            let (speeds, ephemeral): (Vec<_>, Vec<_>) = members.into_iter().unzip();
            (
                speeds
                    .into_iter()
                    .min()
                    .expect("a device built on others has at least one member"),
                ephemeral.into_iter().flatten().next(),
            )
        })
}

/// How fast one disk is and, when the cloud erases it with the instance,
/// its model; from its model and rotational flag.
fn disk(disk_dir: &Path) -> Result<(Disk, Option<String>), String> {
    /// Model names of network-attached cloud block storage.
    const NETWORK_MODELS: [&str; 5] = [
        "Amazon Elastic Block Store",
        "PersistentDisk",
        "nvme_card-pd",
        "Virtual Disk",
        "Virtual_Disk",
    ];
    let read = |file: &str| {
        std::fs::read_to_string(disk_dir.join(file))
            .map(|value| value.trim().to_owned())
            .unwrap_or_default()
    };
    // NVMe namespaces read their controller's model through `device`.
    let model = read("device/model");
    if model.contains("Instance Storage")
        || model.contains("NVMe Direct Disk")
        || model == "nvme_card"
    {
        Ok((
            Disk::LocalSsd {
                model: model.clone(),
            },
            Some(model),
        ))
    } else if NETWORK_MODELS.iter().any(|network| model.contains(network)) {
        Ok((Disk::Network { model }, None))
    } else if model.is_empty() {
        Err(format!(
            "cannot tell whether disk `{}` is local or network-attached: it reports no model",
            disk_dir
                .file_name()
                .unwrap_or(disk_dir.as_os_str())
                .to_string_lossy()
        ))
    } else if read("queue/rotational") == "1" {
        Ok((Disk::Rotational, None))
    } else {
        Ok((Disk::LocalSsd { model }, None))
    }
}

#[cfg(test)]
mod tests;
