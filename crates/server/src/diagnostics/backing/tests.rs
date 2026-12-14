use std::os::unix::fs::symlink;

use super::*;

/// A fake sysfs: each disk is `devices/<name>` with an optional model
/// and rotational flag, linked from `dev/block/<number>`.
struct Sysfs(tempfile::TempDir);

impl Sysfs {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("dev/block")).unwrap();
        Self(root)
    }

    fn root(&self) -> &Path {
        self.0.path()
    }

    fn disk(&self, name: &str, number: &str, model: Option<&str>, rotational: bool) -> PathBuf {
        let dir = self.root().join("devices").join(name);
        std::fs::create_dir_all(dir.join("queue")).unwrap();
        std::fs::write(
            dir.join("queue/rotational"),
            if rotational { "1\n" } else { "0\n" },
        )
        .unwrap();
        if let Some(model) = model {
            std::fs::create_dir_all(dir.join("device")).unwrap();
            std::fs::write(dir.join("device/model"), format!("{model}    \n")).unwrap();
        }
        symlink(&dir, self.root().join("dev/block").join(number)).unwrap();
        dir
    }

    fn partition(&self, disk: &Path, name: &str, number: &str) {
        let dir = disk.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("partition"), "1\n").unwrap();
        symlink(&dir, self.root().join("dev/block").join(number)).unwrap();
    }

    fn array(&self, name: &str, number: &str, members: &[&Path]) {
        let dir = self.root().join("devices/virtual").join(name);
        std::fs::create_dir_all(dir.join("slaves")).unwrap();
        members.iter().for_each(|member| {
            symlink(member, dir.join("slaves").join(member.file_name().unwrap())).unwrap();
        });
        symlink(&dir, self.root().join("dev/block").join(number)).unwrap();
    }
}

fn mount(number: &str, filesystem: &str, source: &str) -> String {
    format!("36 25 {number} / /var/cache/helix rw,relatime shared:1 - {filesystem} {source} rw\n")
}

#[test]
fn memory_container_and_remote_filesystems_need_no_disk() {
    let sys = Sysfs::new();
    for (filesystem, expected) in [
        (
            "tmpfs",
            Backing::Memory {
                filesystem: "tmpfs".into(),
            },
        ),
        (
            "ramfs",
            Backing::Memory {
                filesystem: "ramfs".into(),
            },
        ),
        (
            "overlay",
            Backing::ContainerLayer {
                filesystem: "overlay".into(),
            },
        ),
        (
            "aufs",
            Backing::ContainerLayer {
                filesystem: "aufs".into(),
            },
        ),
        (
            "nfs4",
            Backing::Remote {
                filesystem: "nfs4".into(),
            },
        ),
        (
            "virtiofs",
            Backing::Remote {
                filesystem: "virtiofs".into(),
            },
        ),
        (
            "fuse.s3fs",
            Backing::Remote {
                filesystem: "fuse.s3fs".into(),
            },
        ),
    ] {
        assert_eq!(
            classify_device((0, 52), &mount("0:52", filesystem, "none"), sys.root()),
            expected,
            "{filesystem}"
        );
    }
}

#[test]
fn the_last_mount_with_the_device_number_wins() {
    let sys = Sysfs::new();
    let mountinfo = [
        mount("0:52", "tmpfs", "tmpfs"),
        mount("0:53", "overlay", "overlay"),
        mount("0:52", "overlay", "overlay"),
        "malformed line without a separator\n".to_owned(),
    ]
    .concat();
    assert_eq!(
        classify_device((0, 52), &mountinfo, sys.root()),
        Backing::ContainerLayer {
            filesystem: "overlay".into()
        }
    );
    assert_eq!(
        classify_device((0, 54), &mountinfo, sys.root()),
        Backing::Unknown {
            reason: "no mount has device 0:54".into()
        }
    );
}

#[test]
fn cloud_disk_models_are_instance_storage_or_network_attached() {
    let sys = Sysfs::new();
    for (name, number, model, rotational) in [
        (
            "nvme1n1",
            "259:1",
            "Amazon EC2 NVMe Instance Storage",
            false,
        ),
        ("nvme0n1", "259:0", "Amazon Elastic Block Store", false),
        ("sdb", "8:16", "PersistentDisk", false),
        ("sdc", "8:32", "Virtual Disk", false),
        ("nvme2n1", "259:2", "Samsung SSD 990 PRO 2TB", false),
        ("sda", "8:0", "WDC WD40EFRX", true),
        ("nvme3n1", "259:3", "nvme_card", false),
        ("nvme4n1", "259:4", "nvme_card-pd", false),
        ("nvme5n1", "259:5", "Microsoft NVMe Direct Disk v2", false),
    ] {
        sys.disk(name, number, Some(model), rotational);
    }
    let local = |model: &str| Disk::LocalSsd {
        model: model.into(),
    };
    let network = |model: &str| Disk::Network {
        model: model.into(),
    };
    for (number, device, disk, ephemeral) in [
        (
            "259:1",
            "nvme1n1",
            local("Amazon EC2 NVMe Instance Storage"),
            Some("Amazon EC2 NVMe Instance Storage"),
        ),
        (
            "259:0",
            "nvme0n1",
            network("Amazon Elastic Block Store"),
            None,
        ),
        ("8:16", "sdb", network("PersistentDisk"), None),
        ("8:32", "sdc", network("Virtual Disk"), None),
        ("259:2", "nvme2n1", local("Samsung SSD 990 PRO 2TB"), None),
        ("8:0", "sda", Disk::Rotational, None),
        ("259:3", "nvme3n1", local("nvme_card"), Some("nvme_card")),
        ("259:4", "nvme4n1", network("nvme_card-pd"), None),
        (
            "259:5",
            "nvme5n1",
            local("Microsoft NVMe Direct Disk v2"),
            Some("Microsoft NVMe Direct Disk v2"),
        ),
    ] {
        let (major, minor) = number.split_once(':').unwrap();
        assert_eq!(
            classify_device(
                (major.parse().unwrap(), minor.parse().unwrap()),
                &mount(number, "ext4", &format!("/dev/{device}")),
                sys.root(),
            ),
            Backing::Block {
                device: device.into(),
                disk,
                ephemeral: ephemeral.map(str::to_owned),
            },
            "{device}"
        );
    }
}

#[test]
fn a_partition_reports_its_disk_and_a_disk_without_a_model_is_unknown() {
    let sys = Sysfs::new();
    let ebs = sys.disk(
        "nvme0n1",
        "259:0",
        Some("Amazon Elastic Block Store"),
        false,
    );
    sys.partition(&ebs, "nvme0n1p1", "259:5");
    let xen = sys.disk("xvdf", "202:80", None, false);
    sys.partition(&xen, "xvdf1", "202:81");

    assert_eq!(
        classify_device(
            (259, 5),
            &mount("259:5", "xfs", "/dev/nvme0n1p1"),
            sys.root()
        ),
        Backing::Block {
            device: "nvme0n1".into(),
            disk: Disk::Network {
                model: "Amazon Elastic Block Store".into()
            },
            ephemeral: None,
        }
    );
    assert!(matches!(
        classify_device((202, 81), &mount("202:81", "ext4", "/dev/xvdf1"), sys.root()),
        Backing::Unknown { reason } if reason.contains("`xvdf`")
    ));
    // Virtio disks report themselves rotational whatever backs them.
    sys.disk("vda", "252:0", None, true);
    assert!(matches!(
        classify_device((252, 0), &mount("252:0", "ext4", "/dev/vda"), sys.root()),
        Backing::Unknown { reason } if reason.contains("`vda`")
    ));
}

#[test]
fn arrays_are_as_slow_as_their_slowest_disk_and_ephemeral_if_any_disk_is() {
    let sys = Sysfs::new();
    const STORE: &str = "Amazon EC2 NVMe Instance Storage";
    let store_a = sys.disk("nvme1n1", "259:1", Some(STORE), false);
    let store_b = sys.disk("nvme2n1", "259:2", Some(STORE), false);
    let ebs = sys.disk(
        "nvme3n1",
        "259:3",
        Some("Amazon Elastic Block Store"),
        false,
    );
    let ebs_b = sys.disk(
        "nvme4n1",
        "259:4",
        Some("Amazon Elastic Block Store"),
        false,
    );
    let bare = sys.disk("vdb", "252:16", None, false);
    sys.array("md0", "9:0", &[&store_a, &store_b]);
    sys.array("md1", "9:1", &[&store_a, &ebs]);
    sys.array("md2", "9:2", &[&store_a, &bare]);
    sys.array("md3", "9:3", &[&ebs, &ebs_b]);
    sys.array("dm-0", "253:0", &[]);

    let classify = |number: &str| {
        let (major, minor) = number.split_once(':').unwrap();
        classify_device(
            (major.parse().unwrap(), minor.parse().unwrap()),
            &mount(number, "ext4", "/dev/md"),
            sys.root(),
        )
    };
    assert_eq!(
        classify("9:0"),
        Backing::Block {
            device: "md0".into(),
            disk: Disk::LocalSsd {
                model: STORE.into()
            },
            ephemeral: Some(STORE.into()),
        }
    );
    // EBS is the slower disk, but losing the instance-store half still
    // loses the array.
    assert_eq!(
        classify("9:1"),
        Backing::Block {
            device: "md1".into(),
            disk: Disk::Network {
                model: "Amazon Elastic Block Store".into()
            },
            ephemeral: Some(STORE.into()),
        }
    );
    assert_eq!(
        classify("9:3"),
        Backing::Block {
            device: "md3".into(),
            disk: Disk::Network {
                model: "Amazon Elastic Block Store".into()
            },
            ephemeral: None,
        }
    );
    assert!(matches!(classify("9:2"), Backing::Unknown { reason } if reason.contains("`vdb`")));
    // An array whose members cannot be listed is a disk without a model.
    assert!(matches!(classify("253:0"), Backing::Unknown { reason } if reason.contains("`dm-0`")));
}

#[test]
fn a_block_filesystem_without_a_sysfs_device_is_unknown() {
    let sys = Sysfs::new();
    assert_eq!(
        classify_device(
            (0, 40),
            &mount("0:40", "btrfs", "/dev/nvme0n1p2"),
            sys.root()
        ),
        Backing::Unknown {
            reason: "btrfs filesystem `/dev/nvme0n1p2` has no block device 0:40".into(),
        }
    );
}

#[test]
fn the_running_system_classifies_its_temporary_directory() {
    // Whatever stores it, a readable directory is classified without
    // panicking; an unreadable one is unknown.
    let _ = classify(&std::env::temp_dir());
    assert!(matches!(
        classify(Path::new("/nonexistent/helix-doctor")),
        Backing::Unknown { .. }
    ));
}
