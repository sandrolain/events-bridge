---
url: https://docs.docker.com/engine/security/seccomp
title: Seccomp security profiles for Docker | Docker Docs
saved_at: "2026-12-01T08:03:24Z"
description: Enabling seccomp in Docker
keywords: seccomp,security,docker,documentation
---

# Seccomp security profiles for Docker | Docker Docs

[Docs](/)/ [Application development](/c/dev/)/ [Docker Engine](/engine/)/ [Security](/engine/security/)/Seccomp security profiles for Docker

# Seccomp security profiles for Docker

Enabling seccomp in Docker

Ask Docker
Copy Markdown
[View\
Markdown](https://docs.docker.com/engine/security/seccomp.md)

On this page:
Docker Engine

[Overview](/engine/)

- [Install](/engine/install/ "Install Docker Engine")

- [Ubuntu](/engine/install/ubuntu/ "Install Docker Engine on Ubuntu")
- [Debian](/engine/install/debian/ "Install Docker Engine on Debian")
- [RHEL](/engine/install/rhel/ "Install Docker Engine on RHEL")
- [AlmaLinux](/engine/install/almalinux/ "Install Docker Engine on AlmaLinux")
- [Oracle Linux](/engine/install/oraclelinux/ "Install Docker Engine on Oracle Linux")
- [Rocky Linux](/engine/install/rockylinux/ "Install Docker Engine on Rocky Linux")
- [Fedora](/engine/install/fedora/ "Install Docker Engine on Fedora")
- [Raspberry Pi OS (32-bit / armhf)](/engine/install/raspberry-pi-os/ "Install Docker Engine on Raspberry Pi OS (32-bit / armhf)")
- [CentOS](/engine/install/centos/ "Install Docker Engine on CentOS")
- [Binaries](/engine/install/binaries/ "Install Docker Engine from binaries")
- [Post-installation steps](/engine/install/linux-postinstall/ "Linux post-installation steps for Docker Engine")

- [Storage](/engine/storage/ "Storage")

- [Volumes](/engine/storage/volumes/ "Volumes")
- [Bind mounts](/engine/storage/bind-mounts/ "Bind mounts")
- [tmpfs mounts](/engine/storage/tmpfs/ "tmpfs mounts")
- [Image mounts](/engine/storage/image-mounts/ "Image mounts")
- [Storage drivers](/engine/storage/drivers/ "Storage drivers")

- [Select a storage driver](/engine/storage/drivers/select-storage-driver/ "Select a storage driver")
- [BTRFS storage driver](/engine/storage/drivers/btrfs-driver/ "BTRFS storage driver")
- [Device Mapper storage driver (deprecated)](/engine/storage/drivers/device-mapper-driver/ "Device Mapper storage driver (deprecated)")
- [OverlayFS storage driver](/engine/storage/drivers/overlayfs-driver/ "OverlayFS storage driver")
- [VFS storage driver](/engine/storage/drivers/vfs-driver/ "VFS storage driver")
- [windowsfilter storage driver](/engine/storage/drivers/windowsfilter-driver/ "windowsfilter storage driver")
- [ZFS storage driver](/engine/storage/drivers/zfs-driver/ "ZFS storage driver")

- [containerd image store](/engine/storage/containerd/ "containerd image store with Docker Engine")

- [Networking](/engine/network/ "Networking overview")

- [Docker with iptables](/engine/network/firewall-iptables/ "Docker with iptables")
- [Docker with nftables](/engine/network/firewall-nftables/ "Docker with nftables")
- [Packet filtering and firewalls](/engine/network/packet-filtering-firewalls/ "Packet filtering and firewalls")
- [Port publishing and mapping](/engine/network/port-publishing/ "Port publishing and mapping")
- [Network drivers](/engine/network/drivers/ "Network drivers")

- [Bridge network driver](/engine/network/drivers/bridge/ "Bridge network driver")
- [Host network driver](/engine/network/drivers/host/ "Host network driver")
- [IPvlan network driver](/engine/network/drivers/ipvlan/ "IPvlan network driver")
- [Macvlan network driver](/engine/network/drivers/macvlan/ "Macvlan network driver")
- [None network driver](/engine/network/drivers/none/ "None network driver")
- [Overlay network driver](/engine/network/drivers/overlay/ "Overlay network driver")

- [CA certificates](/engine/network/ca-certs/ "Use CA certificates with Docker")
- [Legacy container links](/engine/network/links/ "Legacy container links")

- Containers

- [Start containers automatically](/engine/containers/start-containers-automatically/ "Start containers automatically")
- [Run multiple processes in a container](/engine/containers/multi-service_container/ "Run multiple processes in a container")
- [Resource constraints](/engine/containers/resource_constraints/ "Resource constraints")
- [GPU access](/engine/containers/gpu/ "GPU access")
- [Runtime metrics](/engine/containers/runmetrics/ "Runtime metrics")
- [Running containers](/engine/containers/run/ "Running containers")

- CLI

- [Completion](/engine/cli/completion/ "Completion")
- [Proxy configuration](/engine/cli/proxy/ "Use a proxy server with the Docker CLI")
- [Filter commands](/engine/cli/filter/ "Filter commands")
- [Format command and log output](/engine/cli/formatting/ "Format command and log output")
- [OpenTelemetry for the Docker CLI](/engine/cli/otel/ "OpenTelemetry for the Docker CLI")

- [Daemon](/engine/daemon/ "Docker daemon configuration overview")

- [Start the daemon](/engine/daemon/start/ "Start the daemon")
- [Use IPv6 networking](/engine/daemon/ipv6/ "Use IPv6 networking")
- [Daemon proxy configuration](/engine/daemon/proxy/ "Daemon proxy configuration")
- [Embedded containerdExperimental](/engine/daemon/embedded-containerd/ "Run containerd in the Docker daemon")
- [Live restore](/engine/daemon/live-restore/ "Live restore")
- [JobsExperimental](/engine/daemon/jobs/ "Manage jobs in Docker Engine")
- [Alternative container runtimes](/engine/daemon/alternative-runtimes/ "Alternative container runtimes")
- [Collect Docker metrics with Prometheus](/engine/daemon/prometheus/ "Collect Docker metrics with Prometheus")
- [Configure remote access for Docker daemon](/engine/daemon/remote-access/ "Configure remote access for Docker daemon")
- [Read the daemon logs](/engine/daemon/logs/ "Read the daemon logs")
- [Troubleshooting the Docker daemon](/engine/daemon/troubleshoot/ "Troubleshooting the Docker daemon")

- Manage resources

- [Docker contexts](/engine/manage-resources/contexts/ "Docker contexts")
- [Docker object labels](/engine/manage-resources/labels/ "Docker object labels")
- [Prune unused Docker objects](/engine/manage-resources/pruning/ "Prune unused Docker objects")

- [Logs and metrics](/engine/logging/ "View container logs")

- [Configure logging drivers](/engine/logging/configure/ "Configure logging drivers")
- [Customize log driver output](/engine/logging/log_tags/ "Customize log driver output")
- Logging drivers

- [Amazon CloudWatch Logs logging driver](/engine/logging/drivers/awslogs/ "Amazon CloudWatch Logs logging driver")
- [ETW logging driver](/engine/logging/drivers/etwlogs/ "ETW logging driver")
- [Fluentd logging driver](/engine/logging/drivers/fluentd/ "Fluentd logging driver")
- [Google Cloud Logging driver](/engine/logging/drivers/gcplogs/ "Google Cloud Logging driver")
- [Graylog Extended Format logging driver](/engine/logging/drivers/gelf/ "Graylog Extended Format logging driver")
- [Journald logging driver](/engine/logging/drivers/journald/ "Journald logging driver")
- [JSON File logging driver](/engine/logging/drivers/json-file/ "JSON File logging driver")
- [Local file logging driver](/engine/logging/drivers/local/ "Local file logging driver")
- [Splunk logging driver](/engine/logging/drivers/splunk/ "Splunk logging driver")
- [Syslog logging driver](/engine/logging/drivers/syslog/ "Syslog logging driver")

- [Use a logging driver plugin](/engine/logging/plugins/ "Use a logging driver plugin")
- [Use docker logs with remote logging drivers](/engine/logging/dual-logging/ "Use docker logs with remote logging drivers")

- [Security](/engine/security/ "Docker Engine security")

- [Rootless mode](/engine/security/rootless/ "Rootless mode")

- [UID/GID mapping](/engine/security/rootless/uid-gid-mapping/ "UID/GID mapping")
- [Tips](/engine/security/rootless/tips/ "Tips")
- [Troubleshooting](/engine/security/rootless/troubleshoot/ "Troubleshooting")

- [Antivirus software and Docker](/engine/security/antivirus/ "Antivirus software and Docker")
- [AppArmor security profiles for Docker](/engine/security/apparmor/ "AppArmor security profiles for Docker")
- [Content trust in Docker](/engine/security/trust/ "Content trust in Docker")

- [Automation with content trust](/engine/security/trust/trust_automation/ "Automation with content trust")
- [Delegations for content trust](/engine/security/trust/trust_delegation/ "Delegations for content trust")
- [Deploy Notary Server with Compose](/engine/security/trust/deploying_notary/ "Deploy Notary Server with Compose")
- [Manage keys for content trust](/engine/security/trust/trust_key_mng/ "Manage keys for content trust")
- [Play in a content trust sandbox](/engine/security/trust/trust_sandbox/ "Play in a content trust sandbox")

- [Docker security non-events](/engine/security/non-events/ "Docker security non-events")
- [Isolate containers with a user namespace](/engine/security/userns-remap/ "Isolate containers with a user namespace")
- [Protect the Docker daemon socket](/engine/security/protect-access/ "Protect the Docker daemon socket")
- [Seccomp security profiles for Docker](/engine/security/seccomp/ "Seccomp security profiles for Docker")
- [Verify repository client with certificates](/engine/security/certificates/ "Verify repository client with certificates")

- [Swarm mode](/engine/swarm/ "Swarm mode")

- [Administer and maintain a swarm of Docker Engines](/engine/swarm/admin_guide/ "Administer and maintain a swarm of Docker Engines")
- [Deploy a stack to a swarm](/engine/swarm/stack-deploy/ "Deploy a stack to a swarm")
- [Deploy services to a swarm](/engine/swarm/services/ "Deploy services to a swarm")
- [Getting started with Swarm mode](/engine/swarm/swarm-tutorial/ "Getting started with Swarm mode")

- [Create a swarm](/engine/swarm/swarm-tutorial/create-swarm/ "Create a swarm")
- [Add nodes to the swarm](/engine/swarm/swarm-tutorial/add-nodes/ "Add nodes to the swarm")
- [Deploy a service to the swarm](/engine/swarm/swarm-tutorial/deploy-service/ "Deploy a service to the swarm")
- [Inspect a service on the swarm](/engine/swarm/swarm-tutorial/inspect-service/ "Inspect a service on the swarm")
- [Scale the service in the swarm](/engine/swarm/swarm-tutorial/scale-service/ "Scale the service in the swarm")
- [Delete the service running on the swarm](/engine/swarm/swarm-tutorial/delete-service/ "Delete the service running on the swarm")
- [Apply rolling updates to a service](/engine/swarm/swarm-tutorial/rolling-update/ "Apply rolling updates to a service")
- [Drain a node on the swarm](/engine/swarm/swarm-tutorial/drain-node/ "Drain a node on the swarm")

- How swarm works

- [How nodes work](/engine/swarm/how-swarm-mode-works/nodes/ "How nodes work")
- [How services work](/engine/swarm/how-swarm-mode-works/services/ "How services work")
- [Manage swarm security with public key infrastructure (PKI)](/engine/swarm/how-swarm-mode-works/pki/ "Manage swarm security with public key infrastructure (PKI)")
- [Swarm task states](/engine/swarm/how-swarm-mode-works/swarm-task-states/ "Swarm task states")

- [Join nodes to a swarm](/engine/swarm/join-nodes/ "Join nodes to a swarm")
- [Lock your swarm to protect its encryption key](/engine/swarm/swarm_manager_locking/ "Lock your swarm to protect its encryption key")
- [Manage nodes in a swarm](/engine/swarm/manage-nodes/ "Manage nodes in a swarm")
- [Manage sensitive data with Docker secrets](/engine/swarm/secrets/ "Manage sensitive data with Docker secrets")
- [Manage swarm service networks](/engine/swarm/networking/ "Manage swarm service networks")
- [Raft consensus in swarm mode](/engine/swarm/raft/ "Raft consensus in swarm mode")
- [Run Docker Engine in swarm mode](/engine/swarm/swarm-mode/ "Run Docker Engine in swarm mode")
- [Store configuration data using Docker Configs](/engine/swarm/configs/ "Store configuration data using Docker Configs")
- [Swarm mode key concepts](/engine/swarm/key-concepts/ "Swarm mode key concepts")
- [Use Swarm mode routing mesh](/engine/swarm/ingress/ "Use Swarm mode routing mesh")

- [Deprecated features](/engine/deprecated/ "Deprecated Docker Engine features")
- [Docker Engine plugins](/engine/extend/ "Docker Engine managed plugin system")

- [Access authorization plugin](/engine/extend/plugins_authorization/ "Access authorization plugin")
- [Docker log driver plugins](/engine/extend/plugins_logging/ "Docker log driver plugins")
- [Docker network driver plugins](/engine/extend/plugins_network/ "Docker network driver plugins")
- [Docker Plugin API](/engine/extend/plugin_api/ "Docker Plugin API")
- [Docker volume plugins](/engine/extend/plugins_volume/ "Docker volume plugins")
- [Plugin Config Version 1 of Plugin V2](/engine/extend/config/ "Plugin Config Version 1 of Plugin V2")
- [Use Docker Engine plugins](/engine/extend/legacy_plugins/ "Use Docker Engine plugins")

- Release notes

- [Engine v29](/engine/release-notes/29/ "Docker Engine version 29 release notes")
- [Engine v28](/engine/release-notes/28/ "Docker Engine version 28 release notes")
- [Engine v27](/engine/release-notes/27/ "Docker Engine version 27 release notes")
- [Engine v26.1](/engine/release-notes/26.1/ "Docker Engine 26.1 release notes")
- [Engine v26.0](/engine/release-notes/26.0/ "Docker Engine 26.0 release notes")
- [Engine v25.0](/engine/release-notes/25.0/ "Docker Engine 25.0 release notes")
- [Engine v24.0](/engine/release-notes/24.0/ "Docker Engine 24.0 release notes")
- [Engine v23.0](/engine/release-notes/23.0/ "Docker Engine 23.0 release notes")
- [Engine v20.10](/engine/release-notes/20.10/ "Docker Engine 20.10 release notes")
- [Engine v19.03](/engine/release-notes/19.03/ "Docker Engine 19.03 release notes")
- [Engine v18.09](/engine/release-notes/18.09/ "Docker Engine 18.09 release notes")
- [Engine v18.06](/engine/release-notes/18.06/ "Docker Engine 18.06 release notes")
- [Engine v18.05](/engine/release-notes/18.05/ "Docker Engine 18.05 release notes")
- [Engine v18.04](/engine/release-notes/18.04/ "Docker Engine 18.04 release notes")
- [Engine v18.03](/engine/release-notes/18.03/ "Docker Engine 18.03 release notes")
- [Engine v18.02](/engine/release-notes/18.02/ "Docker Engine 18.02 release notes")
- [Engine v18.01](/engine/release-notes/18.01/ "Docker Engine 18.01 release notes")
- [Engine v17.12](/engine/release-notes/17.12/ "Docker Engine 17.12 release notes")
- [Engine v17.11](/engine/release-notes/17.11/ "Docker Engine 17.11 release notes")
- [Engine v17.10](/engine/release-notes/17.10/ "Docker Engine 17.10 release notes")
- [Engine v17.09](/engine/release-notes/17.09/ "Docker Engine 17.09 release notes")
- [Engine v17.07](/engine/release-notes/17.07/ "Docker Engine 17.07 release notes")
- [Engine v17.06](/engine/release-notes/17.06/ "Docker Engine 17.06 release notes")
- [Engine v17.05](/engine/release-notes/17.05/ "Docker Engine 17.05 release notes")
- [Engine v17.04](/engine/release-notes/17.04/ "Docker Engine 17.04 release notes")
- [Engine v17.03](/engine/release-notes/17.03/ "Docker Engine 17.03 release notes")
- [Prior releases](/engine/release-notes/prior-releases/ "Docker Engine prior releases")

Related reference

- [docker](/reference/cli/docker/)
- [dockerd](/reference/cli/dockerd/)
- [Docker Engine API](/reference/api/engine/)
- [Registry API](/reference/api/registry/latest/)

Secure computing mode ( `seccomp`) is a Linux kernel feature. You can use it to
restrict the actions available within the container. The `seccomp()` system
call operates on the seccomp state of the calling process. You can use this
feature to restrict your application's access.

This feature is available only if Docker has been built with `seccomp` and the
kernel is configured with `CONFIG_SECCOMP` enabled. To check if your kernel
supports `seccomp`:

```console
$ grep CONFIG_SECCOMP= /boot/config-$(uname -r)
CONFIG_SECCOMP=y

```

## [Pass a profile for a container](\#pass-a-profile-for-a-container)

The [default `seccomp` profile](https://github.com/moby/profiles/blob/main/seccomp/default.json)
provides a sane default for running containers with seccomp and disables around
44 system calls out of 300+. It is moderately protective while providing wide
application compatibility.

In effect, the profile is an allowlist that denies access to system calls by
default and then allows specific system calls. The profile works by defining a
`defaultAction` of `SCMP_ACT_ERRNO` and overriding that action only for specific
system calls. The effect of `SCMP_ACT_ERRNO` is to cause a `Permission Denied`
error. Next, the profile defines a specific list of system calls which are fully
allowed, because their `action` is overridden to be `SCMP_ACT_ALLOW`. Finally,
some specific rules are for individual system calls such as `personality`, and others,
to allow variants of those system calls with specific arguments.

`seccomp` is instrumental for running Docker containers with least privilege. It
is not recommended to change the default `seccomp` profile.

When you run a container, it uses the default profile unless you override it
with the `--security-opt` option. For example, the following explicitly
specifies a policy:

```console
$ docker run --rm \
             -it \
             --security-opt seccomp=/path/to/seccomp/profile.json \
             hello-world

```

The Docker CLI resolves a relative profile path from the working directory
where you invoke `docker`. The CLI reads the profile and sends its contents to
the daemon, so the profile must be available on the client host when the client
and daemon run on separate hosts.

### [Significant syscalls blocked by the default profile](\#significant-syscalls-blocked-by-the-default-profile)

Docker's default seccomp profile is an allowlist which specifies the calls that
are allowed. The table below lists the significant (but not all) syscalls that
are effectively blocked because they are not on the allowlist. The table includes
the reason each syscall is blocked rather than white-listed.

| Syscall | Description |
| --- | --- |
| `acct` | Accounting syscall which could let containers disable their own resource limits or process accounting. Also gated by `CAP_SYS_PACCT`. |
| `add_key` | Prevent containers from using the kernel keyring, which is not namespaced. |
| `bpf` | Deny loading potentially persistent BPF programs into kernel, already gated by `CAP_SYS_ADMIN`. |
| `clock_adjtime` | Time/date is not namespaced. Also gated by `CAP_SYS_TIME`. |
| `clock_settime` | Time/date is not namespaced. Also gated by `CAP_SYS_TIME`. |
| `clone` | Deny cloning new namespaces. Also gated by `CAP_SYS_ADMIN` for CLONE\_\* flags, except `CLONE_NEWUSER`. |
| `create_module` | Deny manipulation and functions on kernel modules. Obsolete. Also gated by `CAP_SYS_MODULE`. |
| `delete_module` | Deny manipulation and functions on kernel modules. Also gated by `CAP_SYS_MODULE`. |
| `finit_module` | Deny manipulation and functions on kernel modules. Also gated by `CAP_SYS_MODULE`. |
| `get_kernel_syms` | Deny retrieval of exported kernel and module symbols. Obsolete. |
| `get_mempolicy` | Syscall that modifies kernel memory and NUMA settings. Already gated by `CAP_SYS_NICE`. |
| `init_module` | Deny manipulation and functions on kernel modules. Also gated by `CAP_SYS_MODULE`. |
| `ioperm` | Prevent containers from modifying kernel I/O privilege levels. Already gated by `CAP_SYS_RAWIO`. |
| `iopl` | Prevent containers from modifying kernel I/O privilege levels. Already gated by `CAP_SYS_RAWIO`. |
| `io_uring_enter` | Blocked due to security vulnerabilities that can be exploited to break out of containers. See [moby/moby#46762](https://github.com/moby/moby/pull/46762)<br>. |
| `io_uring_register` | Blocked due to security vulnerabilities that can be exploited to break out of containers. See [moby/moby#46762](https://github.com/moby/moby/pull/46762)<br>. |
| `io_uring_setup` | Blocked due to security vulnerabilities that can be exploited to break out of containers. See [moby/moby#46762](https://github.com/moby/moby/pull/46762)<br>. |
| `kcmp` | Restrict process inspection capabilities, already blocked by dropping `CAP_SYS_PTRACE`. |
| `kexec_file_load` | Sister syscall of `kexec_load` that does the same thing, slightly different arguments. Also gated by `CAP_SYS_BOOT`. |
| `kexec_load` | Deny loading a new kernel for later execution. Also gated by `CAP_SYS_BOOT`. |
| `keyctl` | Prevent containers from using the kernel keyring, which is not namespaced. |
| `lookup_dcookie` | Tracing/profiling syscall, which could leak a lot of information on the host. Also gated by `CAP_SYS_ADMIN`. |
| `mbind` | Syscall that modifies kernel memory and NUMA settings. Already gated by `CAP_SYS_NICE`. |
| `mount` | Deny mounting, already gated by `CAP_SYS_ADMIN`. |
| `move_pages` | Syscall that modifies kernel memory and NUMA settings. |
| `nfsservctl` | Deny interaction with the kernel NFS daemon. Obsolete since Linux 3.1. |
| `open_by_handle_at` | Cause of an old container breakout. Also gated by `CAP_DAC_READ_SEARCH`. |
| `perf_event_open` | Tracing/profiling syscall, which could leak a lot of information on the host. |
| `personality` | Prevent container from enabling BSD emulation. Not inherently dangerous, but poorly tested, potential for a lot of kernel vulnerabilities. |
| `pivot_root` | Deny `pivot_root`, should be privileged operation. |
| `process_vm_readv` | Restrict process inspection capabilities, already blocked by dropping `CAP_SYS_PTRACE`. |
| `process_vm_writev` | Restrict process inspection capabilities, already blocked by dropping `CAP_SYS_PTRACE`. |
| `ptrace` | Tracing/profiling syscall. Blocked in Linux kernel versions before 4.8 to avoid seccomp bypass. Tracing/profiling arbitrary processes is already blocked by dropping `CAP_SYS_PTRACE`, because it could leak a lot of information on the host. |
| `query_module` | Deny manipulation and functions on kernel modules. Obsolete. |
| `quotactl` | Quota syscall which could let containers disable their own resource limits or process accounting. Also gated by `CAP_SYS_ADMIN`. |
| `reboot` | Don't let containers reboot the host. Also gated by `CAP_SYS_BOOT`. |
| `request_key` | Prevent containers from using the kernel keyring, which is not namespaced. |
| `set_mempolicy` | Syscall that modifies kernel memory and NUMA settings. Already gated by `CAP_SYS_NICE`. |
| `setns` | Deny associating a thread with a namespace. Also gated by `CAP_SYS_ADMIN`. |
| `settimeofday` | Time/date is not namespaced. Also gated by `CAP_SYS_TIME`. |
| `stime` | Time/date is not namespaced. Also gated by `CAP_SYS_TIME`. |
| `socket` | Blocked for `AF_ALG` to prevent in-container privilege escalation via the kernel cryptographic API ( [CVE-2026-31431](https://nvd.nist.gov/vuln/detail/CVE-2026-31431)<br>). Also blocked for `AF_VSOCK`. Seccomp argument filtering doesn't cover `socketcall(2)`. The default AppArmor profile and SELinux policy module deny both address families through `socket(2)` and `socketcall(2)`. See [moby/moby#52494](https://github.com/moby/moby/pull/52494)<br>and [moby/moby#53551](https://github.com/moby/moby/pull/53551)<br>. |
| `swapon` | Deny start/stop swapping to file/device. Also gated by `CAP_SYS_ADMIN`. |
| `swapoff` | Deny start/stop swapping to file/device. Also gated by `CAP_SYS_ADMIN`. |
| `sysfs` | Obsolete syscall. |
| `_sysctl` | Obsolete, replaced by /proc/sys. |
| `umount` | Should be a privileged operation. Also gated by `CAP_SYS_ADMIN`. |
| `umount2` | Should be a privileged operation. Also gated by `CAP_SYS_ADMIN`. |
| `unshare` | Deny cloning new namespaces for processes. Also gated by `CAP_SYS_ADMIN`, with the exception of `unshare --user`. |
| `uselib` | Older syscall related to shared libraries, unused for a long time. |
| `userfaultfd` | Userspace page fault handling, largely needed for process migration. |
| `ustat` | Obsolete syscall. |
| `vm86` | In kernel x86 real mode virtual machine. Also gated by `CAP_SYS_ADMIN`. |
| `vm86old` | In kernel x86 real mode virtual machine. Also gated by `CAP_SYS_ADMIN`. |

> Important
>
> The SELinux rule that blocks `AF_VSOCK` requires SELinux userspace 3.6 or
> later, the `container-selinux` policy, and SELinux enabled for the Docker
> daemon. RHEL 8 ships an older SELinux userspace, so its standard packages
> can't apply this rule. On affected hosts, use AppArmor or a custom seccomp
> profile that denies `socketcall`. Denying `socketcall` can break networking
> for 32-bit programs that use it.

## [Run without the default seccomp profile](\#run-without-the-default-seccomp-profile)

You can pass `unconfined` to run a container without the default seccomp
profile.

```console
$ docker run --rm -it --security-opt seccomp=unconfined debian:latest \
    unshare --map-root-user --user sh -c whoami

```

[Edit this page](https://github.com/docker/docs/edit/main/content/manuals/engine/security/seccomp.md) [Request changes](https://github.com/docker/docs/issues/new?template=doc_issue.yml&location=https%3a%2f%2fdocs.docker.com%2fengine%2fsecurity%2fseccomp%2f&labels=status%2Ftriage)

Table of contents

- [Pass a profile for a container](#pass-a-profile-for-a-container)
  - [Significant syscalls blocked by the default profile](#significant-syscalls-blocked-by-the-default-profile)
- [Run without the default seccomp profile](#run-without-the-default-seccomp-profile)

Ask a question about DockerAsk Docker