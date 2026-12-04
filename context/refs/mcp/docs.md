---
url: https://lima-vm.io/docs/
title: "Lima: Linux Machines | Lima"
saved_at: "2026-12-01T10:15:27Z"
description: "Lima launches Linux virtual machines with automatic file sharing and port forwarding (similar to WSL2).\n✅ Automatic file sharing\n✅ Automatic port forwarding\n✅ Built-in support for containerd (Other container engines can be used too)\n✅ Intel on Intel\n✅ ARM on Intel\n✅ ARM on ARM\n✅ Intel on ARM\n✅ Various guest Linux distributions: AlmaLinux, Alpine, Arch Linux, Debian, Fedora, openSUSE, Oracle Linux, Rocky, Ubuntu (default), …\n✅ Experimental support for non-Linux guests: macOS, FreeBSD, and Windows\nRelated project: sshocker (ssh with file sharing and port forwarding)"
---

# Lima: Linux Machines | Lima

Lima launches Linux virtual machines with automatic file sharing and port forwarding (similar to WSL2).

✅ Automatic file sharing

✅ Automatic port forwarding

✅ Built-in support for [containerd](https://containerd.io) ( [Other container engines can be used too](https://lima-vm.io/docs/examples/containers/))

✅ Intel on Intel

✅ [ARM on Intel](https://lima-vm.io/docs/config/multi-arch/)

✅ ARM on ARM

✅ [Intel on ARM](https://lima-vm.io/docs/config/multi-arch/)

✅ Various guest Linux distributions: [AlmaLinux](https://github.com/lima-vm/lima/tree/master/templates/almalinux.yaml), [Alpine](https://github.com/lima-vm/lima/tree/master/templates/alpine.yaml), [Arch Linux](https://github.com/lima-vm/lima/tree/master/templates/archlinux.yaml), [Debian](https://github.com/lima-vm/lima/tree/master/templates/debian.yaml), [Fedora](https://github.com/lima-vm/lima/tree/master/templates/fedora.yaml), [openSUSE](https://github.com/lima-vm/lima/tree/master/templates/opensuse.yaml), [Oracle Linux](https://github.com/lima-vm/lima/tree/master/templates/oraclelinux.yaml), [Rocky](https://github.com/lima-vm/lima/tree/master/templates/rocky.yaml), [Ubuntu](https://github.com/lima-vm/lima/tree/master/templates/ubuntu.yaml) (default), …

✅ Experimental support for non-Linux guests: [macOS](https://lima-vm.io/docs/usage/guests/macos/), [FreeBSD](https://lima-vm.io/docs/usage/guests/freebsd/), and [Windows](https://lima-vm.io/docs/usage/guests/windows/)

Related project: [sshocker (ssh with file sharing and port forwarding)](https://github.com/lima-vm/sshocker)

This project is unrelated to [The Lima driver project (driver for ARM Mali GPUs)](https://gitlab.freedesktop.org/lima).

## Project history

Lima began in May 2021, aiming at promoting [containerd](https://containerd.io) including [nerdctl (contaiNERD ctl)](https://github.com/containerd/nerdctl)
to Mac users.
Later the project scope was expanded to support other containers
and non-container applications as well.
Lima also supports non-macOS hosts (Linux, NetBSD, etc.).

Lima joined the [Cloud Native Computing Foundation (CNCF)](https://cncf.io)
in September 2022 as a Sandbox project.
The project was promoted to the Incubating level in October 2025.