---
url: https://github.com/lima-vm/lima
title: "GitHub - lima-vm/lima: Linux virtual machines, with a focus on running containers · GitHub"
saved_at: "2026-12-01T10:15:27Z"
description: "Linux virtual machines, with a focus on running containers - lima-vm/lima"
---

# GitHub - lima-vm/lima: Linux virtual machines, with a focus on running containers · GitHub

[\[🌎 **Web site**\]](https://lima-vm.io/) [\[📖 **Documentation**\]](https://lima-vm.io/docs/) [\[👤 **Slack ( `#lima`)**\]](https://slack.cncf.io)

![Shows a stylized 'Lima' text in bold, modern font](https://github.com/lima-vm/lima/raw/master/website/static/images/logo.svg)

[![Ask DeepWiki](https://camo.githubusercontent.com/b876cdb51d268b8a0cfce1b2864a90ee8f7a16ac8d39c439d6367495a3b63dd9/68747470733a2f2f6465657077696b692e636f6d2f62616467652e737667)](https://deepwiki.com/lima-vm/lima)[![OpenSSF Best Practices](https://camo.githubusercontent.com/6def3316e359d05351ee25addd295f9f30ebec57e5fe39bce641a44862ca2435/68747470733a2f2f7777772e626573747072616374696365732e6465762f70726f6a656374732f363530352f6261646765)](https://www.bestpractices.dev/projects/6505)[![OpenSSF Scorecard](https://camo.githubusercontent.com/959f3ddcd418e05c0c96178201a93090428e9b57d079ecc5cd4301c238a172f3/68747470733a2f2f6170692e73636f7265636172642e6465762f70726f6a656374732f6769746875622e636f6d2f6c696d612d766d2f6c696d612f6261646765)](https://scorecard.dev/viewer/?uri=github.com/lima-vm/lima)

[Lima](https://lima-vm.io/) launches Linux virtual machines with automatic file sharing and port forwarding (similar to WSL2).

The original goal of Lima was to promote [containerd](https://containerd.io) including [nerdctl (contaiNERD ctl)](https://github.com/containerd/nerdctl)
to Mac users, but Lima can be used for non-container applications as well.

Lima also supports other container engines (Docker, Podman, Kubernetes, etc.) and non-macOS hosts (Linux, NetBSD, etc.).

Set up (Homebrew):

```
brew install lima
limactl start
```

If you are on Windows, Lima can be installed through PowerShell using:

```
winget install Lima.Lima
```

For other installation methods, see [https://lima-vm.io/docs/installation/](https://lima-vm.io/docs/installation/).

To run Linux commands:

```
lima uname -a
```

To run containers with containerd:

```
lima nerdctl run --rm hello-world
```

To run containers with Docker:

```
limactl start template:docker
export DOCKER_HOST=$(limactl list docker --format 'unix://{{.Dir}}/sock/docker.sock')
docker run --rm hello-world
```

To run containers with Kubernetes:

```
limactl start template:k8s
export KUBECONFIG=$(limactl list k8s --format '{{.Dir}}/copied-from-guest/kubeconfig.yaml')
kubectl apply -f ...
```

See [https://lima-vm.io/docs/](https://lima-vm.io/docs/) for the further information.

The "sbom" download contains SBOM in the CycloneDX format since v2.3.

There are both "app" \*.bom.json and "mod" bom.json files:

- SBOMs generated with "app" include only those modules that the target application
actually depends on. Modules required by tests or packages that are not imported
by the application are not included. Build constraints are evaluated, which enables
a very detailed view of what's really compiled into an application's binary.

- SBOMs generated with "mod" include the aggregate of modules required by all
packages in the target module. This optionally includes modules required by
tests and test packages. Build constraints are NOT evaluated, allowing for
a "whole picture" view on the target module's dependencies.

We welcome contributions! Please see our [Contributing Guide](https://lima-vm.io/docs/community/contributing/) for details on:

- **Developer Certificate of Origin (DCO)**: All commits must be signed off with `git commit -s`
- Code licensing and pull request guidelines
- Testing requirements

Container environments:

- [Rancher Desktop](https://rancherdesktop.io/): Kubernetes and container management to the desktop
- [Colima](https://github.com/abiosoft/colima): Docker (and Kubernetes) on macOS with minimal setup
- [Finch](https://github.com/runfinch/finch): Finch is a command line client for local container development
- [Podman Desktop](https://podman-desktop.io/): Podman Desktop GUI has a plug-in for Lima virtual machines

GUI:

- [Lima xbar plugin](https://github.com/unixorn/lima-xbar-plugin): [xbar](https://xbarapp.com/) plugin to start/stop VMs from the menu bar and see their running status.
- [lima-gui](https://github.com/afbjorklund/lima-gui): Qt GUI for Lima

- [GitHub Discussions](https://github.com/lima-vm/lima/discussions)
- `#lima` channel in the CNCF Slack

  - New account: [https://slack.cncf.io/](https://slack.cncf.io/)
  - Login: [https://cloud-native.slack.com/](https://cloud-native.slack.com/)
- Community meetings on Zoom (tentatively monthly)
  - Meeting notes & agenda proposals: [https://github.com/lima-vm/lima/discussions/categories/meetings](https://github.com/lima-vm/lima/discussions/categories/meetings)
  - Calendar: [https://zoom-lfx.platform.linuxfoundation.org/meetings/lima](https://zoom-lfx.platform.linuxfoundation.org/meetings/lima)

Follow us for project updates, release announcements, and community news:

- [https://x.com/thelimaproject](https://x.com/thelimaproject)
- [https://mastodon.social/@TheLimaProject](https://mastodon.social/@TheLimaProject)

Lima follows the [CNCF Code of Conduct](https://github.com/cncf/foundation/blob/main/code-of-conduct.md).

* * *

**We are a [Cloud Native Computing Foundation](https://cncf.io/) incubating project.**

![](https://camo.githubusercontent.com/c50e3a29cb1a90ea777d266a309bf943787ca75f45fc6b6fdd1457ae3c4e06ea/68747470733a2f2f7777772e636e63662e696f2f77702d636f6e74656e742f75706c6f6164732f323032322f30372f636e63662d636f6c6f722d62672e737667)

The Linux Foundation® (TLF) has registered trademarks and uses trademarks. For a list of TLF trademarks, see [Trademark Usage](https://www.linuxfoundation.org/legal/trademark-usage).