/*
Copyright © contributors to CloudNativePG, established as
CloudNativePG a Series of LF Projects, LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

SPDX-License-Identifier: Apache-2.0
*/

// A Helmify module

package main

import (
	"fmt"

	"dagger/helmify/internal/dagger"
)

type Helmify struct {
}

func (m *Helmify) Run(
	// source is the directory containing the source code for the project
	source *dagger.Directory,
	// Multi-arch base image used to run kustomize and helmify
	// renovate image: datasource=docker depName=alpine versioning=docker
	// +default="alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f"
	// +optional
	baseImage string,
	// Version of kustomize to use.
	// renovate: datasource=github-releases depName=kubernetes-sigs/kustomize extractVersion=^kustomize/(?<version>.*)$
	// +default="v5.8.3"
	// +optional
	kustomizeVersion string,
	// Version of Helmify to use.
	// renovate: datasource=github-tags depName=arttor/helmify versioning=semver
	// +default="v0.4.20"
	// +optional
	helmifyVersion string,
) *dagger.Directory {
	// Download the binaries matching the container architecture
	install := fmt.Sprintf(`set -e
case "$(uname -m)" in
  x86_64) arch=amd64; helmify_arch=x86_64 ;;
  aarch64) arch=arm64; helmify_arch=arm64 ;;
esac
wget -qO- https://github.com/kubernetes-sigs/kustomize/releases/download/kustomize%%2F%[1]s/kustomize_%[1]s_linux_$arch.tar.gz | tar xz -C /usr/local/bin kustomize
wget -qO- https://github.com/arttor/helmify/releases/download/%[2]s/helmify_Linux_$helmify_arch.tar.gz | tar xz -C /usr/local/bin helmify
`, kustomizeVersion, helmifyVersion)

	ctr := dag.Container().From(baseImage).
		WithExec([]string{"sh", "-c", install}).
		WithMountedDirectory("/src", source).
		WithWorkdir("/src").
		WithExec([]string{
			"sh", "-c",
			"kustomize build default | helmify -crd-dir -add-webhook-option",
		})
	return ctr.Directory("/src/chart")
}
