#!/usr/bin/env bash
# Run the vepyr/annotate nf-tests natively with the module's own Wave containers,
# on Linux (x86_64 or aarch64) or Apple Silicon.
#
# Usage: ./dev/nf-test-local.sh [extra nf-test args, e.g. --update-snapshot]
#
# main.nf names only the linux/amd64 image; meta.yml lists both. The runner
# picks the one matching the host from meta.yml, so an arm64 host never runs the
# amd64 image under emulation (it dies with SIGILL: the emulated guest has no AVX).
# It also
#   1. fetches the upstream modules the subworkflow needs (pinned):
#      BCFTOOLS_NORM and HUGGINGFACE_DOWNLOAD,
#   2. stages the test data from the offline fixture, unless
#      VEPYR_NF_TESTDATA=published selects nf-core's published test-datasets,
#   3. runs the test files with dev/nf-test.config.
#
# Env: NF_TEST (nf-test binary, default `nf-test` on PATH),
# VEPYR_DOCKER_PLATFORM (default: linux/arm64 or linux/amd64 from `uname -m`),
# VEPYR_CONTAINER (image to test instead of the meta.yml one).
set -euo pipefail

module_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${module_root}"

nf_test="${NF_TEST:-nf-test}"
if ! command -v "${nf_test}" >/dev/null 2>&1; then
    echo "nf-test not found (${nf_test}); see 'Shared setup' in nf-core-module/README.md" >&2
    exit 1
fi

if [[ -z "${VEPYR_DOCKER_PLATFORM:-}" ]]; then
    case "$(uname -m)" in
        arm64 | aarch64) VEPYR_DOCKER_PLATFORM=linux/arm64 ;;
        x86_64 | amd64) VEPYR_DOCKER_PLATFORM=linux/amd64 ;;
        *)
            echo "unsupported host $(uname -m); set VEPYR_DOCKER_PLATFORM" >&2
            exit 1
            ;;
    esac
fi
export VEPYR_DOCKER_PLATFORM

# containers.docker.<platform>.name from meta.yml, as `nf-core modules
# containers create` writes it.
meta_docker_image() {
    awk -v platform="    $1:" '
        /^containers:/ { in_containers = 1; next }
        in_containers && /^[^ ]/ { exit }
        in_containers && /^  [a-z]/ { engine = $1; in_platform = 0; next }
        in_containers && engine == "docker:" && $0 == platform { in_platform = 1; next }
        in_platform && $1 == "name:" { print $2; exit }
    ' modules/nf-core/vepyr/annotate/meta.yml
}

if [[ -z "${VEPYR_CONTAINER:-}" ]]; then
    VEPYR_CONTAINER="$(meta_docker_image "${VEPYR_DOCKER_PLATFORM}")"
    if [[ -z "${VEPYR_CONTAINER}" ]]; then
        echo "no docker ${VEPYR_DOCKER_PLATFORM} image in meta.yml; run" \
            "'nf-core modules containers create vepyr/annotate'" >&2
        exit 1
    fi
fi
export VEPYR_CONTAINER
echo "platform ${VEPYR_DOCKER_PLATFORM}, container ${VEPYR_CONTAINER}"

module_files=(main.nf meta.yml environment.yml)
# fetch_module <component> <nf-core/modules commit>: vendor an upstream module
# the tests need (BCFTOOLS_NORM and HUGGINGFACE_DOWNLOAD). Fetch into a temporary directory and move it into place only
# when every file arrived: an interrupted curl can leave a partial file behind,
# and a module directory missing a file would otherwise be reused on every run.
fetch_module() {
    local component="$1" ref="$2" f missing=0
    local dir="modules/nf-core/${component}"
    # .fetched-ref records the commit the files came from, so a directory left
    # by another branch or an older pin is refetched rather than reused.
    [[ "$(cat "${dir}/.fetched-ref" 2>/dev/null)" == "${ref}" ]] || missing=1
    for f in "${module_files[@]}"; do
        [[ -s "${dir}/${f}" ]] || missing=1
    done
    if [[ "${missing}" -eq 0 ]]; then
        return 0
    fi
    # Global, not local: the EXIT trap runs after this function has returned
    # when curl fails under set -e or the run is interrupted.
    fetch_tmp="$(mktemp -d "${module_root}/.module.XXXXXX")"
    trap 'rm -rf "${fetch_tmp}"' EXIT
    for f in "${module_files[@]}"; do
        curl -fsSL --retry 3 -o "${fetch_tmp}/${f}" \
            "https://raw.githubusercontent.com/nf-core/modules/${ref}/modules/nf-core/${component}/${f}"
    done
    echo "${ref}" > "${fetch_tmp}/.fetched-ref"
    chmod 755 "${fetch_tmp}" # mktemp -d creates it 0700
    rm -rf "${dir}"
    mkdir -p "$(dirname "${dir}")"
    mv "${fetch_tmp}" "${dir}"
    trap - EXIT
}
# The nf-core/modules commit the module and subworkflow here were copied from.
fetch_module bcftools/norm 26158711fff073dc363a93d192962119b5dec21e
fetch_module huggingface/download 26158711fff073dc363a93d192962119b5dec21e

testdata="${module_root}/.testdata"
fixture="${module_root}/../tests/data/hg002_chr22"

# VEPYR_NF_TESTDATA=published: run the submission tests against nf-core's
# published test-datasets (what the committed snapshots were made from) and
# skip local staging. Anything else (or unset) stages .testdata/ as before.
if [[ "${VEPYR_NF_TESTDATA:-}" == "published" ]]; then
    unset VEPYR_NF_TESTDATA NXF_MODULES_TESTDATA_BASE
else
    shopt -s nullglob
    stage_inputs=(
        stage-testdata.sh
        stage_testdata.py
        "${fixture}/prepare.py"
        "${fixture}"/input_chr22.vcf.gz*
        "${fixture}"/chr22.fa.gz*
        "${fixture}"/cache/*/*
    )
    shopt -u nullglob
    if command -v sha256sum >/dev/null 2>&1; then
        stage_hash="$(cat "${stage_inputs[@]}" | sha256sum | cut -d' ' -f1)"
    else
        stage_hash="$(cat "${stage_inputs[@]}" | shasum -a 256 | cut -d' ' -f1)"
    fi
    stage_stamp="${testdata}/stage-inputs.sha256"
    if [[ "$(cat "${stage_stamp}" 2>/dev/null)" != "${stage_hash}" ]]; then
        ./stage-testdata.sh "${testdata}"
        echo "${stage_hash}" > "${stage_stamp}"
    fi
    export VEPYR_NF_TESTDATA="${testdata}/data/"
    # The tests unpack cache.tar.gz with extract() in their setup block, where
    # params are not available: they read this variable, as nf-core/modules'
    # tests/config/nf-test.config does.
    export NXF_MODULES_TESTDATA_BASE="${VEPYR_NF_TESTDATA}"
fi

# VEPYR_NF_TESTS: space-separated subset of test files (default: all four).
read -r -a nf_tests <<< "${VEPYR_NF_TESTS:-modules/nf-core/vepyr/annotate/tests/main.nf.test subworkflows/nf-core/vcf_annotate_vepyr/tests/main.nf.test dev/tests/hg002_chr22.nf.test dev/tests/hg002_chr22_normalize.nf.test}"

# dev/tests/hg002_chr22*.nf.test read the offline VEP parity fixture in place.
VEPYR_HG002_CHR22="${fixture}" \
    "${nf_test}" test "${nf_tests[@]}" --config dev/nf-test.config "$@"
