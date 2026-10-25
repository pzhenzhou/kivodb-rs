#!/bin/sh
# Compaction measurement (CP-D). Builds the release test binary once, copies it
# with its source identity, and runs every case from that copy, so that source
# edits during a run cannot mix code versions.
#
# Usage: scripts/cp-d-measure.sh <command> [output-dir]
#   matrix     7-workload layout matrix (default policy)
#   scale      random-upsert scale curve; CP_SIM_ROWS selects the sizes
#   fidelity   simulator against the real write path (controlled fixture)
#   sweep      one matrix per parameter variant (see VARIANTS below)
#   real       real-path measurement on the controlled fixture
#   s3         real-path measurement on SeaweedFS; needs KIVODB_E2E_S3_ADDR
#
# Each log starts with the source identity (revision and diff digest).
set -eu

command=${1:?command}
out=${2:-tmp/cp-d}
mkdir -p "$out"

identity() {
	revision=$(git rev-parse HEAD)
	diff=$({
		git diff HEAD -- src Cargo.toml Cargo.lock
		git ls-files --others --exclude-standard src | xargs -r cat
	} | shasum -a 256 | cut -c1-16)
	echo "SOURCE,revision=$revision,diff=$diff"
}

binary() {
	path=$(cargo test --release --locked --lib --no-run --message-format=json 2>/dev/null |
		python3 -c 'import json,sys
for line in sys.stdin:
    m = json.loads(line)
    if m.get("reason") == "compiler-artifact" and m.get("executable") and m["target"]["kind"] == ["lib"]:
        print(m["executable"])')
	copy="$out/kivodb-test-$(echo "$source" | shasum -a 256 | cut -c1-12)"
	cp "$path" "$copy"
	# The untracked new files are part of the source; keep them with the diff.
	git diff HEAD -- src Cargo.toml Cargo.lock >"$copy.diff"
	git ls-files --others --exclude-standard src | xargs -r shasum -a 256 >"$copy.untracked"
	echo "$copy"
}

run() {
	log=$1
	shift
	{
		echo "$source"
		echo "ENV,CP_SIM_CONFIG=${CP_SIM_CONFIG:-},CP_SIM_ROWS=${CP_SIM_ROWS:-},CP_MEASURE_WORKLOADS=${CP_MEASURE_WORKLOADS:-},CP_MEASURE_SCENARIOS=${CP_MEASURE_SCENARIOS:-}"
		/usr/bin/time -p "$@" 2>&1
	} >"$log" 2>&1
	grep -q 'test result: ok' "$log" || {
		echo "FAILED: $log" >&2
		return 1
	}
	echo "$log"
}

# name|CP_SIM_CONFIG. The default policy is the variant named default.
VARIANTS='default|
fan_in_2|fan_in = 2; quiet_fan_in = 2
fan_in_3|fan_in = 3
fan_in_6|fan_in = 6
fan_in_8|fan_in = 8
deleted_10|deleted_percent = 10
deleted_20|deleted_percent = 20
deleted_50|deleted_percent = 50
merge_base_3|merge_base = 3
merge_base_4|merge_base = 4
gain_min_positive|min_read_gain = 1e-300
gain_005|min_read_gain = 0.05
gain_01|min_read_gain = 0.1
gain_none|min_read_gain = -1e300
references_3|reference_ranges = 3
references_8|reference_ranges = 8
references_128|reference_ranges = 128
target_1024|target_rows = 1024
target_4096|target_rows = 4096
target_8192|target_rows = 8192
quiet_off|quiet_fan_in = 4
max_inputs_4|max_inputs = 4; merge_base = 2; fan_in = 4'

# The identity of the sources that the binary is built from. Do not edit
# sources between this line and the end of the build.
source=$(identity)
bin=$(binary)
case "$command" in
matrix)
	run "$out/matrix.log" "$bin" checkpoint::compaction::sim::matrix::compaction_matrix --exact --ignored --nocapture
	;;
scale)
	run "$out/scale.log" "$bin" checkpoint::compaction::sim::scale::compaction_simulation --exact --ignored --nocapture
	;;
fidelity)
	run "$out/fidelity.log" "$bin" write::compaction_layout_tests::analytics_compaction_layout_model_matches_write_path --exact --ignored --nocapture
	;;
sweep)
	mkdir -p "$out/sweep"
	echo "$VARIANTS" | while IFS='|' read -r name settings; do
		CP_SIM_CONFIG=$settings run "$out/sweep/$name.log" "$bin" checkpoint::compaction::sim::matrix::compaction_matrix --exact --ignored --nocapture
	done
	;;
real)
	run "$out/real.log" "$bin" write::analytics_checkpoint_tests::measure_tests::scenarios::compaction_measure_controlled --exact --ignored --nocapture --test-threads=1
	;;
s3)
	: "${KIVODB_E2E_S3_ADDR:?KIVODB_E2E_S3_ADDR}"
	run "$out/s3.log" "$bin" write::analytics_checkpoint_tests::measure_tests::scenarios::compaction_measure_s3 --exact --ignored --nocapture --test-threads=1
	;;
*)
	echo "unknown command: $command" >&2
	exit 2
	;;
esac
