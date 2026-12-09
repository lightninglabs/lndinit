#!/usr/bin/env bash
# run.sh drives one lnd regression run against a cluster that runs
# lightning-operator with the Environment CRD. The regression workflow calls
# the phases as separate steps; by hand, `run.sh all` runs them in order:
#
#   cluster   write the CI kubeconfig from AWS credentials (CI only)
#   setup     create the Environment, wait for Ready, mint the sandbox token
#   scenario  apply the network manifest and wait until it is healthy
#   bench     throughput benchmark, repeated, median kept
#   soak      continuous load for SOAK_MINUTES with a snapshot every minute
#   lifecycle post-soak node restart & cooperative channel close checks
#   gate      judge the run, write result.json, exit 1 on a failure
#   teardown  delete the Environment (always run, also on failure)
#   summary   render result.json into the GitHub job summary
#   baseline  copy a result's performance numbers into baseline.json
#
# Inputs are environment variables; see README.md for the full list. State
# lives in WORKDIR so each phase can run in its own step or shell.

set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
source "$here/lib.sh"

phase=${1:-}
[[ -n "$phase" ]] || die "usage: run.sh <cluster|setup|scenario|bench|soak|lifecycle|gate|teardown|summary|all|baseline <result.json>>"

: "${IMAGE:=lightninglabs/lndinit}"
: "${KIND:=release}"
: "${HOME_NS:=lnd-regression}"
: "${RUNNER_SA:=lnd-regression-runner}"
# ClusterRoles the Environment binds to the runner inside the sandbox: the
# operator's own per-CRD admin roles for what the scenario creates (the
# operator can only bind roles it ships). The bitcoind Secret and the pod
# reads the runner also needs are bound outside the Environment; see README.md.
: "${ENVIRONMENT_ROLES:=lightning-operator-layer1-bitcoinnode-admin-role,lightning-operator-layer2-lndnode-admin-role,lightning-operator-layer2-clnnode-admin-role,lightning-operator-layer2-eclairnode-admin-role,lightning-operator-layer2-channel-admin-role,lightning-operator-layer2-channellifecyclepolicy-admin-role,lightning-operator-layer2-fundingtransaction-admin-role,lightning-operator-layer2-paymentgenerator-admin-role}"
: "${RUN_URL:=}"
: "${WORKDIR:=$PWD/.regression-run}"
: "${CI_KUBECONFIG:=${KUBECONFIG:-$HOME/.kube/config}}"
thresholds="$here/thresholds.json"
baseline="$here/baseline.json"
# Fully qualified resource names, so a same-named CRD from another operator
# on a shared cluster can never be picked up.
ENVIRONMENTS=environments.config.lightning.engineering
BITCOINNODES=bitcoinnodes.layer1.lightning.engineering
LNDNODES=lndnodes.layer2.lightning.engineering
CLNNODES=clnnodes.layer2.lightning.engineering
ECLAIRNODES=eclairnodes.layer2.lightning.engineering
CHANNELS=channels.layer2.lightning.engineering
CHANNELLIFECYCLEPOLICIES=channellifecyclepolicies.layer2.lightning.engineering
FUNDINGTXS=fundingtransactions.layer2.lightning.engineering
PAYMENTGENERATORS=paymentgenerators.layer2.lightning.engineering
mkdir -p "$WORKDIR/rendered" "$WORKDIR/metrics"
state="$WORKDIR/env.sh"
[[ -f "$state" ]] && source "$state"
SANDBOX_KUBECONFIG="$WORKDIR/sandbox.kubeconfig"

save_state() {
	{
		echo "RUN_NAME=${RUN_NAME}"
		echo "SANDBOX_NS=${SANDBOX_NS}"
		echo "IMAGE_TAG=${IMAGE_TAG}"
		echo "LND_VERSION=${LND_VERSION:-}"
		echo "KIND=${KIND}"
		echo "CI_KUBECONFIG=${CI_KUBECONFIG}"
	} > "$state"
}

threshold() { jq -r "$1" "$thresholds"; }

# lnd_nodes and continuous_generators list what the sandbox holds, so the
# phases follow the manifest rather than naming its objects.
lnd_nodes() { ks get "$LNDNODES" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null; }
continuous_generators() { ks get "$PAYMENTGENERATORS" -o json 2>/dev/null | jq -r '.items[] | select(.spec.mode == "continuous") | .metadata.name'; }

# ---------------------------------------------------------------- cluster
phase_cluster() {
	: "${EKS_CLUSTER_NAME:?}" "${AWS_REGION:?}"
	CI_KUBECONFIG="$WORKDIR/ci.kubeconfig"
	aws eks update-kubeconfig --name "$EKS_CLUSTER_NAME" \
		--region "$AWS_REGION" --kubeconfig "$CI_KUBECONFIG" >/dev/null
	chmod 600 "$CI_KUBECONFIG"
	echo "CI_KUBECONFIG=${CI_KUBECONFIG}" > "$state"
}

# ------------------------------------------------------------------ setup
phase_setup() {
	: "${IMAGE_TAG:?}"
	: "${RUN_NAME:=run-$(date -u +%Y%m%d%H%M%S)}"
	SANDBOX_NS="${HOME_NS}-${RUN_NAME}"
	(( ${#SANDBOX_NS} <= 63 )) || die "sandbox namespace name too long: $SANDBOX_NS"
	local roles
	roles=$(jq -cn --arg r "$ENVIRONMENT_ROLES" '$r | split(",")')
	export RUN_NAME SANDBOX_NS IMAGE_TAG KIND HOME_NS RUNNER_SA ROLES_JSON="$roles"
	render "$here/manifests/environment.yaml" > "$WORKDIR/rendered/environment.yaml"
	kc apply -f "$WORKDIR/rendered/environment.yaml"
	save_state

	env_phase() {
		local p
		p=$(kc get "$ENVIRONMENTS" "$RUN_NAME" -n "$HOME_NS" -o jsonpath='{.status.phase}' 2>/dev/null || true)
		if [[ "$p" == Failed ]]; then
			kc get "$ENVIRONMENTS" "$RUN_NAME" -n "$HOME_NS" -o jsonpath='{.status.conditions}' >&2
			die "Environment $RUN_NAME is Failed"
		fi
		[[ "$p" == Ready ]]
	}
	wait_for 300 "Environment $RUN_NAME to be Ready" env_phase
	log "sandbox namespace $SANDBOX_NS is ready"

	# Act inside the sandbox as the ServiceAccount the Environment bound, so
	# the CI identity itself never needs rights in a namespace that did not
	# exist a minute ago.
	local token server ca
	token=$(kc create token "$RUNNER_SA" -n "$HOME_NS" --duration=4h)
	[[ -n "${GITHUB_ACTIONS:-}" ]] && echo "::add-mask::${token}"
	server=$(kc config view --raw --minify -o jsonpath='{.clusters[0].cluster.server}')
	ca=$(kc config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}')
	umask 077
	cat > "$SANDBOX_KUBECONFIG" <<-KC
	apiVersion: v1
	kind: Config
	clusters:
	- name: sandbox
	  cluster:
	    server: ${server}
	    certificate-authority-data: ${ca}
	users:
	- name: ${RUNNER_SA}
	  user:
	    token: ${token}
	contexts:
	- name: sandbox
	  context:
	    cluster: sandbox
	    user: ${RUNNER_SA}
	    namespace: ${SANDBOX_NS}
	current-context: sandbox
	KC
	ks auth can-i create "$LNDNODES" >/dev/null ||
		die "runner ServiceAccount cannot create LNDNodes in $SANDBOX_NS; check the Environment's roles"
	# The Secret and pod permissions are bound by the cluster's RBAC tooling
	# as the sandbox namespace appears, a moment after the Environment is
	# Ready.
	secrets_ok() { ks auth can-i create secrets >/dev/null 2>&1; }
	wait_for 120 "the sandbox role to be bound (create secrets)" secrets_ok
}

# --------------------------------------------------------------- scenario
phase_scenario() {
	: "${SANDBOX_NS:?run setup first}"
	export BITCOIND_RPC_PASSWORD
	BITCOIND_RPC_PASSWORD=$(openssl rand -hex 16)
	export IMAGE IMAGE_TAG SANDBOX_NS
	render "$here/manifests/scenario.yaml" > "$WORKDIR/rendered/scenario.yaml"
	# The rendered file carries the RPC password; it is only kept locally.
	local t0
	t0=$(now_s)
	ks apply -f "$WORKDIR/rendered/scenario.yaml"
	local ready_timeout=$(( $(threshold .readyTimeoutMinutes) * 60 ))

	# Wait for whatever the manifest declared to converge: every bitcoin
	# node ready, every lnd node Running and synced, every channel Open,
	# every continuous generator Running, which means its first payment
	# settled. Names come from the sandbox, so the manifest can change
	# without this script changing.
	rm -f "$WORKDIR"/ready-*.json
	wait_all "$BITCOINNODES" '.status.ready == true' bitcoind ready
	wait_all "$LNDNODES" '.status.phase == "Running" and .status.syncedToChain == true' lndnode "Running and synced"
	wait_all "$CLNNODES" '.status.phase == "Running" and .status.syncedToChain == true' clnnode "Running and synced"
	wait_all "$ECLAIRNODES" '.status.phase == "Running" and .status.syncedToChain == true' eclairnode "Running and synced"
	wait_all "$CHANNELS" '.status.phase == "Open"' channel Open '(.metadata.labels["layer2.lightning.engineering/policy"] // "") == ""'
	wait_all "$PAYMENTGENERATORS" '.spec.mode != "continuous" or .status.phase == "Running"' generator Running

	jq -n \
		--arg applied_at "$(date -u -d "@$t0" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "$t0" +%Y-%m-%dT%H:%M:%SZ)" \
		--slurpfile btc "$WORKDIR/ready-bitcoind.json" \
		--slurpfile nodes "$WORKDIR/ready-lndnode.json" \
		--slurpfile channels "$WORKDIR/ready-channel.json" \
		--slurpfile generators "$WORKDIR/ready-generator.json" \
		'{applied_at: $applied_at,
		  bitcoind_ready_seconds: ([$btc[0][]] | max),
		  node_startup_seconds: $nodes[0],
		  channel_open_seconds: $channels[0],
		  first_payment_seconds: ([$generators[0][]] | max),
		  soak_running_at: now | todate}' > "$WORKDIR/timings.json"
	local cln_imgs eclair_imgs
	cln_imgs=$(ks get "$CLNNODES" -o json 2>/dev/null | jq -c '[.items[] | {key: .metadata.name, value: (.spec.image // .status.image // null)}] | from_entries' 2>/dev/null) || cln_imgs='{}'
	eclair_imgs=$(ks get "$ECLAIRNODES" -o json 2>/dev/null | jq -c '[.items[] | {key: .metadata.name, value: (.spec.image // .status.image // null)}] | from_entries' 2>/dev/null) || eclair_imgs='{}'
	[[ -n "$cln_imgs" ]] || cln_imgs='{}'
	[[ -n "$eclair_imgs" ]] || eclair_imgs='{}'
	jq -cn --argjson cln "$cln_imgs" --argjson eclair "$eclair_imgs" '$cln + $eclair' > "$WORKDIR/peer-images.json"
	log "scenario healthy: $(jq -c . "$WORKDIR/timings.json")"
}

# wait_all <resource> <jq condition> <label> <state> [jq filter] polls the
# sandbox until every matching object of the resource satisfies the condition,
# logging each one as it gets there and recording its seconds since apply by
# name in $WORKDIR/ready-<label>.json. Uses t0 and ready_timeout of the caller.
wait_all() {
	local resource=$1 cond=$2 label=$3 state_desc=$4 filter=${5:-true}
	local ready="$WORKDIR/ready-$label.json" deadline=$(( $(now_s) + ready_timeout ))
	echo '{}' > "$ready"
	while :; do
		local items elapsed n
		items=$(ks get "$resource" -o json 2>/dev/null | jq -c "[.items[] | select($filter) | {name: .metadata.name, ok: (($cond) // false)}]" 2>/dev/null) || items='[]'
		elapsed=$(( $(now_s) - t0 ))
		for n in $(jq -r --slurpfile seen "$ready" '.[] | select(.ok) | .name | select(in($seen[0]) | not)' <<<"$items"); do
			jq --arg n "$n" --argjson s "$elapsed" '.[$n] = $s' "$ready" > "$ready.tmp" && mv "$ready.tmp" "$ready"
			log "$label/$n $state_desc after ${elapsed}s"
		done
		[[ "$(jq 'all(.[]; .ok)' <<<"$items")" == true ]] && return 0
		if (( $(now_s) > deadline )); then
			die "timed out after ${ready_timeout}s waiting for every $label to be $state_desc; not there: $(jq -r '[.[] | select(.ok | not) | .name] | join(", ")' <<<"$items")"
		fi
		sleep 10
	done
}

# ------------------------------------------------------------------ bench
# snapshot_soak prints the counters of the continuous generators, the ones
# that carry the soak, as one JSON object with the counts summed; phase is
# Running only when all of them are. Prints null when nothing can be read,
# so a transient API error never aborts a phase; the gate treats null as
# "no reading".
snapshot_soak() {
	local out
	out=$(ks get "$PAYMENTGENERATORS" -o json 2>/dev/null | jq -c '
		[.items[] | select(.spec.mode == "continuous")] |
		if length == 0 then null else {
		  phase: (if all(.[]; .status.phase == "Running") then "Running" else ([.[] | .status.phase // "unknown"] | unique | join(",")) end),
		  total: ([.[] | .status.totalPayments // 0] | add),
		  succeeded: ([.[] | .status.succeededPayments // 0] | add),
		  failed: ([.[] | .status.failedPayments // 0] | add),
		  lastPaymentTime: ([.[] | .status.lastPaymentTime // empty] | max),
		  flapping: any(.[]; .status.flapping == true),
		  consecutiveFailures: ([.[] | .status.consecutiveFailures // 0] | max),
		  succeeding: all(.[]; .status.succeeding == true),
		  lastError: ([.[] | .status.lastError // empty] | last),
		  by_generator: (map({
		    key: .metadata.name,
		    value: {
		      nodeA: .spec.nodeA,
		      nodeB: .spec.nodeB,
		      phase: (.status.phase // "unknown"),
		      total: (.status.totalPayments // 0),
		      succeeded: (.status.succeededPayments // 0),
		      failed: (.status.failedPayments // 0),
		      flapping: (.status.flapping // false)
		    }
		  }) | from_entries)} end' 2>/dev/null) || true
	echo "${out:-null}"
}

phase_bench() {
	: "${SANDBOX_NS:?run setup first}"
	local warm=${WARMUP_MINUTES:-$(threshold .warmupMinutes)}
	local soak_at
	soak_at=$(iso_to_s "$(jq -r .soak_running_at "$WORKDIR/timings.json")")
	local until=$(( soak_at + warm * 60 ))
	if (( $(now_s) < until )); then
		log "warm-up: waiting $(( until - $(now_s) ))s"
		sleep $(( until - $(now_s) ))
	fi
	snapshot_soak > "$WORKDIR/soak-at-warmup-end.json"

	local payments concurrency reps timeout
	payments=$(threshold .bench.payments)
	concurrency=$(threshold .bench.concurrency)
	reps=$(threshold .bench.repetitions)
	timeout=$(( $(threshold .bench.timeoutMinutes) * 60 ))
	export SANDBOX_NS BENCH_PAYMENTS=$payments BENCH_CONCURRENCY=$concurrency
	: > "$WORKDIR/bench-runs.jsonl"
	for i in $(seq 1 "$reps"); do
		export BENCH_NAME="bench-$i"
		render "$here/manifests/bench.yaml" > "$WORKDIR/rendered/$BENCH_NAME.yaml"
		# The throughput clock is the runner container's own lifetime,
		# started to finished, read from its pod after it exits: a second
		# of connect overhead, but no scheduling or image pull, and no
		# dependence on when this poll happened to look. The polled
		# first-payment-to-done time is the fallback when the pod cannot
		# be read; the apply-to-done time is kept as well.
		local t0 t1 t_run=0 phase
		t0=$(now_s)
		ks apply -f "$WORKDIR/rendered/$BENCH_NAME.yaml" >/dev/null
		bench_done() {
			phase=$(jget "$PAYMENTGENERATORS/$BENCH_NAME" '{.status.phase}')
			if (( t_run == 0 )) && [[ "$phase" == Running || "$phase" == Completed || "$phase" == Failed ]]; then
				t_run=$(now_s)
			fi
			[[ "$phase" == Completed || "$phase" == Failed ]]
		}
		wait_for "$timeout" "$BENCH_NAME to finish" bench_done
		t1=$(now_s)
		(( t_run > 0 )) || t_run=$t0
		local status
		status=$(ks get "$PAYMENTGENERATORS/$BENCH_NAME" -o json 2>/dev/null | jq -c '.status' 2>/dev/null) || status=null
		local secs=$(( t1 - t_run )) clock=polled
		local run_secs
		run_secs=$(ks get pods -l "app=payment-runner,paymentgenerator=$BENCH_NAME" -o json 2>/dev/null | jq -r '
			[.items[].status.containerStatuses[]? | .state.terminated | select(. != null)] |
			if length == 0 then empty else
			  ((map(.finishedAt | fromdateiso8601) | max) - (map(.startedAt | fromdateiso8601) | min)) end' 2>/dev/null) || run_secs=""
		if [[ "$run_secs" =~ ^[0-9]+$ ]] && (( run_secs > 0 )); then
			secs=$run_secs; clock=runner
		fi
		# Wait for the delete: the sandbox quota counts generators, and a
		# bench still terminating would block the next apply.
		ks delete "$PAYMENTGENERATORS/$BENCH_NAME" --wait=true --timeout=120s >/dev/null ||
			log "WARNING: $BENCH_NAME is still terminating"
		jq -n --arg name "$BENCH_NAME" --arg phase "$phase" --argjson secs "$secs" \
			--arg clock "$clock" --argjson total_secs "$(( t1 - t0 ))" \
			--argjson payments "$payments" --argjson status "${status:-null}" \
			'{name: $name, phase: $phase, seconds: $secs, clock: $clock,
			  apply_to_done_seconds: $total_secs,
			  payments: $payments,
			  payments_per_second: (if $secs > 0 then ($payments / $secs) else null end),
			  status: $status}' >> "$WORKDIR/bench-runs.jsonl"
		log "$BENCH_NAME: $phase, ${secs}s by the $clock clock ($(( t1 - t0 ))s from apply)"
		[[ "$phase" == Completed ]] || log "WARNING: $BENCH_NAME ended $phase: $(jq -r .lastError <<<"$status")"
	done
	local med
	med=$(jq -r 'select(.phase == "Completed") | .payments_per_second' "$WORKDIR/bench-runs.jsonl" | median)
	jq -n --argjson runs "$(jq -s . "$WORKDIR/bench-runs.jsonl")" --argjson med "${med:-null}" \
		--argjson payments "$payments" --argjson concurrency "$concurrency" \
		'{payments: $payments, concurrency: $concurrency, runs: $runs,
		  completed: ($runs | map(select(.phase == "Completed")) | length),
		  throughput_pps_median: $med}' > "$WORKDIR/bench.json"
	log "benchmark: median $(jq -r .throughput_pps_median "$WORKDIR/bench.json") payments/s"
}

# ------------------------------------------------------------------- soak
# snapshot prints one JSON object with the state of the sandbox. Every read
# falls back to null on error so one API blip never ends the soak; the gate
# ignores null readings.
snapshot() {
	local pods=null nodes=null channels=null
	if can_i list pods; then
		pods=$(ks get pods -l app=lnd -o json 2>/dev/null | jq -c '[.items[] | {name: .metadata.name,
			node: .metadata.labels.node,
			restarts: ([.status.containerStatuses[]?.restartCount] | add // 0)}]' 2>/dev/null) || pods=null
	fi
	local lnd_n cln_n eclair_n
	lnd_n=$(ks get "$LNDNODES" -o json 2>/dev/null | jq -c '[.items[] | {name: .metadata.name, phase: .status.phase, synced: (.status.syncedToChain // false), channels: (.status.channels // 0)}]' 2>/dev/null) || lnd_n=""
	cln_n=$(ks get "$CLNNODES" -o json 2>/dev/null | jq -c '[.items[] | {name: .metadata.name, phase: .status.phase, synced: (.status.syncedToChain // false)}]' 2>/dev/null) || cln_n="[]"
	eclair_n=$(ks get "$ECLAIRNODES" -o json 2>/dev/null | jq -c '[.items[] | {name: .metadata.name, phase: .status.phase, synced: (.status.syncedToChain // false)}]' 2>/dev/null) || eclair_n="[]"
	if [[ -n "$lnd_n" ]]; then
		nodes=$(jq -cn --argjson a "$lnd_n" --argjson b "${cln_n:-[]}" --argjson c "${eclair_n:-[]}" '$a + $b + $c')
	fi
	channels=$(ks get "$CHANNELS" -o json 2>/dev/null | jq -c '[.items[] | select((.metadata.labels["layer2.lightning.engineering/policy"] // "") == "") | {name: .metadata.name, phase: .status.phase}]' 2>/dev/null) || channels=null
	jq -cn --arg ts "$(iso_now)" \
		--argjson nodes "${nodes:-null}" \
		--argjson channels "${channels:-null}" \
		--argjson soak "$(snapshot_soak)" \
		--argjson pods "${pods:-null}" \
		'{ts: $ts, nodes: $nodes, channels: $channels, soak: $soak, pods: $pods}'
}

phase_soak() {
	: "${SANDBOX_NS:?run setup first}"
	local minutes=${SOAK_MINUTES:-}
	[[ -n "$minutes" ]] || minutes=$(threshold .soakMinutes)
	local every
	every=$(threshold .snapshotSeconds)
	local t0=$(now_s) end=$(( $(now_s) + minutes * 60 ))
	log "soaking for ${minutes} minutes"
	: > "$WORKDIR/snapshots.jsonl"
	while :; do
		local s
		if s=$(snapshot) && [[ -n "$s" ]]; then
			echo "$s" >> "$WORKDIR/snapshots.jsonl"
			log "t+$(( ( $(now_s) - t0 ) / 60 ))m $(jq -c '{soak: {ok: .soak.succeeded, failed: .soak.failed, flapping: .soak.flapping}, synced: [(.nodes // [])[].synced], channels: [(.channels // [])[].phase]}' <<<"$s")"
		else
			log "WARNING: snapshot failed; will retry"
		fi
		(( $(now_s) >= end )) && break
		sleep "$every"
	done
	echo "$(iso_now)" > "$WORKDIR/soak-ended-at"

	# End-of-run metrics straight from the pods through the apiserver proxy
	# (no cluster network path needed): lnd's own exporter on 8989 and lndmon
	# on 8990. Skipped, not failed, when the role does not allow pods/proxy.
	local n
	if can_i list pods && can_i get pods/proxy; then
		for n in $(lnd_nodes); do
			local pod
			pod=$(ks get pods -l "app=lnd,node=$n" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null | awk '{print $1}')
			[[ -n "$pod" ]] || { log "WARNING: no lnd pod found for $n"; continue; }
			ks get --raw "/api/v1/namespaces/$SANDBOX_NS/pods/$pod:8989/proxy/metrics" > "$WORKDIR/metrics/$n-lnd.prom" 2>/dev/null ||
				log "WARNING: could not scrape lnd metrics from $pod"
			ks get --raw "/api/v1/namespaces/$SANDBOX_NS/pods/$pod:8990/proxy/metrics" > "$WORKDIR/metrics/$n-lndmon.prom" 2>/dev/null ||
				log "WARNING: could not scrape lndmon metrics from $pod"
		done
		# Each continuous generator's runner serves its own metrics on
		# 9090 (lightning-operator v0.2.1 runner and later): payment and
		# invoice latency as the client sees them. An older runner image
		# listens on nothing there, so a failed scrape only means the
		# gate falls back to lnd's gRPC histograms.
		for n in $(continuous_generators); do
			local rpod
			rpod=$(ks get pods -l "app=payment-runner,paymentgenerator=$n" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null | awk '{print $1}')
			if [[ -z "$rpod" ]]; then
				log "WARNING: no runner pod found for generator $n"
			elif ks get --raw "/api/v1/namespaces/$SANDBOX_NS/pods/$rpod:9090/proxy/metrics" > "$WORKDIR/metrics/$n-runner.prom" 2>/dev/null; then
				log "scraped runner metrics from $rpod"
			else
				rm -f "$WORKDIR/metrics/$n-runner.prom"
				log "no runner metrics from $rpod (runner image predates them?); latency comes from lnd's exporter"
			fi
		done
	else
		log "metrics scrape skipped: sandbox role lacks pods/proxy"
	fi
	if can_i list pods && can_i get pods/log; then
		for n in $(lnd_nodes); do
			local pod logs
			pod=$(ks get pods -l "app=lnd,node=$n" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null | awk '{print $1}')
			[[ -n "$pod" ]] || { log "WARNING: no lnd pod found for $n"; continue; }
			if logs=$(ks logs "$pod" --all-containers --timestamps --request-timeout=10m 2>/dev/null); then
				grep -c 'panic: ' <<<"$logs" > "$WORKDIR/metrics/$n-panics" || true
			else
				log "WARNING: could not read logs of $pod; panic scan skipped for $n"
			fi
		done
	else
		log "panic scan skipped: sandbox role lacks pods/log"
	fi
}

# -------------------------------------------------------------- lifecycle
# Post-soak lifecycle checks: run after soak snapshots and scrapes so intentional
# pod deletion and cooperative closes never taint soak metrics.
phase_lifecycle() {
	: "${SANDBOX_NS:?run setup first}"
	local restart_json='{"status":"skipped","node":"bob","seconds":null,"detail":"sandbox role lacks delete pods"}'
	if can_i list pods && can_i delete pods; then
		local node="bob" gen="soak-forward"
		local old_pod="" before_ok=0 t0 ok=true detail=""
		t0=$(now_s)
		find_old_pod() {
			old_pod=$(ks get pods -l "app=lnd,node=$node" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
			[[ -n "$old_pod" ]]
		}
		if ! try_wait_for 30 "lnd pod for $node" find_old_pod; then
			ok=false; detail="no lnd pod found for $node"
		fi
		if [[ "$ok" == true ]]; then
			log "lifecycle: deleting pod $old_pod ($node) to test restart and channel reactivation"
			ks delete pod "$old_pod" --wait=false >/dev/null || { ok=false; detail="failed to delete pod $old_pod"; }
		fi
		if [[ "$ok" == true ]]; then
			old_pod_gone() { ! ks get pod "$old_pod" >/dev/null 2>&1; }
			try_wait_for 300 "old pod $old_pod to terminate" old_pod_gone || { ok=false; detail="old pod $old_pod did not terminate"; }
		fi
		if [[ "$ok" == true ]]; then
			# Wait past one payment-runner status-patch interval (5s) after
			# the old pod is gone so any payments forwarded by the old bob
			# are already reflected before we record the post-delete baseline.
			sleep 10
			before_ok=$(jget "$PAYMENTGENERATORS/$gen" '{.status.succeededPayments}')
			before_ok=${before_ok:-0}
			log "lifecycle: old pod $old_pod gone; post-delete $gen baseline is $before_ok"
		fi
		if [[ "$ok" == true ]]; then
			new_pod_ready() {
				local np ready
				np=$(ks get pods -l "app=lnd,node=$node" -o jsonpath="{.items[?(@.metadata.name!=\"$old_pod\")].metadata.name}" 2>/dev/null | awk '{print $1}')
				[[ -n "$np" ]] || return 1
				ready=$(ks get pod "$np" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
				[[ "$ready" == True ]]
			}
			try_wait_for 300 "replacement pod for $node Ready" new_pod_ready || { ok=false; detail="replacement pod for $node did not become Ready"; }
		fi
		if [[ "$ok" == true ]]; then
			node_synced() {
				[[ "$(jget "$LNDNODES/$node" '{.status.phase}')" == Running && "$(jget "$LNDNODES/$node" '{.status.syncedToChain}')" == true ]]
			}
			try_wait_for 300 "$node Running and synced after restart" node_synced || { ok=false; detail="$node did not resync after restart"; }
		fi
		if [[ "$ok" == true ]]; then
			local ch
			for ch in alice-bob bob-alice bob-carol carol-bob; do
				ch_open() { [[ "$(jget "$CHANNELS/$ch" '{.status.phase}')" == Open ]]; }
				if ! try_wait_for 300 "channel/$ch Open after $node restart" ch_open; then
					ok=false; detail="channel/$ch did not return to Open after $node restart"; break
				fi
			done
		fi
		if [[ "$ok" == true ]]; then
			local target_ok=$(( before_ok + 10 ))
			resumed() {
				local cur
				cur=$(jget "$PAYMENTGENERATORS/$gen" '{.status.succeededPayments}')
				(( ${cur:-0} >= target_ok ))
			}
			try_wait_for 300 "$gen to settle 10+ payments after $node restart" resumed || { ok=false; detail="$gen did not resume payments after $node restart"; }
		fi
		local secs=$(( $(now_s) - t0 ))
		if [[ "$ok" == true ]]; then
			local after_ok
			after_ok=$(jget "$PAYMENTGENERATORS/$gen" '{.status.succeededPayments}')
			detail="restarted $node, channels reactivated, $gen resumed ($before_ok -> ${after_ok:-0})"
			log "lifecycle: pod restart passed in ${secs}s ($detail)"
			restart_json=$(jq -cn --arg node "$node" --argjson secs "$secs" --arg detail "$detail" \
				'{status: "pass", node: $node, seconds: $secs, detail: $detail}')
		else
			log "lifecycle: pod restart FAILED after ${secs}s: $detail"
			restart_json=$(jq -cn --arg node "$node" --argjson secs "$secs" --arg detail "$detail" \
				'{status: "fail", node: $node, seconds: $secs, detail: $detail}')
		fi
	else
		log "lifecycle: pod restart skipped (sandbox role lacks delete pods)"
	fi

	# Cooperative channel close under live soak load across LND-LND, CLN-LND and LND-Eclair.
	local close_channels=(carol-bob cln-alice alice-eclair)
	local close_results='{}' close_ok=true t_close ch
	t_close=$(now_s)
	log "lifecycle: requesting cooperative close for ${close_channels[*]}"
	for ch in "${close_channels[@]}"; do
		if ! ks patch "$CHANNELS/$ch" --type=merge -p '{"spec":{"desiredState":"Closed"}}' >/dev/null 2>&1; then
			close_ok=false
			close_results=$(jq -cn --argjson acc "$close_results" --arg ch "$ch" \
				'$acc + {($ch): {phase: "patch-failed", seconds: null, ok: false}}')
		fi
	done
	for ch in "${close_channels[@]}"; do
		[[ "$(jq -r --arg ch "$ch" '.[$ch].phase // ""' <<<"$close_results")" == "patch-failed" ]] && continue
		ch_terminal() {
			local p
			p=$(jget "$CHANNELS/$ch" '{.status.phase}')
			case "$p" in
				"Co-op Closed"|"Force Closed"|"Breach Closed"|"Closed"|"Failed"|"Abandoned"|"Funding Canceled") return 0 ;;
				*) return 1 ;;
			esac
		}
		try_wait_for 600 "channel/$ch to reach a terminal close phase" ch_terminal || true
		local final_phase secs ok_ch=false
		final_phase=$(jget "$CHANNELS/$ch" '{.status.phase}')
		if [[ "$final_phase" == "Co-op Closed" ]]; then
			ok_ch=true
		else
			close_ok=false
		fi
		secs=$(( $(now_s) - t_close ))
		log "lifecycle: channel/$ch -> ${final_phase:-unknown} in ${secs}s (ok=$ok_ch)"
		close_results=$(jq -cn --argjson acc "$close_results" --arg ch "$ch" \
			--arg phase "${final_phase:-unknown}" --argjson secs "$secs" --argjson ok "$ok_ch" \
			'$acc + {($ch): {phase: $phase, seconds: $secs, ok: $ok}}')
	done
	local close_status="pass"
	[[ "$close_ok" == true ]] || close_status="fail"

	# On-chain FundingTransaction batch across all 5 nodes (4 to alice, 2 bob, 2 carol, 1 cln, 1 eclair).
	local t_fund ft_ok=true ft_results='{}'
	t_fund=$(now_s)
	local ft_specs=(
		"onchain-alice-1:alice:250000"
		"onchain-alice-2:alice:300000"
		"onchain-alice-3:alice:350000"
		"onchain-alice-4:alice:400000"
		"onchain-bob-1:bob:200000"
		"onchain-bob-2:bob:250000"
		"onchain-carol-1:carol:200000"
		"onchain-carol-2:carol:250000"
		"onchain-cln-1:cln:200000"
		"onchain-eclair-1:eclair:200000"
	)
	log "lifecycle: creating ${#ft_specs[@]} on-chain FundingTransactions"
	local spec ft_name ft_recip ft_amt
	for spec in "${ft_specs[@]}"; do
		IFS=: read -r ft_name ft_recip ft_amt <<<"$spec"
		ks apply -f - >/dev/null <<EOF || { ft_ok=false; ft_results=$(jq -cn --argjson acc "$ft_results" --arg n "$ft_name" '$acc + {($n): {phase: "apply-failed", txid: null, ok: false}}'); }
apiVersion: layer2.lightning.engineering/v1alpha1
kind: FundingTransaction
metadata:
  name: ${ft_name}
  namespace: ${SANDBOX_NS}
spec:
  bitcoinNode: bitcoind
  recipient: ${ft_recip}
  amountSats: ${ft_amt}
EOF
	done
	for spec in "${ft_specs[@]}"; do
		IFS=: read -r ft_name ft_recip ft_amt <<<"$spec"
		[[ "$(jq -r --arg n "$ft_name" '.[$n].phase // ""' <<<"$ft_results")" == "apply-failed" ]] && continue
		ft_done() {
			local p
			p=$(jget "$FUNDINGTXS/$ft_name" '{.status.phase}')
			[[ "$p" == "Completed" || "$p" == "Failed" ]]
		}
		try_wait_for 180 "FundingTransaction/$ft_name Completed" ft_done || true
		local fp txid ok_ft=false
		fp=$(jget "$FUNDINGTXS/$ft_name" '{.status.phase}')
		txid=$(jget "$FUNDINGTXS/$ft_name" '{.status.txid}')
		if [[ "$fp" == "Completed" && -n "$txid" ]]; then
			ok_ft=true
		else
			ft_ok=false
		fi
		ft_results=$(jq -cn --argjson acc "$ft_results" --arg n "$ft_name" \
			--arg recipient "$ft_recip" --argjson amount "$ft_amt" \
			--arg phase "${fp:-unknown}" --arg txid "${txid:-}" --argjson ok "$ok_ft" \
			'$acc + {($n): {recipient: $recipient, amount_sats: $amount, phase: $phase, txid: (if $txid == "" then null else $txid end), ok: $ok}}')
	done
	local ft_secs=$(( $(now_s) - t_fund ))
	local ft_status="pass"
	[[ "$ft_ok" == true ]] || ft_status="fail"
	local ft_completed
	ft_completed=$(jq '[.[] | select(.ok)] | length' <<<"$ft_results")
	log "lifecycle: FundingTransactions $ft_status ($ft_completed/${#ft_specs[@]} completed in ${ft_secs}s)"

	# Verify ChannelLifecyclePolicy (cycle-carol-cln) completed >= 1 open/close cycle.
	local clp_name="cycle-carol-cln" clp_phase clp_state clp_cycles clp_status="pass"
	clp_done() {
		local c
		c=$(jget "$CHANNELLIFECYCLEPOLICIES/$clp_name" '{.status.totalCycles}')
		(( ${c:-0} >= 1 ))
	}
	try_wait_for 180 "ChannelLifecyclePolicy/$clp_name to complete >= 1 cycle" clp_done || true
	clp_phase=$(jget "$CHANNELLIFECYCLEPOLICIES/$clp_name" '{.status.phase}')
	clp_state=$(jget "$CHANNELLIFECYCLEPOLICIES/$clp_name" '{.status.state}')
	clp_cycles=$(jget "$CHANNELLIFECYCLEPOLICIES/$clp_name" '{.status.totalCycles}')
	clp_cycles=${clp_cycles:-0}
	if (( clp_cycles < 1 )) || [[ "$clp_phase" != "Active" ]]; then
		clp_status="fail"
	fi
	log "lifecycle: ChannelLifecyclePolicy/$clp_name -> phase=${clp_phase:-unknown} state=${clp_state:-unknown} totalCycles=$clp_cycles ($clp_status)"

	jq -n --argjson restart "$restart_json" --arg close_status "$close_status" --argjson channels "$close_results" \
		--arg ft_status "$ft_status" --argjson ft_secs "$ft_secs" --argjson ft_completed "$ft_completed" --argjson ft_total "${#ft_specs[@]}" --argjson fts "$ft_results" \
		--arg clp_status "$clp_status" --arg clp_phase "${clp_phase:-unknown}" --arg clp_state "${clp_state:-unknown}" --argjson clp_cycles "$clp_cycles" \
		'{pod_restart: $restart,
		  coop_close: {status: $close_status, channels: $channels},
		  funding_txs: {status: $ft_status, completed: $ft_completed, total: $ft_total, seconds: $ft_secs, transactions: $fts},
		  channel_cycling: {status: $clp_status, policy: "cycle-carol-cln", phase: $clp_phase, state: $clp_state, total_cycles: $clp_cycles}}' \
		> "$WORKDIR/lifecycle.json"
	log "lifecycle summary: $(jq -c . "$WORKDIR/lifecycle.json")"
}

# ------------------------------------------------------------------- gate
phase_gate() {
	: "${SANDBOX_NS:?run setup first}"
	local snaps="$WORKDIR/snapshots.jsonl"
	[[ -s "$snaps" ]] || die "no snapshots; run soak first"
	local f="$thresholds"
	local max_fail_pct min_payments stall_min sync_min max_restarts max_panics
	max_fail_pct=$(threshold .functional.maxPaymentFailurePct)
	min_payments=$(threshold .functional.minPaymentsForFailureRate)
	stall_min=$(threshold .functional.maxPaymentStallMinutes)
	sync_min=$(threshold .functional.maxChainSyncLossMinutes)
	max_restarts=$(threshold .functional.maxPodRestarts)
	max_panics=$(threshold .functional.maxPanics)
	local every
	every=$(threshold .snapshotSeconds)

	# Functional signals from the snapshots.
	# Readings can be null after an API blip, so take the last snapshot that
	# carries the soak counters, and fall back to the first reading when the
	# warm-up marker is missing.
	local first last warm
	# Read the whole file in jq and pick the first and last entry there.
	# The previous "jq | head -n1" let head close the pipe after one line,
	# jq then failed writing the rest, and under pipefail that ended the
	# gate before any result was written, on every run with more than a
	# few snapshots.
	first=$(jq -cs 'map(select(.soak != null)) | first // empty' "$snaps")
	last=$(jq -cs 'map(select(.soak != null)) | last // empty' "$snaps")
	[[ -n "$last" ]] || die "no snapshot carries soak counters"
	warm=$(cat "$WORKDIR/soak-at-warmup-end.json" 2>/dev/null || true)
	[[ -n "$warm" && "$warm" != null ]] || warm=$(jq -c .soak <<<"$first")
	local functional
	functional=$(jq -n --argjson warm "$warm" --argjson last "$last" --argjson every "$every" \
		--slurpfile snaps "$snaps" '
		($snaps | length) as $n |
		(($last.soak.total // 0) - ($warm.total // 0)) as $attempts |
		(($last.soak.failed // 0) - ($warm.failed // 0)) as $failed |
		{
		  payments_after_warmup: $attempts,
		  failed_after_warmup: $failed,
		  failure_pct: (if $attempts > 0 then ($failed * 100 / $attempts) else null end),
		  max_payment_stall_minutes: (
		    [$snaps[] | select(.soak != null and .soak.lastPaymentTime != null) |
		      ((.ts | fromdateiso8601) - (.soak.lastPaymentTime | fromdateiso8601)) / 60] | max // 0),
		  max_chain_sync_loss_minutes: (
		    # longest run of consecutive snapshots with any node unsynced or not Running
		    [$snaps[] | select(.nodes != null) | ([.nodes[] | (.synced | not) or (.phase != "Running")] | any)] |
		    reduce .[] as $bad ({cur: 0, max: 0};
		      if $bad then .cur += 1 | .max = ([.max, .cur] | max) else .cur = 0 end) |
		    .max * $every / 60),
		  bad_channel_phases: ([$snaps[] | (.channels // [])[] | select(.phase == "Force Closed" or .phase == "Breach Closed" or .phase == "Co-op Closed" or .phase == "Closed" or .phase == "Failed" or .phase == "Abandoned" or .phase == "Funding Canceled") | .phase] | unique),
		  inactive_channel_snapshots: ([$snaps[] | select([(.channels // [])[] | .phase == "Inactive"] | any)] | length),
		  pod_restarts: ([$snaps[] | select(.pods != null) | [.pods[].restarts] | max // 0] | max),
		  flapping_at_end: $last.soak.flapping,
		  soak_phase_at_end: $last.soak.phase,
		  snapshots: $n
		}')
	local panics=null
	if ls "$WORKDIR"/metrics/*-panics >/dev/null 2>&1; then
		panics=$(cat "$WORKDIR"/metrics/*-panics | awk '{s+=$1} END {print s+0}')
	fi

	# Performance signals: benchmark, timings, and the end-of-run scrapes.
	# Headline payment and invoice latency come from the lnd-only soak
	# runners' histograms when their image exports them (successful
	# payments, both directions summed), otherwise from lnd's gRPC
	# handling-time histograms, worst node. Interop pairs (CLN, Eclair) are
	# measured and gated separately per generator below. result.json records
	# the source, and the baseline comparison only judges latency against a
	# baseline from the same source.
	local lnd_gens
	lnd_gens=$(jq -r --slurpfile timings "$WORKDIR/timings.json" '
		($timings[0].node_startup_seconds // {}) as $lnds |
		(.soak.by_generator // {}) | to_entries[] |
		.value.nodeA as $a | .value.nodeB as $b |
		select(($a != null) and ($b != null) and
		       ($lnds | has($a)) and ($lnds | has($b))) |
		.key' <<<"$last")
	local lat_p50=null lat_p95=null inv_p95=null rss=null startup_lndmon=null
	local lat_source=lnd rm="$WORKDIR/runner-metrics.prom"
	# One file for the lnd-only runners; the quantile sums buckets across them.
	: > "$rm"
	local g
	for g in $lnd_gens; do
		[[ -s "$WORKDIR/metrics/$g-runner.prom" ]] && cat "$WORKDIR/metrics/$g-runner.prom" >> "$rm"
	done
	if [[ -s "$rm" ]] && grep -q '^lightning_payment_runner_payment_duration_seconds_bucket' "$rm"; then
		lat_source=runner
		lat_p50=$(prom_hist_quantile 0.5 "$rm" '^lightning_payment_runner_payment_duration_seconds_bucket[{][^}]*result="succeeded"')
		lat_p95=$(prom_hist_quantile 0.95 "$rm" '^lightning_payment_runner_payment_duration_seconds_bucket[{][^}]*result="succeeded"')
		inv_p95=$(prom_hist_quantile 0.95 "$rm" '^lightning_payment_runner_invoice_duration_seconds_bucket[{]')
	fi
	local m n
	for m in "$WORKDIR"/metrics/*-lnd.prom; do
		[[ -s "$m" ]] || continue
		n=$(basename "$m" -lnd.prom)
		local r
		r=$(prom_sum "$m" '^process_resident_memory_bytes ')
		rss=$(jq -n --argjson a "$rss" --argjson b "$r" '[$a, $b] | map(select(. != null)) | max')
		if [[ "$lat_source" == lnd ]]; then
			local p50 p95 ip95
			# lnd's handling-time histogram has no grpc_code label, so
			# failed calls are in it too; it is the fallback, not the
			# preferred source.
			p50=$(prom_hist_quantile 0.5 "$m" 'grpc_server_handling_seconds_bucket[{][^}]*grpc_method="SendPaymentV2"')
			p95=$(prom_hist_quantile 0.95 "$m" 'grpc_server_handling_seconds_bucket[{][^}]*grpc_method="SendPaymentV2"')
			ip95=$(prom_hist_quantile 0.95 "$m" 'grpc_server_handling_seconds_bucket[{][^}]*grpc_method="AddInvoice"')
			lat_p50=$(jq -n --argjson a "$lat_p50" --argjson b "$p50" '[$a, $b] | map(select(. != null)) | max')
			lat_p95=$(jq -n --argjson a "$lat_p95" --argjson b "$p95" '[$a, $b] | map(select(. != null)) | max')
			inv_p95=$(jq -n --argjson a "$inv_p95" --argjson b "$ip95" '[$a, $b] | map(select(. != null)) | max')
		fi
		local lm="$WORKDIR/metrics/$n-lndmon.prom"
		if [[ -s "$lm" ]]; then
			local u s
			u=$(prom_sum "$lm" '^lnd_time_to_unlock_millisecs')
			s=$(prom_sum "$lm" '^lnd_time_to_start_millisecs')
			startup_lndmon=$(jq -n --argjson a "$startup_lndmon" --argjson u "$u" --argjson s "$s" \
				'[$a, (if $u == null or $s == null then null else ($u + $s) / 1000 end)] | map(select(. != null)) | max')
		fi
	done
	# Per-generator runner metrics (LND-LND, LND-CLN, LND-Eclair, etc.) so
	# interop and forwarded payment pairs can be inspected and gated
	# independently.
	local peer_images
	peer_images=$(cat "$WORKDIR/peer-images.json" 2>/dev/null || echo '{}')
	local by_gen='{}'
	for g in $(jq -r '(.soak.by_generator // {}) | keys[]' <<<"$last"); do
		local gm="$WORKDIR/metrics/$g-runner.prom"
		local gp50=null gp95=null gab95=null gba95=null gip95=null
		if [[ -s "$gm" ]] && grep -q '^lightning_payment_runner_payment_duration_seconds_bucket' "$gm"; then
			gp50=$(prom_hist_quantile 0.5 "$gm" '^lightning_payment_runner_payment_duration_seconds_bucket[{][^}]*result="succeeded"')
			gp95=$(prom_hist_quantile 0.95 "$gm" '^lightning_payment_runner_payment_duration_seconds_bucket[{][^}]*result="succeeded"')
			gab95=$(prom_hist_quantile 0.95 "$gm" '^lightning_payment_runner_payment_duration_seconds_bucket[{][^}]*direction="a_to_b"[^}]*result="succeeded"')
			gba95=$(prom_hist_quantile 0.95 "$gm" '^lightning_payment_runner_payment_duration_seconds_bucket[{][^}]*direction="b_to_a"[^}]*result="succeeded"')
			gip95=$(prom_hist_quantile 0.95 "$gm" '^lightning_payment_runner_invoice_duration_seconds_bucket[{]')
		fi
		by_gen=$(jq -cn --argjson acc "$by_gen" --arg g "$g" \
			--argjson warm "$warm" --argjson last "$last" \
			--argjson p50 "$gp50" --argjson p95 "$gp95" \
			--argjson ab95 "$gab95" --argjson ba95 "$gba95" --argjson ip95 "$gip95" '
			($last.soak.by_generator[$g] // {}) as $l |
			($warm.by_generator[$g] // {}) as $w |
			(($l.total // 0) - ($w.total // 0)) as $att |
			(($l.succeeded // 0) - ($w.succeeded // 0)) as $ok |
			(($l.failed // 0) - ($w.failed // 0)) as $fail |
			$acc + {($g): {
			  nodeA: ($l.nodeA // null),
			  nodeB: ($l.nodeB // null),
			  phase: ($l.phase // null),
			  flapping: ($l.flapping // false),
			  payments_after_warmup: $att,
			  succeeded_after_warmup: $ok,
			  failed_after_warmup: $fail,
			  failure_pct: (if $att > 0 then ($fail * 100 / $att) else null end),
			  payment_latency_p50_seconds: $p50,
			  payment_latency_p95_seconds: $p95,
			  payment_latency_a_to_b_p95_seconds: $ab95,
			  payment_latency_b_to_a_p95_seconds: $ba95,
			  invoice_latency_p95_seconds: $ip95
			}}')
	done
	local performance
	performance=$(jq -n \
		--argjson bench "$(cat "$WORKDIR/bench.json" 2>/dev/null || echo null)" \
		--argjson timings "$(cat "$WORKDIR/timings.json")" \
		--argjson p50 "$lat_p50" --argjson p95 "$lat_p95" --argjson inv "$inv_p95" \
		--arg lat_source "$lat_source" \
		--argjson rss "$rss" --argjson startup_lndmon "$startup_lndmon" \
		--argjson peer_images "$peer_images" \
		--argjson by_gen "$by_gen" '{
		  throughput_pps: ($bench.throughput_pps_median // null),
		  bench_completed: ($bench.completed // 0),
		  payment_latency_p50_seconds: $p50,
		  payment_latency_p95_seconds: $p95,
		  invoice_latency_p95_seconds: $inv,
		  latency_source: $lat_source,
		  rss_bytes_max: $rss,
		  startup_seconds: ([$timings.node_startup_seconds[]] | max),
		  startup_seconds_lndmon: $startup_lndmon,
		  channel_open_seconds: ([$timings.channel_open_seconds[]] | max),
		  first_payment_seconds: $timings.first_payment_seconds,
		  peer_images: $peer_images,
		  by_generator: $by_gen
		}')

	# Compare against thresholds and the baseline.
	local base_json perf_limits
	base_json=$(jq -c . "$baseline") || die "$baseline is not valid JSON"
	perf_limits=$(jq -ce ".performance.${KIND}" "$f") ||
		die "no performance limits for KIND=${KIND} in thresholds.json"
	[[ "$perf_limits" != null ]] || die "no performance limits for KIND=${KIND} in thresholds.json"
	local result
	result=$(jq -n \
		--arg status pass \
		--arg image "${IMAGE}:${IMAGE_TAG}" --arg image_tag "$IMAGE_TAG" \
		--arg lnd_version "${LND_VERSION:-}" --arg kind "$KIND" --arg run_key "$RUN_NAME" \
		--arg sandbox "$SANDBOX_NS" --arg run_url "$RUN_URL" \
		--arg started "$(jq -r .applied_at "$WORKDIR/timings.json")" --arg finished "$(iso_now)" \
		--argjson functional "$functional" --argjson performance "$performance" \
		--argjson lifecycle "$(cat "$WORKDIR/lifecycle.json" 2>/dev/null || echo null)" \
		--argjson panics "$panics" \
		--argjson limits "$(jq -c '{functional, warmupMinutes, soakMinutes, bench}' "$f")" \
		--argjson perf_limits "$perf_limits" \
		--argjson baseline "$base_json" \
		--argjson max_fail_pct "$max_fail_pct" --argjson min_payments "$min_payments" \
		--argjson stall_min "$stall_min" --argjson sync_min "$sync_min" \
		--argjson max_restarts "$max_restarts" --argjson max_panics "$max_panics" '
		def breach($check; $value; $limit; $detail): {check: $check, value: $value, limit: $limit, detail: $detail};
		# Percent worse than baseline; positive is a regression either way.
		def regression($cur; $base; $lower_is_worse):
		  if $cur == null or $base == null or $base == 0 then null
		  elif $lower_is_worse then (($base - $cur) * 100 / $base)
		  else (($cur - $base) * 100 / $base) end;
		($functional + {panics: $panics}) as $fn |
		(
		  [
		    (if $fn.payments_after_warmup < 0
		       then breach("counter_reset"; $fn.payments_after_warmup; 0; "soak generator counters went backwards, its runner pod was replaced") else empty end),
		    (if $fn.failure_pct != null and $fn.payments_after_warmup >= $min_payments and $fn.failure_pct > $max_fail_pct
		       then breach("payment_failure_pct"; $fn.failure_pct; $max_fail_pct; "\($fn.failed_after_warmup) of \($fn.payments_after_warmup) payments after warm-up failed") else empty end),
		    (if $fn.max_payment_stall_minutes > $stall_min
		       then breach("payment_stall_minutes"; $fn.max_payment_stall_minutes; $stall_min; "soak generator settled nothing for longer than the limit") else empty end),
		    (if $fn.max_chain_sync_loss_minutes > $sync_min
		       then breach("chain_sync_loss_minutes"; $fn.max_chain_sync_loss_minutes; $sync_min; "a node was out of sync or not Running") else empty end),
		    (if ($fn.bad_channel_phases | length) > 0
		       then breach("channel_phase"; $fn.bad_channel_phases; []; "a channel left the Open phase") else empty end),
		    (if $fn.pod_restarts != null and $fn.pod_restarts > $max_restarts
		       then breach("pod_restarts"; $fn.pod_restarts; $max_restarts; "an lnd pod restarted during the soak") else empty end),
		    (if $fn.panics != null and $fn.panics > $max_panics
		       then breach("panics"; $fn.panics; $max_panics; "panic in lnd logs") else empty end),
		    (if $fn.soak_phase_at_end != "Running"
		       then breach("soak_phase"; $fn.soak_phase_at_end; "Running"; "soak generator was not Running at the end") else empty end),
		    (($performance.by_generator // {}) | to_entries[] |
		      select(.value.succeeded_after_warmup <= 0) |
		      breach("generator_no_success:\(.key)"; .value.succeeded_after_warmup; 1;
		        "generator \(.key) (\(.value.nodeA) <-> \(.value.nodeB)) had no successful payments after warm-up")),
		    (if $lifecycle != null and $lifecycle.pod_restart.status == "fail"
		       then breach("lifecycle:pod_restart"; "fail"; "pass"; ($lifecycle.pod_restart.detail // "lnd pod restart failed")) else empty end),
		    (if $lifecycle != null and $lifecycle.coop_close.status == "fail"
		       then breach("lifecycle:coop_close"; ($lifecycle.coop_close.channels | to_entries | map(select(.value.ok | not) | "\(.key)=\(.value.phase)") | join(", ")); "Co-op Closed"; "one or more channels failed cooperative close") else empty end),
		    (if $lifecycle != null and ($lifecycle.funding_txs // null) != null and $lifecycle.funding_txs.status == "fail"
		       then breach("lifecycle:funding_txs"; "\($lifecycle.funding_txs.completed)/\($lifecycle.funding_txs.total)"; $lifecycle.funding_txs.total; "one or more on-chain FundingTransactions failed") else empty end),
		    (if $lifecycle != null and ($lifecycle.channel_cycling // null) != null and $lifecycle.channel_cycling.status == "fail"
		       then breach("lifecycle:channel_cycling"; $lifecycle.channel_cycling.total_cycles; 1; "ChannelLifecyclePolicy did not complete at least 1 cycle") else empty end)
		  ]
		) as $functional_breaches |
		($baseline.performance // {}) as $base |
		# Latency measured by the runner and by the lnd exporter are close
		# but not the same thing; a baseline from the other source is
		# treated as absent, so the metric is recorded, not judged.
		((($base.latency_source // "lnd") == $performance.latency_source) or ($base | length) == 0) as $same_lat_source |
		# Interop pairs are only compared against a baseline recorded with the
		# same peer image(s), so upgrading CLN or Eclair does not fail a run.
		def peer_images_match($v; $cur_peers; $base_peers):
		  ([$v.nodeA, $v.nodeB] | map(. as $n | select($n != null and ($cur_peers | has($n))))) as $peers |
		  ($peers | length) > 0 and
		  all($peers[]; ($cur_peers[.] != null) and ($cur_peers[.] == ($base_peers[.] // null)));
		{
		  throughput_pps: {cur: $performance.throughput_pps, base: $base.throughput_pps, limit: $perf_limits.maxThroughputRegressionPct, lower_is_worse: true},
		  payment_latency_p95_seconds: {cur: $performance.payment_latency_p95_seconds, base: (if $same_lat_source then $base.payment_latency_p95_seconds else null end), limit: $perf_limits.maxLatencyP95RegressionPct, lower_is_worse: false},
		  invoice_latency_p95_seconds: {cur: $performance.invoice_latency_p95_seconds, base: (if $same_lat_source then $base.invoice_latency_p95_seconds else null end), limit: $perf_limits.maxInvoiceP95RegressionPct, lower_is_worse: false},
		  startup_seconds: {cur: $performance.startup_seconds, base: $base.startup_seconds, limit: $perf_limits.maxStartupRegressionPct, lower_is_worse: false},
		  rss_bytes_max: {cur: $performance.rss_bytes_max, base: $base.rss_bytes_max, limit: $perf_limits.maxRssRegressionPct, lower_is_worse: false}
		} as $cmp |
		(($performance.by_generator // {}) | to_entries | map(
		  .value.nodeA as $a | .value.nodeB as $b |
		  select(($a != null and (($performance.peer_images // {}) | has($a))) or
		         ($b != null and (($performance.peer_images // {}) | has($b)))) |
		  {
		    key: "payment_latency_p95_seconds:\(.key)",
		    value: {
		      cur: .value.payment_latency_p95_seconds,
		      base: (if $same_lat_source and peer_images_match(.value; ($performance.peer_images // {}); ($base.peer_images // {}))
		             then ($base.by_generator[.key].payment_latency_p95_seconds // null)
		             else null end),
		      limit: $perf_limits.maxLatencyP95RegressionPct,
		      lower_is_worse: false
		    }
		  }
		) | from_entries) as $interop_cmp |
		(($cmp + $interop_cmp) | to_entries | map(
		   .key as $k | .value as $v |
		   regression($v.cur; $v.base; $v.lower_is_worse) as $pct |
		   {key: $k, value: {current: $v.cur, baseline: $v.base, change_pct: $pct, limit_pct: $v.limit,
		     verdict: (if $v.cur == null then "missing" elif $v.base == null then "recorded" elif $pct > $v.limit then "regressed" else "ok" end)}}
		 ) | from_entries) as $perf_cmp |
		($perf_cmp | to_entries | map(select(.value.verdict == "regressed") |
		   breach("performance:\(.key)"; .value.current; .value.baseline; "\(.value.change_pct | . * 10 | round / 10)% worse than baseline, limit \(.value.limit_pct)%"))) as $perf_breaches |
		($perf_cmp | to_entries | map(select(.value.verdict == "missing") | {check: "performance:\(.key)", reason: "no measurement"})
		 + (if $fn.pod_restarts == null then [{check: "pod_restarts", reason: "sandbox role lacks pods"}] else [] end)
		 + (if $fn.panics == null then [{check: "panics", reason: "sandbox role lacks pods/log"}] else [] end)
		 + (if $lifecycle != null and $lifecycle.pod_restart.status == "skipped" then [{check: "lifecycle:pod_restart", reason: ($lifecycle.pod_restart.detail // "skipped")}] else [] end)) as $skipped |
		($functional_breaches + $perf_breaches) as $breached |
		{
		  status: (if ($breached | length) > 0 then "fail" else "pass" end),
		  image: $image, image_tag: $image_tag, lnd_version: $lnd_version, kind: $kind, run_key: $run_key,
		  sandbox_namespace: $sandbox, started_at: $started, finished_at: $finished,
		  thresholds: ($limits + {performance: $perf_limits}),
		  baseline: {image_tag: $baseline.image_tag, recorded_at: $baseline.recorded_at},
		  functional: $fn,
		  performance: $performance,
		  performance_vs_baseline: $perf_cmp,
		  lifecycle: $lifecycle,
		  breached: $breached,
		  skipped: $skipped,
		  links: {run: $run_url}
		}')
	echo "$result" > "$WORKDIR/result.json"
	jq . "$WORKDIR/result.json"
	[[ "$(jq -r .status "$WORKDIR/result.json")" == pass ]] || {
		log "GATE FAILED: $(jq -c '.breached' "$WORKDIR/result.json")"
		exit 1
	}
	log "gate passed"
}

# --------------------------------------------------------------- teardown
phase_teardown() {
	[[ -n "${RUN_NAME:-}" ]] || { log "nothing to tear down"; return 0; }
	[[ -f "$CI_KUBECONFIG" ]] || { log "no cluster kubeconfig, so no sandbox was created; nothing to tear down"; return 0; }
	if ! kc get "$ENVIRONMENTS" "$RUN_NAME" -n "$HOME_NS" >/dev/null 2>&1; then
		log "Environment $RUN_NAME already gone"
		return 0
	fi
	kc delete "$ENVIRONMENTS" "$RUN_NAME" -n "$HOME_NS" --wait=false
	gone() { ! kc get "$ENVIRONMENTS" "$RUN_NAME" -n "$HOME_NS" >/dev/null 2>&1; }
	# The finalizer holds the Environment until its namespace is deleted, so
	# its disappearance means the sandbox is gone too. Best effort: a sweeper
	# in the cluster deletes anything a lost runner leaves behind.
	if try_wait_for 600 "Environment $RUN_NAME to be deleted" gone; then
		log "sandbox deleted"
	else
		log "WARNING: Environment $RUN_NAME still terminating; the sweeper will finish it"
	fi
}

# ---------------------------------------------------------------- summary
phase_summary() {
	local out=${GITHUB_STEP_SUMMARY:-/dev/stdout}
	local r="$WORKDIR/result.json"
	if [[ ! -s "$r" ]]; then
		{
			echo "## lnd regression: no result"
			echo
			echo "The run ended before the gate produced a result; see the step logs."
			[[ -n "${IMAGE_TAG:-}" ]] && echo "Image: \`${IMAGE}:${IMAGE_TAG}\`"
		} >> "$out"
		return 0
	fi
	{
		echo "## lnd regression: $(jq -r .status "$r")"
		echo
		echo "| | |"
		echo "|---|---|"
		echo "| Image | \`$(jq -r .image "$r")\` |"
		echo "| Kind | $(jq -r .kind "$r") |"
		echo "| Sandbox | \`$(jq -r .sandbox_namespace "$r")\` |"
		echo "| Soak | $(jq -r .thresholds.soakMinutes "$r") min, warm-up $(jq -r .thresholds.warmupMinutes "$r") min |"
		echo "| Baseline | $(jq -r '.baseline.image_tag // "none"' "$r") |"
		echo "| Latency from | $(jq -r 'if .performance.latency_source == "runner" then "payment runner metrics" else "lnd exporter" end' "$r") |"
		echo
		if [[ "$(jq '.breached | length' "$r")" != 0 ]]; then
			echo "### Breached"
			echo
			echo "| Check | Value | Limit | Detail |"
			echo "|---|---|---|---|"
			jq -r '.breached[] | "| \(.check) | \(.value) | \(.limit) | \(.detail) |"' "$r"
			echo
		fi
		echo "### Functional"
		echo
		echo "| Check | Value | Limit |"
		echo "|---|---|---|"
		jq -r '.functional as $f | .thresholds.functional as $t |
			"| Payments after warm-up | \($f.payments_after_warmup) | at least \($t.minPaymentsForFailureRate) for the rate to count |",
			"| Failure rate | \(if $f.failure_pct == null then "n/a" else "\($f.failure_pct * 100 | round / 100)" end)% | \($t.maxPaymentFailurePct)% |",
			"| Longest payment stall | \($f.max_payment_stall_minutes * 10 | round / 10) min | \($t.maxPaymentStallMinutes) min |",
			"| Longest chain sync loss | \($f.max_chain_sync_loss_minutes) min | \($t.maxChainSyncLossMinutes) min |",
			"| Channel phases seen | \(if ($f.bad_channel_phases | length) == 0 then "Open only" else ($f.bad_channel_phases | join(", ")) end) | Open |",
			"| Snapshots with an Inactive channel | \($f.inactive_channel_snapshots) | informational |",
			"| lnd pod restarts | \($f.pod_restarts // "skipped") | \($t.maxPodRestarts) |",
			"| Panics in logs | \($f.panics // "skipped") | \($t.maxPanics) |"' "$r"
		echo
		echo "### Performance"
		echo
		echo "| Metric | This run | Baseline | Change | Limit | Verdict |"
		echo "|---|---|---|---|---|---|"
		jq -r '.performance_vs_baseline | to_entries[] |
			"| \(.key) | \(.value.current // "n/a") | \(.value.baseline // "n/a") | \(if .value.change_pct == null then "n/a" else "\(.value.change_pct * 10 | round / 10)%" end) | \(.value.limit_pct)% | \(.value.verdict) |"' "$r"
		echo
		if [[ "$(jq '(.performance.by_generator // {}) | length' "$r")" != 0 ]]; then
			echo "### Payments by generator"
			echo
			echo "| Generator | Pair | Payments | Failed | Failure % | Payment p50 (s) | Payment p95 (s) | A→B p95 (s) | B→A p95 (s) | Invoice p95 (s) |"
			echo "|---|---|---|---|---|---|---|---|---|---|"
			jq -r '.performance.by_generator | to_entries[] |
				"| \(.key) | \(.value.nodeA) ↔ \(.value.nodeB) | \(.value.payments_after_warmup) | \(.value.failed_after_warmup) | \(if .value.failure_pct == null then "n/a" else "\(.value.failure_pct * 100 | round / 100)%" end) | \(.value.payment_latency_p50_seconds // "n/a") | \(.value.payment_latency_p95_seconds // "n/a") | \(.value.payment_latency_a_to_b_p95_seconds // "n/a") | \(.value.payment_latency_b_to_a_p95_seconds // "n/a") | \(.value.invoice_latency_p95_seconds // "n/a") |"' "$r"
			echo
		fi
		if [[ "$(jq '.lifecycle != null' "$r")" == true ]]; then
			echo "### Lifecycle"
			echo
			echo "| Check | Status | Detail |"
			echo "|---|---|---|"
			jq -r '.lifecycle |
				"| Pod restart (\(.pod_restart.node)) | \(.pod_restart.status) | \(if .pod_restart.seconds != null then "\(.pod_restart.seconds)s — " else "" end)\(.pod_restart.detail) |",
				(.coop_close.channels | to_entries[] |
				"| Co-op close (`\(.key)`) | \(if .value.ok then "pass" else "fail" end) | \(.value.phase)\(if .value.seconds != null then " (\(.value.seconds)s)" else "" end) |"),
				(if .funding_txs != null then "| On-chain funding txs | \(.funding_txs.status) | \(.funding_txs.completed)/\(.funding_txs.total) completed (\(.funding_txs.seconds)s) |" else empty end),
				(if .channel_cycling != null then "| Channel cycling (`\(.channel_cycling.policy)`) | \(.channel_cycling.status) | \(.channel_cycling.total_cycles) cycles (phase=\(.channel_cycling.phase), state=\(.channel_cycling.state)) |" else empty end)' "$r"
			echo
		fi
		echo "<details><summary>result.json</summary>"
		echo
		echo '```json'
		jq . "$r"
		echo '```'
		echo "</details>"
	} >> "$out"
}

# --------------------------------------------------------------- baseline
phase_baseline() {
	local r=${2:?usage: run.sh baseline <result.json>}
	# Through a temporary file, so a bad result.json leaves the committed
	# baseline untouched.
	local tmp
	tmp=$(mktemp "$baseline.XXXXXX")
	jq '{_comment: input_filename | "Performance baseline recorded by run.sh baseline from a green run; review in a PR.",
	     image_tag: .image_tag, recorded_at: .finished_at,
	     performance: (.performance | {
	       throughput_pps,
	       payment_latency_p95_seconds,
	       invoice_latency_p95_seconds,
	       latency_source,
	       startup_seconds,
	       rss_bytes_max,
	       peer_images: (.peer_images // {}),
	       by_generator: ((.by_generator // {}) | with_entries(.value = {payment_latency_p95_seconds: .value.payment_latency_p95_seconds}))
	     })}' "$r" > "$tmp" ||
		{ rm -f "$tmp"; die "could not read $r"; }
	mv "$tmp" "$baseline"
	jq . "$baseline"
}

case "$phase" in
	cluster) phase_cluster ;;
	setup) phase_setup ;;
	scenario) phase_scenario ;;
	bench) phase_bench ;;
	soak) phase_soak ;;
	lifecycle) phase_lifecycle ;;
	gate) phase_gate ;;
	teardown) phase_teardown ;;
	summary) phase_summary ;;
	baseline) phase_baseline "$@" ;;
	all)
		trap 'phase_teardown' EXIT
		phase_setup
		phase_scenario
		phase_bench
		phase_soak
		phase_lifecycle
		phase_gate
		;;
	*) die "unknown phase: $phase" ;;
esac
