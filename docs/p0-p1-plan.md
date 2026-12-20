# P0/P1 follow-up plan (2026-12-19 → 2026-12-24)

Status: **P0/P1 follow-up work complete 2026-12-20 ~09:25 UTC** (all P0-A/P0-B/
P0-C and P1-D/P1-E/P1-F/P1-G items have verified deliverables; cloud/ArgoCD is
static-only by design). Final verification/cleanup/tests are recorded below and
in the commit history; the only open external items are the narrated 90-second
recording, applying the cloud/GitOps package in a real account, OAuth 2.1, and
the user resuming the paused goal in the goal tool. 

## 2026-12-20 resume update

Completed today after restoring Docker/kind/Compose/host services (C: ~32 GB free):

- **Storm (P0-B)**: full live run succeeded — 6 alerts → 3 correlated incidents
  (overall −50%), storm A 3→1 (−66.7%), pairwise precision/recall 1.0, agent
  root cause correct with `rollback_deployment`; first attempt failed with
  gateway 503 because dedicated topics were not created (broker auto-create off)
  → fixed `scripts/storm_eval.py` to create topics; failed attempt kept as
  `storm-20261220T084938Z.*`. Evidence `storm-20261220T085316Z.*`; task-9 complete.
- **Security re-baseline (P1-F)**: shared API restarted on prompt `2026-12-19.2`;
  host consumer (`agent-host-20261220`) current prompt; kind agent-consumer
  scaled to 0; redteam/posture/report → **38/38**, 0 failed (PI-1 API+live 19.2;
  PI-2 API 19.2, live action row still 19.1 — documented). Posture after MCP
  auth shows unauthenticated `list_tools` → 401. 7 commits/pushes earlier plus
  storm/security/MCP/RAG/docs commits today.
- **MCP hardening (P1-G) complete**: shared `:18065` auth-on + agent API `:18066`
  on same token; 16/16 auth checks; 20 resources + 2 prompts; traceparent
  through MCP→gRPC (15-span MCP trace; 61-span `/diagnose`); official `mcp`
  1.30.0 + langchain adapter; 68 new tests / 204 passed + 45 skipped; ruff clean.
  `docs/mcp-hardening.md`; shared API/host consumer verified; OAuth 2.1/TLS/
  per-tool policy remain future.
- **Prompt-19.2 smoke (review A1)**: `eval.p2_smoke` ran 16 live scenarios ×
  1 round × RAG-on/agg-on on 2026-12-20 09:47–10:12Z: 16/16 diagnosed, 100% root
  cause, 100% evidence/citation, tool-exact 75% (12/16), mean tool recall 92.7%,
  106 LLM calls, 0 errors; 4/16 structured remediation actions. E2 (prompt
  `2026-12-19.1`) is unchanged and remains the official 192-task result. See
  [eval-results-p2.md](eval-results-p2.md).
- **Review A2/A3/A4 fixes**: stale RAG numbers (214/121/n=12) corrected in
  README/architecture/resume; "no commit" wording corrected in cloud/security/
  mcp/logs/grafana/tier3; P0-A real-machine evidence committed under
  `eval/results/remediation-2026-12-19/` + UI screenshot; storm first-failed run
  documented in `correlation.md`; `scripts/check_doc_numbers.py` + `make docs-check`
  + CI step added.
- **RAG**: `docs/architecture.md` P0/P1 edits pushed corpus to 291; stale
  detector flagged it; reindexed at 09:11Z to **291 chunks/22 sources live**
  (backup `chroma-287chunks-20261220T091124Z`, auth-aware probe passed);
  a later architecture edit changed the digest, so Qdrant and Chroma were both
  rebuilt at 10:13–10:14Z to **291 chunks with the same digest `392eb7cd…`**
  (live=corpus=291, stale=false); measured snapshot remains 217.
- **Docs**: README/roadmap/architecture/resume/demo updated for P0/P1 and MCP;
  `docs/security.md` updated for 38/38 + MCP auth; `docs/rag.md` 291 note;
  `docs/mcp-hardening.md` stale note resolved.
- **Cloud follow-up (task-15) complete & committed**: ESO/KEDA/KPS charts rendered
  with our values + kubeconform clean; multi-platform lock; executor-real prod
  wiring + `faults` namespace; `docs/cloud.md` updated. Still static only; no
  ArgoCD sync, no `faults` workloads; follow-ups listed in `docs/cloud.md §9`.
- **Final checks**: `go vet/test/build ./...` green (caches `I:\edap-go-cache`),
  Python **204 passed / 45 skipped**, `ruff check python` clean; 7 dashboard
  ConfigMaps in sync; RAG live 291 stale=false; MCP auth-on + API `/healthz`
  agent_ready=true; security 38/38; storm 6→3/3→1 with agent correct.
- **Final state**: kind + Compose + Loki/Tempo/Qdrant up; MCP :18065 auth-on;
  agent API :18066 current prompt; host consumer group `agent-host-20261220`
  (prompt 19.2) running; kind agent-consumer scaled 0; isolated executors
  :18071/:18072 stopped; demo/drill Deployments + pending-cpu deleted; `faults`
  empty; C: ~32 GB free.
- **Remaining**: narrated 90-second recording (manual); user action to resume the
  paused goal in the goal tool (`/goal resume`); optional follow-ups (ArgoCD dry
  sync, OAuth 2.1, live real-mode executor in kind, full 192-task re-eval /
  RAG-off+agg-off arms on prompt 19.2; 33.4 GB free on C: at 10:14Z).

## Pause snapshot (2026-12-19) — historical

This is the execution plan for the gaps identified in the post-completion review,
not a replacement for the verified Tier 1–3 baseline. Each workstream must keep
the existing 192-task E2 results and verified flows intact, commit only after
real verification, and label static-only or synthetic components honestly.

## Pause snapshot (2026-12-19 14:55 UTC)

### Environment / housekeeping

- C: was at 1.47 GB free. **Cleaned NVIDIA DXCache/GLCache + temp files:
  11.91 GB freed; C: now ~32.6 GB free.** Docker data is already on I:
  (`I:\DockerData\wsl\DockerDesktopWSL\disk\docker_data.vhdx`, ~104 GB); do not
  move it. Remaining big C: items: pagefile 23 GB, NetEase CloudMusic ~22 GB,
  hiberfil 13 GB, Code/Tencent/other AppData.
- Live services left running: kind `aiops` (monitoring + edap + KEDA), Compose
  (Kafka/Redis/Postgres/Qdrant/gateway/aggregator/executor/Tempo/kafka-exporter/
  Loki/Promtail), host tool-service :50051, MCP :18065 (217-chunk index, 12
  threads, 8 tools incl. `validate_runbook_citations`/`rag_index_status`),
  agent API :18066, isolated real executor :18071 (group `executor-real`, topic
  `actions_real`, DB `edap_remediation`, policy on, no auth), auth-test executor
  :18072, alert sink :19096, Prometheus :19090, Grafana :13000.
- Real agent→executor closed loop **verified today**: memory's LLM-emitted
  action `72da934c-1ee0-51f7-b36a-d80912ac99bb` (incident
  `8a6a66db-6564-550b-9565-b10c63dc96f0`, `patch_resources` faults/pending-cpu
  cpu 100→2) approved by root at 14:31:44Z; state `executed`,
  `verification.verified=true` (generation 2/2, replicas 1/1, pod
  `pending-cpu-9fc64f5c5-r9gp5` Running+Ready; verification 521 ms). pending-cpu
  is left Running. Evidence: `eval/results/memory-pending-cpu/`,
  `logs/remediation/real-agent-*`.
- Security/robustness evidence on disk: injection 3/3, unauthorized 5/5,
  robustness 14/14, memory + executor-auth + posture suites; `docs/security.md`
  written. SLO/logs: `docs/slo.md`, `docs/logs.md`, `eval/results/slo-*`
  (paging route applied, evidence recorded). RAG: `docs/ragas.md` updated,
  `docs/rag.md` pending final write, MCP 217 verified.
- **Committed/pushed before pause** (`origin/main = 466cbf1`, working tree clean):
  `086cb41` observability (SLO/Loki/paging) + security; `ea3566d` real executor
  backend/OPA/UI/verification; `880c829` structured actions + incident memory/
  correlator; `22d2f5f` RAG productionization + security 38/38 update +
  correlation schema + this pause plan; `466cbf1` cloud IaC/GitOps/release +
  production security baseline. All six Wave 1 teammates have reported; no
  uncommitted Wave 1 code/evidence remains. Tomorrow: README/roadmap/resume/
  demo updates, storm full run, shared API prompt re-baseline, MCP hardening.
- **Reports received**: executor-real COMPLETE (verified real-agent pending-cpu
  chain, OPA 3 denials, scale/rollback, UI/auth/notify, RBAC, 109 executor tests,
  go vet/build green; pending-cpu left Running); memory PARTIAL (real-agent
  structured action verified; memory seed/feedback/A-B done — n=4 both arms
  4/4 root cause, no accuracy/latency lift; correlator + 13 tests; real-Kafka
  replay 5→3 with pending-cpu 3→1, precision/recall 1.0; **full live storm eval
  NOT RUN**); ragprod COMPLETE (287 live index, measured 217 snapshot, dense
  default, cache/threads 12, validation/trace, RAGAS n=24; offline tests 136
  passed/44 skipped, live RAG 40 passed, ruff clean); security COMPLETE
  (38/38 cases: injection 3/3, unauthorized 5/5, poisoned memory 2/2,
  robustness 14/14, executor auth 9/9 + 5/5; 3 gaps); sloobs COMPLETE
  (66 recording + 12 burn rules health=ok, 6 SLOs, board 78/78 queries, live
  SLO/platform/Kafka pages, Loki logs verified, fault chain intact).
- **Prompt drift**: shared API :18066/consumer were started 12:46Z on prompt
  `2026-12-19.1`; working tree is `2026-12-19.2`. Restart shared API/consumer
  tomorrow and re-run `scripts/security/run_security_eval.ps1` (or at least
  red-team/unauthorized) to re-baseline.
- **Go caches**: `logs/gomodcache` polluted `go ./...`; root moved caches to
  `logs/.gomodcache*`; executor-real uses `I:\edap-go-cache`. For tests use
  `GOPROXY=https://goproxy.cn,https://proxy.golang.org,direct`,
  `GOMODCACHE=I:\edap-go-cache\gomodcache` (or the `.gomodcache` under logs) and
  `GOCACHE` on I:; `go build ./...` passed at 14:58Z.
- **Cloud (complete, committed `466cbf1`, static-validated only)**: Terraform
  v1.17.3 fmt/validate OK; helm lint/template default+prod OK; kubeconform strict
  1.34.0: prod chart 42/42, prod overlay 44/44, staging 40/40; kustomize builds
  dev/staging/prod OK; actionlint clean. NOT RUN: terraform plan/apply (no AWS
  creds), ArgoCD install/sync, third-party ESO/KEDA/kube-prometheus charts
  templated with our values, release.yml on GitHub, any cloud resource. Follow-ups
  in `docs/cloud.md §9`: commit `.terraform.lock.hcl`, add executor-real keys to
  values-prod, render third-party charts, optional ArgoCD-in-kind dry sync,
  ingress/ALB, autoscaler/backup CronJob.

### Workstream status at pause

| ID | State at pause | Resume action |
|---|---|---|
| P0-A real executor | Real K8s backend + OPA + approval UI/notify + verification/metrics implemented; real-agent pending chain verified; script pending/deny/scale/rollback verified; UI/auth/notify evidence present; executor-real final report + `docs/remediation.md` may still be landing | Pull final report; review Go diff; `go test ./...`; verify docs; commit executor backend + schema; push |
| P0-B memory/correlation | Structured remediation live-verified; case memory seed/feedback + A/B (n=4, memory on/off: root cause 4/4 both; cache/feedback evidence in `eval/results/memory-*`) done; correlator + tests written; **storm N→1 evidence not yet produced**; `docs/memory.md`/`docs/correlation.md` pending | Finish storm N→1 run + docs (or record exact partial), review prompt/schema; commit memory/correlator + pending evidence; push |
| P0/P1-C RAG | Live Chroma 217 chunks/19 sources; Qdrant 217; hybrid RRF ties dense (keep dense; `RAG_HYBRID=true` opt-in); cache benchmark; citation validator + gate + retrieval trace; RAGAS n=24 (faithfulness n=21/23, recall 0.833 vs n=12 0.917; explanation in `docs/ragas.md`); `docs/rag.md` finishing | Finish docs/rag.md + tests; commit RAG changes/evidence; push |
| P1-D cloud | Terraform files under `infra/terraform/aws/`; prod Helm `values-prod` + `pdb/networkpolicy/externalsecret`; release workflow; validation/docs in progress (no cloud resources created) | Pull report; check terraform fmt/validate + helm/kubeconform results; review static-only labels; commit; push |
| P1-E observability | SLO rules loaded/board live; Loki + Promtail up, logs query verified; paging route applied + sink receipt; `docs/slo.md`/`docs/logs.md` written | Pull report; verify Alertmanager route still preserves *Fault→gateway; commit alerts/board/Loki/compose/route/docs; push |
| P1-F security | Injection 3/3, unauthorized 5/5, robustness 14/14, memory + executor auth + posture evidence; `docs/security.md` written | Pull report; review `faults/security`/eval/security scripts; commit; push |
| P1-G MCP hardening | Not started; ragprod added `validate_runbook_citations` + `rag_index_status` (adjacent) | Next session: MCP bearer auth + resources/prompts + trace-through-MCP feasibility + client compatibility smoke; docs/mcp-hardening.md |
| Demo video | 90-second script tested; narration/screen recording still pending | After P0/P1 docs/commits: record with Win+G + Doubao narration; prepare shot list |

### Resume checklist (in order)

1. Collect final reports from the six Wave 1 teammates; inspect `git status` and
   docs/evidence; stop any leftover test processes.
2. Run `go vet ./...`, `go test ./...`, `go build ./...`; Python `pytest python/tests -q`
   (+ integration flags where relevant), `ruff check python`; `deploy/grafana/build_dashboards.py --check`;
   `helm template` default + prod; terraform validate/cloud checks as recorded.
3. Review and commit each verified stream separately (executor/schema; memory+correlation;
   RAG; SLO/Loki/paging; security; cloud), then push via the working proxy:
   `git -c http.proxy=http://127.0.0.1:21882 -c https.proxy=http://127.0.0.1:21882 push`.
4. Finish the **one missing P0-B acceptance item**: run
   `.venv\Scripts\python scripts\storm_eval.py` (real pending/crashloop storm:
   expect 6→3 correlated, storm A 3→1, precision/recall 1.0, agent diagnosis with
   `correlation.member_count=3`), review `eval/results/storm-*`, update
   `docs/memory.md`/`docs/correlation.md` and mark task-9 complete. (Real-Kafka
   replay 5→3 already verified; full live storm NOT RUN.)
5. Restart shared agent API :18066 + consumer on prompt `2026-12-19.2`, re-run
   `scripts/security/run_security_eval.ps1` (or redteam/unauthorized) to
   re-baseline; update `docs/security.md`; pending red-team actions/incidents
   (2) can be rejected/cleaned.
6. Cloud follow-ups (optional/stretch, static-only): render ESO/KEDA/
   kube-prometheus-stack charts with our values; regenerate multi-platform
   `.terraform.lock.hcl`; add executor-real keys to values-prod; optional
   ArgoCD-in-kind dry sync. No AWS resources.
7. Update README/roadmap/architecture/resume/demo for the P0/P1 additions
   (real execution, memory/correlation, RAG productionization, cloud, SLO/Loki/
   paging, security, MCP); record 90s demo; final clean-tree + origin/main check;
   mark goal complete only when all promised P0/P1 items are verified or honestly
   listed as gaps.
8. P1-G MCP hardening: MCP bearer/OAuth design + auth, resources/prompts,
   trace-through-MCP feasibility, client compatibility smoke; docs/mcp-hardening.md.
   Then final cleanup (isolated executors :18071/:18072, notify sink :19096,
   drill deployments except pending-cpu; keep core stack) and 12/24 freeze.

## Ground rules

- Default executor stays **simulated**; real Kubernetes writes are opt-in
  (`EXECUTOR_BACKEND=kubernetes`) and policy-gated. No unattended write demo.
- Cloud work is **cloud-ready IaC/GitOps/release**, statically validated; no
  paid cloud/credentials in this cycle, no claim of live cloud deployment.
- New eval/E2 evidence is additive: do not rewrite `eval/results/agent_runs.jsonl`
  or the 16-scenario / 192-task artifacts. New storm/memory/security evals are
  separate files.
- Every increment: tests/live evidence → commit → push. Keep secrets in
  gitignored `.env`; never print them.
- Post-12/24 scope: only the narrow P0 extensions already started; no broad new
  infrastructure.

## Workstreams

| ID | Workstream | Owner | Acceptance (minimum) | Status |
|---|---|---|---|---|
| P0-A | **Real Kubernetes execution closed loop**: scale/patch-resources/rollback Deployment; OPA policy (allow/deny); approval UI + webhook notify; post-action verification; MTTR/rollback/verification metrics; RBAC; real pending-cpu patch + rollback/scale drills | `executor-real` + root + memory (agent fields) | Real pending-cpu 100-core Deployment patched to schedulable and verified Running; OPA deny example returns 403 + audit without mutation; scale + rollback verified on test Deployment; UI/auth/notify tested; existing executor tests green; default simulated | in progress |
| P0-B | **Incident memory + feedback + multi-alert correlation**: structured remediation fields in the agent; case store + similar-case retrieval; feedback write from approval/execution outcome; correlator grouping by workload/window; storm N→1 evidence + agent diagnosis; small memory A/B | `memory` | Pending-cpu style action includes `patch_resources`; similar cases injected in a live diagnosis; feedback persists; storm 3 alerts → 1 correlated incident (and ungrouped baseline); tests/docs; no E2 changes | in progress |
| P0/P1-C | **RAG productionization**: live Chroma 214-chunk index; hybrid BM25+dense + eval; embedding cache benchmark; citation verifier + low-confidence gate; raw retrieval trace; RAGAS n=24 | `ragprod` | Live MCP serves current corpus; hybrid vs dense hit/MRR/latency table; cache cold/warm numbers; citation tests + gate behavior; retrieval trace file; real RAGAS n=24 | in progress |
| P1-D | **Cloud-ready AWS path**: Terraform (VPC/EKS/MSK/RDS/ElastiCache/ECR/IAM/Secrets); ArgoCD app-of-apps + overlays; values-prod + PDB/NetworkPolicy/ExternalSecret; release workflow (GHCR/SBOM/scan/sign); docs | `cloud` | `terraform fmt/validate` (no plan/apply without creds), helm template with values-prod, kubeconform/kustomize/actionlint where available; clearly labeled static-validated; no cloud resources created | in progress |
| P1-E | **Observability**: SLO/error-budget rules + board; Loki + Promtail logs + datasource; local paging sink + Alertmanager route for Platform*/Kafka*/SLO (fault chain preserved) | `sloobs` | Rules health=ok; SLO board live; Loki queries return real gateway/aggregator/executor logs; one platform/Kafka/SLO alert routed to sink (or route diff tested honestly); docs/runbooks | in progress |
| P1-F | **Security + robustness evaluation**: prompt-injection/tool-abuse red team; unauthorized/approval checks; executor API auth; LLM timeout/429/tool outage fault injection; broker/Redis/Postgres resilience checks; dependency/image scan notes | Wave 2 (root + teammate) | Red-team suite with real agent runs and expected refusals; token auth tests on executor; failure-injection evidence; no destructive changes; docs/security.md | planned |
| P1-G | **MCP hardening + tool expansion**: MCP auth token/OAuth design; resources/prompts (runbooks/incident templates); trace context through MCP→gRPC; trace/topology/log tools where feasible; client compatibility smoke | Wave 2 | Auth enforced + tested; at least resources or trace propagation live; new tool(s) tested; docs/mcp-hardening.md | planned |

## Order and timebox

1. Wave 1 (now): P0-A, P0-B, P0-C, P1-D, P1-E in parallel; root defines the
   action contract, integrates, runs the real closed-loop demo, reviews diffs,
   and commits each verified stream.
2. Wave 2 (after P0-A/B/C land): P1-F security/robustness and P1-G MCP hardening,
   then README/roadmap/resume/demo updates and the 90-second recording.
3. Freeze: 2026-12-24. Anything unfinished is reported as a gap, not hidden.

## Current verified baseline (do not regress)

- 16 real fault scenarios / 192-task 4-arm E2 eval; RAG-on 100% root cause;
  aggregation −66% LLM calls; 3 failures all RAG-off.
- 331/331 reliability assertions; 18 Go tests; DLQ replay.
- k6 300 events/30s: 300×202, p95 18.9 ms, 0 lost, duplicate action rate 0.
- KEDA 0→3→0 on kind k8s 1.37.0; 6 Grafana boards; 17-span OTel trace across
  4 services with traceparent in real Kafka headers; Tier 3 live alerts/board.
- FastMCP currently serves the older 131-chunk Chroma index (P0-C fixes it);
  Qdrant has the 214-point collection.
