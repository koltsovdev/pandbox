//go:build e2e

package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/coder/websocket"
	terminalDomain "github.com/koltsovdev/pandbox/internal/terminal"
	"io"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/installation"
	"github.com/koltsovdev/pandbox/internal/projectsetup"
	"github.com/koltsovdev/pandbox/internal/resources"
	appRuntime "github.com/koltsovdev/pandbox/internal/runtime"
	dockerRuntime "github.com/koltsovdev/pandbox/internal/runtime/docker"
	"github.com/koltsovdev/pandbox/internal/session"
	"github.com/koltsovdev/pandbox/internal/store/mongodb"
	"github.com/koltsovdev/pandbox/internal/testutil/preparationmeasurement"
	"github.com/koltsovdev/pandbox/internal/tools"
	"github.com/moby/moby/api/pkg/stdcopy"
	systemtypes "github.com/moby/moby/api/types/system"
	"github.com/moby/moby/client"
	"golang.org/x/mod/semver"
)

// The environment family calls this after setting up the same HTTP, Mongo, worker,
// controller, and Docker boundaries as the API family. It deliberately ends
// before the API family's long Codex login/browser journey.
func runEnvironmentProfileDockerE2E(t *testing.T, ctx context.Context, baseURL, token, ownerCookie string, store *mongodb.Store, sessions *session.Service, runtime *dockerRuntime.Runtime, worker *tools.Worker, probeSocket string, definition environment.Definition, gitFixture privateGitFixture, manager *installation.Manager, measurement preparationmeasurement.Observer, probes *measuredProbeSessions, limitCollector *resources.Service) {
	t.Helper()
	if !t.Run("service_subnet_independent_info", TestEnvironmentServiceSubnetReceiptDistinguishesUnknownFromIneligible) {
		t.FailNow()
	}
	engine, err := client.New(client.FromEnv, client.WithUserAgent("pandbox-environment-e2e"))
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	installationID, err := store.InstallationID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	infoCtx, stopInfo := context.WithTimeout(ctx, 5*time.Second)
	info, infoErr := engine.Info(infoCtx, client.InfoOptions{})
	stopInfo()
	if !t.Run("workspace_limits_engine_contract", func(t *testing.T) {
		verifyWorkspaceLimitsEngineContract(t, ctx, engine, info.Info, infoErr)
	}) {
		t.FailNow()
	}
	if err := runtime.VerifyCapabilities(ctx, os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE")); err != nil {
		t.Fatalf("environment Docker startup check: %v", err)
	}
	probeNetworks, err := engine.NetworkList(ctx, client.NetworkListOptions{
		Filters: make(client.Filters).Add("label", "io.pandbox.installation-id="+installationID),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, network := range probeNetworks.Items {
		if network.Labels["io.pandbox.installation-id"] == installationID && network.Labels["io.pandbox.role"] == "capability-probe" {
			t.Fatal("owned capability probe network remains after verification")
		}
	}
	proof := runtime.ServiceSubnetProof()
	version, pools, contradicted := serviceSubnetReceiptEngine(info.Info, infoErr, proof)
	if contradicted {
		t.Fatalf("service subnet proof succeeded on an ineligible Engine %q with %s pools", version, pools)
	}
	extended := os.Getenv("PANDBOX_CI_EXTENDED") == "1"
	sessions.SetEnvironmentProfiles(store, tools.WorkspaceBuildContract())
	started := time.Now()
	phase := func(name string) {
		t.Logf("PANDBOX_ENV_PHASE phase=%s utc=%s elapsed=%s", name, time.Now().UTC().Format(time.RFC3339Nano), time.Since(started).Round(time.Millisecond))
	}
	var profile environment.Profile
	var stopWorker context.CancelFunc
	var workerDone chan struct{}
	startWorker := func() {
		workerCtx, cancel := context.WithCancel(ctx)
		stopWorker = cancel
		workerDone = make(chan struct{})
		go func() {
			defer close(workerDone)
			_ = worker.Run(workerCtx)
		}()
	}
	defer func() {
		if stopWorker != nil {
			stopWorker()
			<-workerDone
		}
	}()
	if !t.Run("environment_fresh_worker_build", func(t *testing.T) {
		if infoErr != nil {
			t.Fatalf("read representative Docker Engine capacity: %v", infoErr)
		}
		t.Logf("PANDBOX_PREPARATION_ENGINE cpus=%d memory_bytes=%d", info.Info.NCPU, info.Info.MemTotal)
		phase("legacy-profile-admission")
		response := apiRequest(t, baseURL, token, http.MethodPost, "/v1/environment-profiles", "", map[string]any{"name": "Chat Wars", "definition": definition}, http.StatusCreated)
		var created struct {
			Profile environment.Profile `json:"profile"`
		}
		decodeResponse(t, response, &created)
		if created.Profile.ID == "" || created.Profile.Status != "preparing" {
			t.Fatalf("profile admission = %+v", created.Profile)
		}
		stopWatching := watchPreparationReadiness(t, ctx, baseURL, manager)
		defer stopWatching()
		startWorker()
		deadline := time.Now().Add(7 * time.Minute)
		lastStage := ""
		for {
			profile, err = store.EnvironmentProfile(ctx, "owner", created.Profile.ID)
			if err != nil {
				t.Fatal(err)
			}
			if profile.Desired != nil {
				if artifact, readErr := store.Artifact(ctx, profile.Desired.WorkspaceBuildKey); readErr == nil && artifact.Stage != lastStage {
					lastStage = artifact.Stage
					phase("workspace-" + lastStage)
				}
			}
			if profile.Status == "ready" {
				break
			}
			if profile.Status == "failed" || time.Now().After(deadline) {
				var status, stage string
				var attempts, checks int64
				if profile.Desired != nil {
					if artifact, artifactErr := store.Artifact(ctx, profile.Desired.WorkspaceBuildKey); artifactErr == nil {
						if artifact.LastFailure != nil {
							logEnvironmentBuildFailure(t, artifact.BuildKey, *artifact.LastFailure)
						}
						status, stage = string(artifact.Status), artifact.Stage
						attempts, checks = artifact.ExecutionAttempts, artifact.DependencyChecks
					}
				}
				t.Fatalf("fresh environment profile did not become Ready: status=%s failure=%s artifact_status=%s artifact_stage=%s attempts=%d dependency_checks=%d", profile.Status, profile.Failure, status, stage, attempts, checks)
			}
			time.Sleep(250 * time.Millisecond)
		}
		if profile.Ready == nil || profile.Ready.LocalImage.Validate() != nil || profile.Ready.WorkspaceImage != profile.Ready.LocalImage.ImageID || len(profile.Ready.Services) != 3 {
			t.Fatalf("ready publication lacks immutable images: %+v", profile.Ready)
		}
		measurement.AssertWorker(t, "workspace")
		measurement.AssertWorker(t, "capability")
		select {
		case measured := <-probes.samples:
			if measured.err != nil {
				t.Fatal(measured.err)
			}
			measured.sample.Log(t, "confirmation")
		case <-time.After(10 * time.Second):
			t.Fatal("completed profile left no confirmation resource sample")
		}
		for _, manifest := range profile.Ready.Services {
			if !strings.Contains(manifest.Image, "@sha256:") || !strings.HasPrefix(manifest.PlatformDigest, "sha256:") {
				t.Fatalf("service image is not frozen: %+v", manifest)
			}
			t.Logf("environment service evidence: platform=%s id=%s image=%s platform_digest=%s", profile.Ready.Platform, manifest.ID, manifest.Image, manifest.PlatformDigest)
		}
		artifact, err := store.Artifact(ctx, profile.Ready.WorkspaceBuildKey)
		if err != nil {
			t.Fatal(err)
		}
		logEnvironmentBuildInput(t, "fresh", artifact)
		evidence, err := tools.ParseArtifactEvidence(artifact.Evidence)
		if err != nil || evidence.Workspace == nil {
			t.Fatalf("missing workspace verification: %v", err)
		}
		assertEnvironmentDependencyLayers(t, ctx, profile)
		t.Logf("environment workspace evidence: platform=%s image=%s build_contract=%s profile_digest=%s checks=%+v", profile.Ready.Platform, profile.Ready.WorkspaceImage, profile.Ready.BuildContract, evidence.Workspace.ProfileDigest, evidence.Workspace.Checks)
	}) {
		t.FailNow()
	}
	phase("legacy-profile-ready")
	publishedProfile := profile
	// The required API family owns proxy-denial/ambiguous-Create checks.
	// Keep this current worker alive for the custom toolchain/service bindings.
	var go116Created struct {
		Profile environment.Profile `json:"profile"`
	}
	if extended {
		go116Definition := environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectExact, Version: "1.16"}}}}
		go116Response := apiRequest(t, baseURL, token, http.MethodPost, "/v1/environment-profiles", "", map[string]any{"name": "Go 1.16 smoke", "definition": go116Definition}, http.StatusCreated)
		decodeResponse(t, go116Response, &go116Created)
	}
	createWithProfile := func(t *testing.T, chosen environment.Profile, key string) session.Record {
		t.Helper()
		phase("sandbox-admission-" + key)
		body := map[string]any{"profile_id": chosen.ID, "profile_revision": chosen.Revision, "capabilities": []string{}, "initial_terminal": map[string]any{"operation_id": "initial-" + key, "title": "Terminal", "argv": []string{"/bin/bash", "--noprofile", "--norc", "-i"}, "working_dir": "/workspace/repo", "environment": []string{}}}
		if key == "environment-a" || key == "environment-b" {
			body["capabilities"] = []string{"gitlab"}
			body["repository_id"] = "42"
		}
		resp := apiRequestOneOf(t, baseURL, token, http.MethodPost, "/v1/sessions", key, body, http.StatusAccepted, http.StatusCreated)
		var result struct {
			Session session.Record `json:"session"`
		}
		decodeResponse(t, resp, &result)
		if key == "environment-a" || key == "environment-b" {
			accepted, readErr := store.SessionByID(ctx, result.Session.ID)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if accepted.Lifecycle.ProjectPreparation == nil || accepted.Lifecycle.ProjectPreparation.Spec.Mode != "auto" {
				t.Fatal("Create without settings did not freeze automatic preparation", accepted.Lifecycle.ProjectPreparation)
			}
		}
		phase("sandbox-admitted-" + key)
		readyDeadline := time.Now().Add(2 * time.Minute)
		for {
			readCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			record, readErr := sessions.Get(readCtx, "owner", result.Session.ID)
			cancel()
			if readErr != nil {
				t.Fatal(readErr)
			}
			if record.IsReadyForWork() {
				if (key == "environment-a" || key == "environment-b") && (record.Lifecycle.ProjectPreparation == nil || record.Lifecycle.ProjectPreparation.Inputs.Action != "npm_ci" || record.Lifecycle.ProjectPreparation.Inputs.WorkingDirectory != "/workspace/repo") {
					t.Fatal("ready repository did not freeze detected root npm action", record.Lifecycle.ProjectPreparation)
				}
				if record.Environment == nil || record.Environment.EnvironmentFingerprint != chosen.Ready.EnvironmentFingerprint || record.ContainerID == "" {
					t.Fatalf("session did not freeze ready profile: %+v", record)
				}
				phase("sandbox-ready-" + key)
				return record
			}
			if record.Status == session.StateFailed || (record.ProjectPreparation != nil && record.ProjectPreparation.State == "failed") || time.Now().After(readyDeadline) {
				serviceName := "pandbox-" + record.ID + "-mongo"
				diagnosticCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
				inspected, inspectErr := engine.ContainerInspect(diagnosticCtx, serviceName, client.ContainerInspectOptions{})
				serviceState := fmt.Sprintf("inspect error: %v", inspectErr)
				if inspectErr == nil && inspected.Container.State != nil {
					serviceState = fmt.Sprintf("status=%s running=%t exit=%d error=%s", inspected.Container.State.Status, inspected.Container.State.Running, inspected.Container.State.ExitCode, inspected.Container.State.Error)
				}
				var serviceLogs string
				if logs, logsErr := engine.ContainerLogs(diagnosticCtx, serviceName, client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true, Tail: "40"}); logsErr == nil {
					var output bytes.Buffer
					_, _ = stdcopy.StdCopy(&output, &output, io.LimitReader(logs, 32<<10))
					serviceLogs = output.String()
					_ = logs.Close()
				} else {
					serviceLogs = logsErr.Error()
				}
				stop()
				t.Fatalf("profile session did not provision: status=%s failure=%s step=%+v mongo=%s logs=%s", record.Status, record.Failure, record.Lifecycle.Provision, serviceState, serviceLogs)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	create := func(t *testing.T, key string) session.Record { return createWithProfile(t, profile, key) }
	checkWorkspace := func(t *testing.T, record session.Record) {
		t.Helper()
		result, runErr := appRuntime.RunManaged(ctx, runtime, record.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"/bin/sh", "-ceu", `test "$(go version)" = "go version go1.19.13 $(/usr/local/bin/node -p 'process.platform + "/" + (process.arch === "x64" ? "amd64" : process.arch)')"; test "$(node --version)" = v22.23.3; test "$(/usr/local/bin/node --version)" = v22.22.2; case "$(command -v node)" in /opt/pandbox/environment/data/installs/node/22.23.3/bin/node) ;; *) exit 1;; esac; test "$MONGO_URL" = mongodb://mongo:27017/pandbox; test "$DATABASE_URL" = 'postgres://pandbox@postgres:5432/pandbox?sslmode=disable'; test "$REDIS_URL" = redis://redis:6379/0; node -e 'const net=require("net"); Promise.all([["mongo",27017],["postgres",5432],["redis",6379]].map(([host,port])=>new Promise((resolve,reject)=>{const s=net.connect(port,host);s.on("connect",()=>{console.log(host+"-dns-ok");s.end();resolve()});s.on("error",reject)}))).catch(e=>{console.error(e);process.exitCode=1})'`}, WorkingDir: "/workspace/repo", Timeout: 30 * time.Second})
		if runErr != nil || result.ExitCode != 0 || !bytes.Contains(result.Stdout, []byte("mongo-dns-ok")) || !bytes.Contains(result.Stdout, []byte("postgres-dns-ok")) || !bytes.Contains(result.Stdout, []byte("redis-dns-ok")) {
			t.Fatalf("workspace toolchain and service network: result=%+v err=%v", result, runErr)
		}
	}
	var first, second session.Record
	t.Run("environment_legacy_go_mongo_browser", func(t *testing.T) {
		first = create(t, "environment-a")
		checkEnvironmentServiceSubnet(t, ctx, engine, first, installationID, version, pools, proof)
		cold := projectTarballRequests(t, gitFixture.npmURL)
		if cold != 1 {
			t.Fatalf("cold fixture tarballs=%d", cold)
		}
		second = create(t, "environment-b")
		warm := projectTarballRequests(t, gitFixture.npmURL)
		if warm != cold {
			t.Fatalf("warm setup downloaded another controlled package: cold=%d warm=%d", cold, warm)
		}
		t.Run("environment_project_preparation", func(t *testing.T) {
			runPreparedProjectContract(t, ctx, baseURL, token, first, second, runtime)
			t.Logf("PANDBOX_PROJECT_PREPARATION_RECEIPT automatic=npm_ci root=/workspace/repo cold_tarballs=%d warm_tarballs=%d image_reused=%t uid=1000", cold, warm-cold, first.SandboxImage == second.SandboxImage)
		})
		if first.SandboxImage != second.SandboxImage || first.ContainerID == second.ContainerID {
			t.Fatalf("workspace image was not reused with distinct runtime identities: %s %s", first.ContainerID, second.ContainerID)
		}
		checkWorkspace(t, first)
		checkWorkspace(t, second)
		t.Run("environment_go119_native_workflow", func(t *testing.T) { runEnvironmentGoCommands(t, ctx, baseURL, token, first, runtime, profile, true) })
		t.Run("environment_go_image_reuse", func(t *testing.T) {
			if !extended {
				t.Skip("extended: repeat Go compile/run/test/race in the second Sandbox; image and private-tree reuse remain required above")
			}
			runEnvironmentGoCommands(t, ctx, baseURL, token, second, runtime, profile, false)
		})
		t.Run("environment_public_command_contract", func(t *testing.T) { runEnvironmentPublicCommands(t, ctx, baseURL, token, first, runtime, profile) })
		t.Run("environment_activation_negative_controls", func(t *testing.T) { runEnvironmentActivationNegativeControls(t, ctx, store, profile) })
		mgoSource := `package main
import (
 "fmt"
 "os"
 "github.com/globalsign/mgo"
 "github.com/globalsign/mgo/bson"
)
func check(err error) { if err != nil { panic(err) } }
func main() {
 s,err:=mgo.Dial(os.Getenv("MONGO_URL"));check(err);defer s.Close()
 check(s.Ping())
 info,err:=s.BuildInfo();check(err);if info.Version!="4.4.29" { panic(info.Version) }
 c:=s.DB("pandbox").C("legacy_e2e")
 check(c.EnsureIndex(mgo.Index{Key:[]string{"key"},Unique:true}))
 check(c.Insert(bson.M{"key":"chat-wars","count":1}))
 if err:=c.Insert(bson.M{"key":"chat-wars"});!mgo.IsDup(err) { panic("unique index did not reject duplicate") }
 check(c.Update(bson.M{"key":"chat-wars"},bson.M{"$inc":bson.M{"count":1}}))
 var result struct { Count int };check(c.Find(bson.M{"key":"chat-wars"}).One(&result));if result.Count!=2 { panic("CRUD mismatch") }
 var rows []bson.M;check(c.Pipe([]bson.M{{"$match":bson.M{"key":"chat-wars"}},{"$group":bson.M{"_id":"$key","total":bson.M{"$sum":"$count"}}}}).All(&rows));if len(rows)!=1 { panic("aggregation mismatch") }
 check(c.Remove(bson.M{"key":"chat-wars"}));fmt.Println("mgo-legacy-ok")
}`
		script := "set -eu; test \"$TMPDIR\" = /workspace/.pandbox-tmp; probe=$(mktemp -d /workspace/repo/.pandbox-mgo-e2e.XXXXXX); mkdir -p \"$probe/project\"; cd \"$probe/project\"; printf '%s\\n' 'module pandbox-mgo-e2e' 'go 1.19' 'require github.com/globalsign/mgo v0.0.0-20181015135952-eeefdecb41b8' > go.mod; cat > main.go <<'PANDBOX_MGO_E2E'\n" + mgoSource + "\nPANDBOX_MGO_E2E\nGOMAXPROCS=2 go mod tidy; GOMAXPROCS=2 go run ."
		result, runErr := appRuntime.RunManaged(ctx, runtime, first.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"/bin/sh", "-ceu", script}, WorkingDir: "/workspace/repo", Timeout: 90 * time.Second})
		if runErr != nil || result.ExitCode != 0 || !bytes.Contains(result.Stdout, []byte("mgo-legacy-ok")) {
			t.Fatalf("Chat Wars legacy mgo smoke: result=%+v err=%v", result, runErr)
		}
	})
	t.Run("environment_incident_public_commands", func(t *testing.T) {
		// The common cold profile owns the exact incident versions. Public
		// commands and both real Terminal launches were already checked above.
		if environmentNodeVersion(profile) != "22.23.3" || profile.Ready.Browser == nil || profile.Ready.Browser.Version != "1.63.0" || first.SandboxImage != profile.Ready.WorkspaceImage {
			t.Fatal("incident contract is not covered by the accepted workspace", profile.Ready)
		}
		t.Log("incident-public-commands: exact Node 22.23.3 / Playwright 1.63.0 checked by the shared public-command vertical")
	})
	execService := func(record session.Record, serviceID string, command []string) string {
		container := "pandbox-" + record.ID + "-" + serviceID
		created, createErr := engine.ExecCreate(ctx, container, client.ExecCreateOptions{Cmd: command, AttachStdout: true, AttachStderr: true})
		if createErr != nil {
			t.Fatal(createErr)
		}
		attached, attachErr := engine.ExecAttach(ctx, created.ID, client.ExecAttachOptions{TTY: false})
		if attachErr != nil {
			t.Fatal(attachErr)
		}
		var stdout, stderr bytes.Buffer
		_, copyErr := stdcopy.StdCopy(&stdout, &stderr, io.LimitReader(attached.Reader, 1<<20))
		attached.Close()
		status, inspectErr := engine.ExecInspect(ctx, created.ID, client.ExecInspectOptions{})
		if copyErr != nil || inspectErr != nil || status.ExitCode != 0 {
			t.Fatalf("%s command failed: stdout=%s stderr=%s copy=%v inspect=%v status=%+v", serviceID, stdout.String(), stderr.String(), copyErr, inspectErr, status)
		}
		return stdout.String()
	}
	query := func(record session.Record, script string) string {
		return execService(record, "mongo", []string{"mongo", "--quiet", "--eval", script})
	}
	postgres := func(record session.Record, sql string) string {
		return execService(record, "postgres", []string{"psql", "-U", "pandbox", "-d", "pandbox", "-Atqc", sql})
	}
	redis := func(record session.Record, args ...string) string {
		return execService(record, "redis", append([]string{"redis-cli"}, args...))
	}
	remove := func(record session.Record, serviceIDs ...string) {
		resp := apiRequestOneOf(t, baseURL, token, http.MethodDelete, "/v1/sessions/"+record.ID+"?force=true", "", nil, http.StatusAccepted, http.StatusNoContent)
		resp.Body.Close()
		deleteDeadline := time.Now().Add(90 * time.Second)
		for {
			current, readErr := store.SessionByID(ctx, record.ID)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if current.Status == session.StateDeleted {
				break
			}
			if time.Now().After(deleteDeadline) {
				t.Fatalf("service cleanup did not finish: %+v", current.Lifecycle.Delete)
			}
			time.Sleep(250 * time.Millisecond)
		}
		for _, serviceID := range serviceIDs {
			if _, inspectErr := engine.ContainerInspect(ctx, "pandbox-"+record.ID+"-"+serviceID, client.ContainerInspectOptions{}); !errdefs.IsNotFound(inspectErr) {
				t.Fatalf("%s container cleanup unconfirmed: %s: %v", serviceID, record.ID, inspectErr)
			}
			if _, inspectErr := engine.VolumeInspect(ctx, "pandbox-"+record.ID+"-"+serviceID+"-data", client.VolumeInspectOptions{}); !errdefs.IsNotFound(inspectErr) {
				t.Fatalf("%s volume cleanup unconfirmed: %s: %v", serviceID, record.ID, inspectErr)
			}
		}
		if _, inspectErr := engine.NetworkInspect(ctx, "pandbox-"+record.ID+"-services", client.NetworkInspectOptions{}); !errdefs.IsNotFound(inspectErr) {
			t.Fatalf("private network cleanup unconfirmed: %s: %v", record.ID, inspectErr)
		}
	}
	t.Run("environment_project_automatic_cancel", func(t *testing.T) {
		// A root npm lifecycle script blocks without any caller setup contract.
		// Force Cancel must stop it by deleting only this accepted Sandbox.
		var accepted struct {
			Session session.Record `json:"session"`
		}
		body := map[string]any{"profile_id": profile.ID, "profile_revision": profile.Revision, "repository_id": "43", "capabilities": []string{"gitlab"}, "initial_terminal": map[string]any{"operation_id": "initial-project-cancel", "title": "Terminal", "argv": []string{"/bin/bash", "-i"}, "working_dir": "/workspace/repo", "environment": []string{}}}
		decodeResponse(t, apiRequestOneOf(t, baseURL, token, http.MethodPost, "/v1/sessions", "project-cancel-sandbox", body, http.StatusAccepted, http.StatusCreated), &accepted)
		deadline := time.Now().Add(45 * time.Second)
		var installing session.Record
		for {
			current, readErr := store.SessionByID(ctx, accepted.Session.ID)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if current.IsReadyForWork() {
				t.Fatal("blocked npm install became ready", current)
			}
			if current.Lifecycle.ProjectPreparation != nil && current.Lifecycle.ProjectPreparation.State == "failed" {
				t.Fatal("blocked npm install failed before cancellation", current.Lifecycle.ProjectPreparation)
			}
			if current.Lifecycle.ProjectPreparation != nil && current.Lifecycle.ProjectPreparation.State == "running" {
				inspected, inspectErr := engine.ExecCreate(ctx, current.ContainerID, client.ExecCreateOptions{User: "1000:1000", AttachStdout: true, AttachStderr: true, Cmd: []string{"/bin/sh", "-ceu", "test \"$(cat /workspace/repo/.installation-running)\" = 1000"}})
				if inspectErr == nil {
					attached, attachErr := engine.ExecAttach(ctx, inspected.ID, client.ExecAttachOptions{})
					if attachErr != nil {
						t.Fatal(attachErr)
					}
					_, copyErr := stdcopy.StdCopy(io.Discard, io.Discard, attached.Reader)
					attached.Close()
					if copyErr != nil {
						t.Fatal(copyErr)
					}
					result, inspectErr := engine.ExecInspect(ctx, inspected.ID, client.ExecInspectOptions{})
					if inspectErr == nil && !result.Running && result.ExitCode == 0 {
						installing = current
						break
					}
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("automatic npm lifecycle script did not block: %+v", current.Lifecycle.ProjectPreparation)
			}
			time.Sleep(200 * time.Millisecond)
		}
		var tabs struct {
			Terminals []terminalDomain.Record `json:"terminals"`
		}
		decodeResponse(t, apiRequest(t, baseURL, token, http.MethodGet, "/v1/sessions/"+installing.ID+"/terminals", "", nil, http.StatusOK), &tabs)
		if len(tabs.Terminals) != 0 {
			t.Fatal("initial Tab opened before dependencies", tabs)
		}
		rejected := apiRequest(t, baseURL, token, http.MethodPost, "/v1/sessions/"+installing.ID+"/terminals", "project-installing-terminal", map[string]any{"title": "Terminal", "launch_kind": "terminal", "argv": []string{"/bin/bash", "-i"}, "working_dir": "/workspace/repo", "environment": []string{}, "columns": 80, "rows": 24}, http.StatusConflict)
		rejected.Body.Close()
		owned, inspectErr := engine.ContainerInspect(ctx, installing.ContainerID, client.ContainerInspectOptions{})
		if inspectErr != nil {
			t.Fatal(inspectErr)
		}
		var privateVolumes, immediateVolumes []string
		cacheVolume := ""
		for _, mount := range owned.Container.Mounts {
			switch mount.Destination {
			case "/workspace", "/home/sandbox":
				privateVolumes = append(privateVolumes, mount.Name)
			case "/opt/pandbox/tools", "/run/pandbox":
				immediateVolumes = append(immediateVolumes, mount.Name)
			case "/var/cache/pandbox/npm":
				cacheVolume = mount.Name
			}
		}
		if len(privateVolumes) != 2 || len(immediateVolumes) == 0 || cacheVolume == "" {
			t.Fatal("owned workspace/cache mounts absent", owned.Container.Mounts)
		}
		remove(installing, "mongo", "postgres", "redis")
		if _, inspectErr := engine.ContainerInspect(ctx, installing.ContainerID, client.ContainerInspectOptions{}); !errdefs.IsNotFound(inspectErr) {
			t.Fatal("canceled workspace still exists or cleanup unconfirmed", inspectErr)
		}
		for _, name := range privateVolumes {
			if _, inspectErr := engine.VolumeInspect(ctx, name, client.VolumeInspectOptions{}); inspectErr != nil {
				t.Fatal("canceled private volume was not retained", name, inspectErr)
			}
		}
		for _, name := range immediateVolumes {
			if _, inspectErr := engine.VolumeInspect(ctx, name, client.VolumeInspectOptions{}); !errdefs.IsNotFound(inspectErr) {
				t.Fatal("non-file private volume survived cancellation", name, inspectErr)
			}
		}
		if err := runtime.CollectDeletedFiles(ctx, time.Now().Add(25*time.Hour), false); err != nil {
			t.Fatal(err)
		}
		for _, name := range privateVolumes {
			if _, err := engine.VolumeInspect(ctx, name, client.VolumeInspectOptions{}); !errdefs.IsNotFound(err) {
				t.Fatal("expired canceled private volume remains", name, err)
			}
		}
		if _, inspectErr := engine.VolumeInspect(ctx, cacheVolume, client.VolumeInspectOptions{}); inspectErr != nil {
			t.Fatal("Cancel removed shared npm cache", inspectErr)
		}
		for _, neighbor := range []session.Record{first, second} {
			observed, inspectErr := engine.ContainerInspect(ctx, neighbor.ContainerID, client.ContainerInspectOptions{})
			if inspectErr != nil || observed.Container.State == nil || !observed.Container.State.Running {
				t.Fatal("Cancel affected neighboring Sandbox", neighbor.ID, inspectErr)
			}
			checkWorkspace(t, neighbor)
		}
		if _, inspectErr := engine.ImageInspect(ctx, installing.SandboxImage); inspectErr != nil {
			t.Fatal("Cancel removed shared image", inspectErr)
		}
		fmt.Println("PANDBOX_PROJECT_CANCEL_RECEIPT automatic=npm_ci uid=1000 initial_tab=blocked manual_tab=blocked cleanup=confirmed private_volumes=removed neighbors=running cache=retained image=retained")
	})
	t.Run("environment_service_isolation_cleanup", func(t *testing.T) {
		query(first, `db.getSiblingDB("pandbox").e2e.insertOne({_id:"sentinel",value:"first"});`)
		query(second, `db.getSiblingDB("pandbox").e2e.insertOne({_id:"sentinel",value:"second"});`)
		if got := query(first, `print(db.getSiblingDB("pandbox").e2e.findOne({_id:"sentinel"}).value)`); !strings.Contains(got, "first") {
			t.Fatalf("first database = %q", got)
		}
		if got := query(second, `print(db.getSiblingDB("pandbox").e2e.findOne({_id:"sentinel"}).value)`); !strings.Contains(got, "second") {
			t.Fatalf("second database = %q", got)
		}
		for _, sample := range []struct {
			record session.Record
			value  string
		}{{first, "first"}, {second, "second"}} {
			postgres(sample.record, "CREATE TABLE IF NOT EXISTS e2e (key text PRIMARY KEY, value text); INSERT INTO e2e VALUES ('sentinel', '"+sample.value+"');")
			redis(sample.record, "SET", "e2e:sentinel", sample.value)
		}
		for _, sample := range []struct {
			record session.Record
			value  string
		}{{first, "first"}, {second, "second"}} {
			if got := postgres(sample.record, "SELECT value FROM e2e WHERE key='sentinel';"); strings.TrimSpace(got) != sample.value {
				t.Fatalf("%s Postgres value = %q", sample.record.ID, got)
			}
			if got := redis(sample.record, "GET", "e2e:sentinel"); strings.TrimSpace(got) != sample.value {
				t.Fatalf("%s Redis value = %q", sample.record.ID, got)
			}
		}
		remove(first, "mongo", "postgres", "redis")
		neighbor, inspectNeighborErr := engine.ContainerInspect(ctx, second.ContainerID, client.ContainerInspectOptions{})
		if inspectNeighborErr != nil {
			t.Fatal(inspectNeighborErr)
		}
		cacheName := "pandbox-" + neighbor.Container.Config.Labels["io.pandbox.installation-id"] + "-npm-" + projectsetup.CacheOwnerID(first.OwnerID)[:24]
		cached, cacheErr := engine.VolumeInspect(ctx, cacheName, client.VolumeInspectOptions{})
		if cacheErr != nil || cached.Volume.Labels["io.pandbox.role"] != "npm-download-cache" || cached.Volume.Labels["io.pandbox.session-id"] != "" {
			t.Fatal("session Delete removed or reassigned shared cache", cacheErr, cached)
		}
		prepared, runErr := appRuntime.RunManaged(ctx, runtime, second.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"node", "-e", "if(require('pandbox-download-fixture')!=='download-fixture-ok')throw Error('neighbor dependency lost')"}, WorkingDir: "/workspace/repo", Timeout: 10 * time.Second})
		if runErr != nil || prepared.ExitCode != 0 {
			t.Fatal(prepared, runErr)
		}
		t.Log("PANDBOX_PROJECT_CACHE_DELETE_RECEIPT shared_volume=retained neighbor_dependencies=working")
		checkWorkspace(t, second)
		if got := query(second, `print(db.getSiblingDB("pandbox").e2e.findOne({_id:"sentinel"}).value)`); !strings.Contains(got, "second") {
			t.Fatalf("neighbor database changed after cleanup: %q", got)
		}
		if got := postgres(second, "SELECT value FROM e2e WHERE key='sentinel';"); strings.TrimSpace(got) != "second" {
			t.Fatalf("neighbor Postgres changed after cleanup: %q", got)
		}
		if got := redis(second, "GET", "e2e:sentinel"); strings.TrimSpace(got) != "second" {
			t.Fatalf("neighbor Redis changed after cleanup: %q", got)
		}
		remove(second, "mongo", "postgres", "redis")
	})
	// replicaSet proves a one-member Mongo replica set through the production
	// readiness path: initiation, restart of an initiated set, discovery of the
	// advertised mongo:27017 member through replicaSet=rs0, and a transaction.
	replicaSetup := replicaSetFixture{engine: engine, runtime: runtime, store: store}
	replicaSet := func(t *testing.T, version, shell string) {
		replicaDefinition := definition
		replicaDefinition.Services = []environment.ServiceChoice{{ID: "mongo", Selector: environment.Selector{Kind: environment.SelectExact, Version: version}, MongoMode: "replica_set"}}
		response := apiRequest(t, baseURL, token, http.MethodPost, "/v1/environment-profiles", "", map[string]any{"name": "Mongo replica set " + version, "definition": replicaDefinition}, http.StatusCreated)
		var created struct {
			Profile environment.Profile `json:"profile"`
		}
		decodeResponse(t, response, &created)
		deadline := time.Now().Add(60 * time.Second)
		var replica environment.Profile
		for {
			replica, err = store.EnvironmentProfile(ctx, "owner", created.Profile.ID)
			if err != nil {
				t.Fatal(err)
			}
			if replica.Status == "ready" {
				break
			}
			if replica.Status == "failed" || time.Now().After(deadline) {
				if replica.Desired != nil {
					if a, readErr := store.Artifact(ctx, replica.Desired.WorkspaceBuildKey); readErr == nil {
						logEnvironmentBuildInput(t, "replica", a)
						for _, failure := range a.FailureHistory {
							logEnvironmentBuildFailure(t, a.BuildKey, failure)
						}
					}
				}
				t.Fatalf("replica-set profile did not become Ready: status=%s failure=%s", replica.Status, replica.Failure)
			}
			time.Sleep(250 * time.Millisecond)
		}
		if replica.Ready != nil {
			if a, readErr := store.Artifact(ctx, replica.Ready.WorkspaceBuildKey); readErr == nil {
				logEnvironmentBuildInput(t, "replica", a)
			}
		}
		if replica.Ready == nil || replica.Ready.WorkspaceImage != profile.Ready.WorkspaceImage || replica.Ready.EnvironmentFingerprint == profile.Ready.EnvironmentFingerprint {
			t.Fatalf("replica-set service did not reuse the frozen workspace with a distinct environment: %+v", replica.Ready)
		}
		record := createWithProfile(t, replica, "replica-"+shell)
		result, runErr := appRuntime.RunManaged(ctx, runtime, record.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"/bin/sh", "-ceu", `test "$MONGO_URL" = 'mongodb://mongo:27017/pandbox?replicaSet=rs0'; node -e 'const n=require("net"); const s=n.connect(27017,"mongo");s.on("connect",()=>{console.log("replica-dns-ok");s.end()});s.on("error",e=>{console.error(e);process.exitCode=1})'`}, WorkingDir: "/workspace/repo", Timeout: 20 * time.Second})
		if runErr != nil || result.ExitCode != 0 || !bytes.Contains(result.Stdout, []byte("replica-dns-ok")) {
			t.Fatalf("replica-set workspace route: result=%+v err=%v", result, runErr)
		}
		replicaSetup.restartReady(t, ctx, record.ID)
		command := `if (rs.status().myState !== 1) quit(2); var d=db.getSiblingDB("pandbox"); d.replica_e2e.insertOne({_id:"sentinel",n:1}); var s=db.getMongo().startSession(); s.startTransaction(); s.getDatabase("pandbox").replica_e2e.updateOne({_id:"sentinel"},{$inc:{n:1}}); s.commitTransaction(); s.endSession(); if (d.replica_e2e.findOne({_id:"sentinel"}).n !== 2) quit(3); print("replica-tx-ok")`
		if got := execService(record, "mongo", []string{shell, "mongodb://mongo:27017/pandbox?replicaSet=rs0", "--quiet", "--eval", command}); !strings.Contains(got, "replica-tx-ok") {
			t.Fatalf("Mongo replica-set transaction: %q", got)
		}
		t.Logf("PANDBOX_MONGO_REPLICA_RECEIPT version=%s shell=%s restart=ready discovery=replicaSet transaction=committed", version, shell)
		remove(record, "mongo")
	}
	t.Run("environment_mongo_replica_set", func(t *testing.T) {
		replicaSet(t, currentMongoReplicaVersion, "mongosh")
	})
	t.Run("environment_mongo_replica_set_legacy_shell", func(t *testing.T) {
		if !extended {
			t.Skip("extended: Mongo 4.4 replica set through the legacy mongo shell; the current Mongo replica set through mongosh remains required")
		}
		replicaSet(t, "4.4.29", "mongo")
	})
	t.Run("environment_go116_workspace", func(t *testing.T) {
		if !extended {
			t.Skip("extended: historical Go 1.16 workspace; Go 1.19 managed and terminal compile/run/test/race remain required")
		}
		deadline := time.Now().Add(2 * time.Minute)
		for {
			profile, err = store.EnvironmentProfile(ctx, "owner", go116Created.Profile.ID)
			if err != nil {
				t.Fatal(err)
			}
			if profile.Status == "ready" {
				break
			}
			if profile.Status == "failed" || time.Now().After(deadline) {
				if profile.Desired != nil {
					if artifact, artifactErr := store.Artifact(ctx, profile.Desired.WorkspaceBuildKey); artifactErr == nil && artifact.LastFailure != nil {
						logEnvironmentBuildFailure(t, artifact.BuildKey, *artifact.LastFailure)
					}
				}
				t.Fatalf("Go 1.16 profile did not become Ready: status=%s failure=%s", profile.Status, profile.Failure)
			}
			time.Sleep(250 * time.Millisecond)
		}
		record := create(t, "go116")
		runEnvironmentGoCommands(t, ctx, baseURL, token, record, runtime, profile, false)
		response := apiRequestOneOf(t, baseURL, token, http.MethodDelete, "/v1/sessions/"+record.ID+"?force=true", "", nil, http.StatusAccepted, http.StatusNoContent)
		response.Body.Close()
		deleteDeadline := time.Now().Add(90 * time.Second)
		for {
			current, readErr := store.SessionByID(ctx, record.ID)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if current.Status == session.StateDeleted {
				break
			}
			if time.Now().After(deleteDeadline) {
				t.Fatalf("Go 1.16 workspace cleanup did not finish: %+v", current.Lifecycle.Delete)
			}
			time.Sleep(250 * time.Millisecond)
		}
		if _, inspectErr := engine.ContainerInspect(ctx, record.ContainerID, client.ContainerInspectOptions{}); inspectErr == nil {
			t.Fatalf("Go 1.16 workspace container remains after deletion: %s", record.ContainerID)
		}
		assertEnvironmentDependencyLayers(t, ctx, profile)
		t.Logf("Go 1.16 workspace evidence: platform=%s image=%s", profile.Ready.Platform, profile.Ready.WorkspaceImage)
	})
	t.Run("environment_confirmation_rejects_missing_github_config_directory", func(t *testing.T) {
		stopWorker()
		<-workerDone
		stopWorker = nil
		runEnvironmentConfirmationNegative(t, ctx, store, engine, probeSocket, publishedProfile)
	})
	t.Run("environment_confirmation_pid_cap_keeps_previous_ready", func(t *testing.T) {
		runEnvironmentConfirmationPIDDenial(t, ctx, store, probeSocket, publishedProfile, probes)
	})
	t.Run("workspace_limits_low_cap_playwright", func(t *testing.T) {
		startWorkspaceLimitInventoryE2E(t, ctx, limitCollector)
		settings := saveLowWorkspaceLimitsE2E(t, baseURL, ownerCookie)
		workspace := createWithProfile(t, publishedProfile, "low-cap-tools")
		runLowPlaywrightE2E(t, ctx, engine, runtime, workspace, settings)
	})
}

// The independent Info read can disprove eligibility, but a failed read
// cannot contradict the result from the runtime's own verification.
func serviceSubnetReceiptEngine(info systemtypes.Info, infoErr error, proof dockerRuntime.ServiceSubnetProof) (version, pools string, contradicted bool) {
	if infoErr != nil {
		return "unknown", "unknown", false
	}
	version = info.ServerVersion
	if version == "" {
		version = "unknown"
	}
	if len(info.DefaultAddressPools) != 0 {
		return version, "configured", proof == dockerRuntime.ServiceSubnetConfirmed
	}
	semVersion := "v" + strings.TrimPrefix(version, "v")
	ineligible := semver.IsValid(semVersion) && semver.Compare(semVersion, "v29.0.0") < 0
	return version, "built-in", ineligible && proof == dockerRuntime.ServiceSubnetConfirmed
}

func TestEnvironmentServiceSubnetReceiptDistinguishesUnknownFromIneligible(t *testing.T) {
	proof := dockerRuntime.ServiceSubnetConfirmed
	version, pools, contradicted := serviceSubnetReceiptEngine(systemtypes.Info{}, context.DeadlineExceeded, proof)
	if version != "unknown" || pools != "unknown" || contradicted {
		t.Fatalf("a failed independent Info read contradicted verification: %q %q %v", version, pools, contradicted)
	}
	info := systemtypes.Info{ServerVersion: "29.1.3", DefaultAddressPools: []systemtypes.NetworkAddressPool{{Base: netip.MustParsePrefix("10.20.0.0/16"), Size: 28}}}
	_, pools, contradicted = serviceSubnetReceiptEngine(info, nil, proof)
	if pools != "configured" || !contradicted {
		t.Fatalf("configured pools did not contradict a size-only proof: %q %v", pools, contradicted)
	}
}

func checkEnvironmentServiceSubnet(t *testing.T, ctx context.Context, engine *client.Client, record session.Record, installation, version, pools string, proof dockerRuntime.ServiceSubnetProof) {
	t.Helper()
	name := "pandbox-" + record.ID
	result, err := engine.NetworkInspect(ctx, name+"-services", client.NetworkInspectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	network := result.Network
	for key, value := range map[string]string{
		"io.pandbox.managed": "true", "io.pandbox.installation-id": installation,
		"io.pandbox.session-id": record.ID, "io.pandbox.role": "service-network",
		"io.pandbox.operation-id":     record.Lifecycle.Provision.OperationID,
		"io.pandbox.spec-fingerprint": record.Lifecycle.Provision.Spec.Fingerprint,
	} {
		if network.Labels[key] != value {
			t.Fatalf("wrong network ownership for %s", key)
		}
	}
	var subnets []netip.Prefix
	for _, config := range network.IPAM.Config {
		if config.Subnet.Addr().Is4() {
			subnets = append(subnets, config.Subnet)
		}
	}
	t.Logf("PANDBOX_SERVICE_NETWORK_PROOF engine=%q pools=%s proof=%s subnet=%v endpoints=%d",
		version, pools, proof, subnets, len(network.Containers))
	if proof == dockerRuntime.ServiceSubnetConfirmed && (len(subnets) != 1 || subnets[0].Bits() != 28 || subnets[0].Addr().IsUnspecified()) {
		t.Fatalf("confirmed size-only mode allocated %v, want one real IPv4 /28", subnets)
	}
	want := map[string]bool{name: true, name + "-mongo": true, name + "-postgres": true, name + "-redis": true}
	addresses := make(map[netip.Addr]bool)
	for id, endpoint := range network.Containers {
		if !want[endpoint.Name] || (endpoint.Name == name && id != record.ContainerID) {
			t.Fatalf("unexpected endpoint %q on the owned network", endpoint.Name)
		}
		delete(want, endpoint.Name)
		address := endpoint.IPv4Address
		if !address.IsValid() || !address.Addr().Is4() || addresses[address.Addr()] {
			t.Fatalf("endpoint %q has invalid or duplicate IPv4 %q", endpoint.Name, endpoint.IPv4Address)
		}
		addresses[address.Addr()] = true
		contained := false
		for _, subnet := range subnets {
			contained = contained || subnet.Contains(address.Addr())
		}
		if !contained {
			t.Fatalf("endpoint %q IPv4 %s is outside %v", endpoint.Name, address, subnets)
		}
	}
	if len(want) != 0 {
		t.Fatalf("owned network is missing endpoints %v", want)
	}
}

func runEnvironmentPublicCommands(t *testing.T, ctx context.Context, baseURL, token string, record session.Record, runtime *dockerRuntime.Runtime, profile environment.Profile) {
	t.Helper()
	version := profile.Ready.Browser.Version
	// Keep this synthetic package outside the prepared checkout so the global
	// resolution negative control cannot pick up legitimate project dependencies.
	setup := `set -eu
mkdir -p /workspace/.pandbox-public-contract/local-package
cd /workspace/.pandbox-public-contract
printf '%s' '{"name":"pandbox-local-fixture","version":"1.0.0","bin":{"pandbox-local-fixture":"cli.js"}}' >local-package/package.json
printf '#!/usr/bin/env node\nconsole.log("npm-local-ok")\n' >local-package/cli.js
chmod 0755 local-package/cli.js
npm pack --offline --ignore-scripts /opt/pandbox/environment/browser/node_modules/playwright /opt/pandbox/environment/browser/node_modules/playwright-core
node -e 'const fs=require("fs");const version=process.argv[1];fs.writeFileSync("package.json",JSON.stringify({name:"pandbox-project-probe",version:"1.0.0",private:true,dependencies:{playwright:"file:./playwright-"+version+".tgz","playwright-core":"file:./playwright-core-"+version+".tgz","pandbox-local-fixture":"file:./local-package"}}))' ` + version + `
if node --input-type=module -e 'await import("playwright")' >/dev/null 2>&1; then echo unexpected-global-import;exit 1;fi
npm install --package-lock-only --offline --ignore-scripts --no-audit --no-fund
npm ci --offline --ignore-scripts --no-audit --no-fund
cat > cjs.cjs <<'JS'
const {chromium}=require('playwright');(async()=>{const b=await chromium.launch({args:['--no-sandbox']});const p=await b.newPage();await p.setContent('<h1>project-cjs-ok</h1>');if(await p.locator('h1').textContent()!=='project-cjs-ok')throw Error('CJS action');await b.close();console.log('project-cjs-ok')})().catch(e=>{console.error(e);process.exitCode=1})
JS
cat > esm.mjs <<'JS'
import {chromium} from 'playwright';const b=await chromium.launch({args:['--no-sandbox']});const p=await b.newPage();await p.setContent('<h1>project-esm-ok</h1>');if(await p.locator('h1').textContent()!=='project-esm-ok')throw Error('ESM action');await b.close();console.log('project-esm-ok');
JS
cat > check.sh <<'SH'
#!/bin/bash
set -eu
cd /workspace/.pandbox-public-contract
test "$(id -u)" = 1000
test "$TMPDIR" = /workspace/.pandbox-tmp
test -z "${NODE_PATH-}"
node --version; npm --version; npx --version
command -v playwright; playwright --version
npm exec --offline -- pandbox-local-fixture
npx --no-install pandbox-local-fixture
printf '<h1>public-browser-ok</h1>' >page.html
playwright screenshot --browser=chromium --timeout=10000 "file://$PWD/page.html" screenshot.png
test -s screenshot.png
node cjs.cjs
node esm.mjs
printf 'public-command-contract-ok\n'
SH
chmod 0755 check.sh
bash -lc /workspace/.pandbox-public-contract/check.sh
`
	t.Logf("PANDBOX_ENV_COMMAND phase=managed-start utc=%s", time.Now().UTC().Format(time.RFC3339Nano))
	result, err := appRuntime.RunManaged(ctx, runtime, record.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"/bin/bash", "-ceu", setup}, WorkingDir: "/workspace/repo", Timeout: 90 * time.Second})
	t.Logf("PANDBOX_ENV_COMMAND phase=managed-complete utc=%s exit=%d", time.Now().UTC().Format(time.RFC3339Nano), result.ExitCode)
	if err != nil || result.ExitCode != 0 || !bytes.Contains(result.Stdout, []byte("public-command-contract-ok")) {
		t.Fatalf("managed public commands: exit=%d stdout=%s stderr=%s err=%v", result.ExitCode, result.Stdout, result.Stderr, err)
	}
	t.Logf("managed public commands: %s", result.Stdout)
	for attempt := 0; attempt < 2; attempt++ {
		resp := apiRequest(t, baseURL, token, http.MethodPost, "/v1/sessions/"+record.ID+"/terminals", fmt.Sprintf("public-terminal-%d", attempt), map[string]any{"title": "Public commands", "columns": 100, "rows": 30}, http.StatusCreated)
		var opened struct {
			Terminal terminalDomain.Record `json:"terminal"`
		}
		decodeResponse(t, resp, &opened)
		url := "ws" + strings.TrimPrefix(baseURL, "http") + "/v1/terminals/" + opened.Terminal.ID + "/attach?client_id=" + fmt.Sprintf("public-client-%d", attempt) + "&intent=attach&access=control"
		socket, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}}, Subprotocols: []string{terminalSubprotocol}})
		if err != nil {
			t.Fatal(err)
		}
		waitTerminalReady(t, ctx, socket, "")
		if err := socket.Write(ctx, websocket.MessageBinary, []byte("bash -lc /workspace/.pandbox-public-contract/check.sh\n")); err != nil {
			socket.CloseNow()
			t.Fatal(err)
		}
		waitTerminalText(t, ctx, socket, "public-command-contract-ok")
		socket.CloseNow()
		closed := apiRequestOneOf(t, baseURL, token, http.MethodDelete, "/v1/terminals/"+opened.Terminal.ID, "public-close-"+opened.Terminal.ID, nil, http.StatusOK, http.StatusAccepted, http.StatusNoContent)
		closed.Body.Close()
		waitTerminalClosed(t, ctx, baseURL, token, opened.Terminal.ID)
	}
	t.Logf("environment-public-command-contract: platform=%s image=%s profile_digest=%s node=%s playwright=%s", profile.Ready.Platform, profile.Ready.WorkspaceImage, record.RuntimeProfile.Digest, environmentNodeVersion(profile), version)
}

func runEnvironmentActivationNegativeControls(t *testing.T, ctx context.Context, store *mongodb.Store, profile environment.Profile) {
	t.Helper()
	original, err := store.Artifact(ctx, profile.Ready.WorkspaceBuildKey)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := store.InstallationID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	controls := []string{"broken-npm-layout", "missing-public-browser", "go-cgo-disabled", "current-verification"}
	for _, control := range controls {
		t.Run(control, func(t *testing.T) {
			started := time.Now()
			directory := t.TempDir()
			attemptID := fmt.Sprintf("%x", sha256.Sum256([]byte(original.Attempt.ID+"/activation-negative/"+control)))
			tag := "pandbox-artifact:" + attemptID
			mutation := `const fs=require('fs');const path='/opt/pandbox/runtime/process-profile.json';const p=JSON.parse(fs.readFileSync(path));`
			if control == "current-verification" {
				mutation += `fs.writeFileSync('/opt/pandbox/runtime/workspace-verify.mjs','throw new Error("current verification mutation");\n');`
			} else if control == "broken-npm-layout" {
				mutation += `const bin=p.path.split(':').find(p=>p.includes('/installs/node/'));fs.mkdirSync('/opt/pandbox/environment/broken',{recursive:true});fs.symlinkSync(bin+'/npm','/opt/pandbox/environment/broken/npm');p.path='/opt/pandbox/environment/broken:'+p.path;`
			} else if control == "go-cgo-disabled" {
				mutation += `p.environment.CGO_ENABLED="0";`
			} else {
				mutation += `p.path=p.path.split(':').filter(p=>!p.includes('/browser/node_modules/.bin')).join(':');`
			}
			mutation += `fs.writeFileSync(path,JSON.stringify(p)+'\n');`
			contents := "FROM " + original.Attempt.Locator + "\nUSER root\nRUN /usr/local/bin/node -e '" + strings.ReplaceAll(mutation, "'", "'\\''") + "'\n"
			if err := os.WriteFile(filepath.Join(directory, "Dockerfile"), []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			fixture := original
			fixture.Attempt = &tools.MaterializationAttempt{ID: attemptID, Locator: tag, EngineID: original.Attempt.EngineID, Generation: original.Generation, Claimant: original.Claimant}
			builder := tools.BuildxBuilder{OwnerScope: owner, ImageLabels: ciResourceLabels(t)}
			_, err := builder.MaterializeLocalImage(ctx, tools.LocalMaterializationRecipe{Artifact: fixture, Directory: directory, Arguments: []string{"--platform", original.Platform}, Inputs: []string{original.Attempt.Locator}})
			if err != nil {
				t.Fatalf("negative fixture build: %v", err)
			}
			t.Logf("PANDBOX_ENV_NEGATIVE phase=fixture control=%s elapsed=%s", control, time.Since(started).Round(time.Millisecond))
			defer func() {
				cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				if out, err := exec.CommandContext(cleanup, "docker", "image", "rm", tag).CombinedOutput(); err != nil {
					t.Errorf("negative image cleanup: %v %s", err, out)
				}
			}()
			if control == "missing-public-browser" {
				oldArgs := []string{"run", "--rm", "--name", "pandbox-old-browser-smoke-" + original.BuildKey[:12], "--user", "1000:1000", "--env", "PLAYWRIGHT_BROWSERS_PATH=/opt/pandbox/environment/browsers"}
				for key, value := range ciResourceLabels(t) {
					oldArgs = append(oldArgs, "--label", key+"="+value)
				}
				oldArgs = append(oldArgs, "--entrypoint", "/usr/local/bin/node", tag, "-e", `const {chromium}=require("/opt/pandbox/environment/browser/node_modules/playwright");(async()=>{const browser=await chromium.launch({args:["--no-sandbox"]});await browser.close();console.log("old-absolute-smoke-pass")})().catch(error=>{console.error(error);process.exitCode=1})`)
				if out, err := exec.CommandContext(ctx, "docker", oldArgs...).CombinedOutput(); err != nil {
					t.Fatalf("negative control did not retain usable browser package: %v %s", err, out)
				}
			}
			local := e2eLocalImage(t, ctx, tag)
			candidate := original
			candidate.Image = ""
			candidate.Evidence = ""
			attempt := *fixture.Attempt
			attempt.ID = attemptID
			attempt.Locator = tag
			attempt.Candidate = &local
			candidate.Attempt = &attempt
			image, evidence, err := builder.Build(ctx, candidate)
			var failure *tools.ClassifiedError
			expectedCode := "workspace_command_failed"
			if control == "current-verification" {
				expectedCode = "workspace_probe_failed"
			} else if control == "go-cgo-disabled" {
				expectedCode = "workspace_go_cgo_disabled"
			}
			if err == nil || image != "" || evidence != "" || !errors.As(err, &failure) || failure.Code != expectedCode {
				t.Fatalf("negative control did not block publication: image=%s evidence=%s error=%v", image, evidence, err)
			}
			t.Logf("PANDBOX_NEGATIVE_CONTROL_PASS:%s reason=%s elapsed=%s", control, failure.Message, time.Since(started).Round(time.Millisecond))
		})
	}
}

func environmentNodeVersion(p environment.Profile) string {
	for _, tool := range p.Ready.Tools {
		if tool.ID == "node" {
			return tool.Version
		}
	}
	return "base"
}

func projectTarballRequests(t *testing.T, baseURL string) int {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get(baseURL + "/counts")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var counts struct {
		Tarballs int `json:"tarballs"`
	}
	if err = json.NewDecoder(response.Body).Decode(&counts); err != nil {
		t.Fatal(err)
	}
	return counts.Tarballs
}
func runPreparedProjectContract(t *testing.T, ctx context.Context, baseURL, token string, first, second session.Record, runtime *dockerRuntime.Runtime) {
	t.Helper()
	script := `set -eu
test "$(id -u)" = 1000
test "$(cat node_modules/pandbox-download-fixture/installed-uid)" = 1000
test -f /run/pandbox/environment.json
test -f /run/pandbox/environment.md
test ! -w /run/pandbox/environment.json
test "$(stat -c %u /run/pandbox/environment.json)" = 0
node -e 'const fs=require("fs");const c=JSON.parse(fs.readFileSync("/run/pandbox/environment.json"));if(c.preparation.state!=="succeeded"||c.setup_mode!=="npm_ci"||c.setup_directory!=="/workspace/repo"||!c.services.some(s=>s.connection_variable==="MONGO_URL"))throw Error("invalid context");if(!fs.readFileSync(process.env.CODEX_HOME+"/AGENTS.md","utf8").includes("/run/pandbox/environment.md"))throw Error("missing agent context");if(!fs.readFileSync("AGENTS.md","utf8").includes("pandbox-project-instruction-sentinel"))throw Error("repository instructions changed")'
node -e 'const {MongoClient}=require("mongodb");(async()=>{const c=new MongoClient(process.env.MONGO_URL);await c.connect();await c.db().collection("project_setup").insertOne({sandbox:process.env.PANDBOX_SESSION_ID??"first"});await c.close()})().catch(e=>{console.error(e);process.exitCode=1})'
node -e 'const {chromium}=require("playwright");(async()=>{const b=await chromium.launch({headless:true});const p=await b.newPage();await p.setContent("<title>prepared-project</title>");if(await p.title()!=="prepared-project")throw Error("browser mismatch");await b.close()})().catch(e=>{console.error(e);process.exitCode=1})'
printf 'prepared-project-contract-ok\n'
`
	result, err := appRuntime.RunManaged(ctx, runtime, first.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"/bin/bash", "-c", script}, WorkingDir: "/workspace/repo", Timeout: 30 * time.Second})
	if err != nil || result.ExitCode != 0 || !bytes.Contains(result.Stdout, []byte("prepared-project-contract-ok")) {
		t.Fatalf("prepared project managed execution: result=%+v err=%v", result, err)
	}
	// Installed dependency trees remain private, even though npm downloads are shared.
	result, err = appRuntime.RunManaged(ctx, runtime, first.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"/bin/bash", "-c", "printf private-edit > node_modules/pandbox-download-fixture/index.js"}, WorkingDir: "/workspace/repo", Timeout: 10 * time.Second})
	if err != nil || result.ExitCode != 0 {
		t.Fatal(result, err)
	}
	result, err = appRuntime.RunManaged(ctx, runtime, second.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"node", "-e", `if(require('pandbox-download-fixture')!=='download-fixture-ok')throw Error('dependency tree shared')`}, WorkingDir: "/workspace/repo", Timeout: 10 * time.Second})
	if err != nil || result.ExitCode != 0 {
		t.Fatal(result, err)
	}
	// The ordinary PTY receives the same process profile and prepared project.
	var opened struct {
		Terminal terminalDomain.Record `json:"terminal"`
	}
	response := apiRequest(t, baseURL, token, http.MethodPost, "/v1/sessions/"+second.ID+"/terminals", "project-prepared-terminal", map[string]any{"title": "Terminal", "launch_kind": "terminal", "argv": []string{"/bin/bash", "-i"}, "working_dir": "/workspace/repo", "environment": []string{}, "columns": 120, "rows": 32}, http.StatusCreated)
	decodeResponse(t, response, &opened)
	url := "ws" + strings.TrimPrefix(baseURL, "http") + "/v1/terminals/" + opened.Terminal.ID + "/attach?client_id=project-prepared-client&intent=attach&access=control"
	socket, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}}, Subprotocols: []string{terminalSubprotocol}})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.CloseNow()
	waitTerminalReady(t, ctx, socket, "")
	probe := `require('fs').writeFileSync('.pandbox-prepared-check.cjs', "if(require('pandbox-download-fixture')!=='download-fixture-ok')throw Error('private tree');console.log('prepared-terminal-ok')")`
	result, err = appRuntime.RunManaged(ctx, runtime, second.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"node", "-e", probe}, WorkingDir: "/workspace/repo", Timeout: 10 * time.Second})
	if err != nil || result.ExitCode != 0 {
		t.Fatal(result, err)
	}
	if err = socket.Write(ctx, websocket.MessageBinary, []byte("node .pandbox-prepared-check.cjs\n")); err != nil {
		t.Fatal(err)
	}
	waitTerminalText(t, ctx, socket, "prepared-terminal-ok")
}

// Use the very same offline fixture shipped in the image. No test-only PATH,
// compiler, CGO or cache environment repairs are passed to either entry point.
func runEnvironmentGoCommands(t *testing.T, ctx context.Context, baseURL, token string, record session.Record, runtime *dockerRuntime.Runtime, profile environment.Profile, terminal bool) {
	t.Helper()
	if record.SandboxImage != profile.Ready.WorkspaceImage {
		t.Fatal("Sandbox did not consume the selected immutable image")
	}
	script := `set -eu
 test "$(id -u)" = 1000
node -e 'const fs=require("fs");const blocks=fs.readFileSync("/var/log/apt/history.log","utf8").split("\n\n");const b=blocks.find(b=>/^Commandline: apt-get install -y --no-install-recommends build-essential$/m.test(b));if(!b)throw Error("Go prerequisite installation receipt missing");const date=k=>Date.parse(b.match(new RegExp("^"+k+": (.+)$","m"))[1].trim().split(/\s+/).join("T")+"Z");const seconds=(date("End-Date")-date("Start-Date"))/1000;if(!Number.isFinite(seconds)||seconds<0)throw Error("Invalid Go prerequisite receipt");console.log("PANDBOX_GO_PREREQUISITES install_seconds="+seconds+" resolution_seconds=1")'
mkdir -p /workspace/.pandbox-go-contract
 cat >/workspace/.pandbox-go-contract/check.sh <<'GO_CHECK'
#!/bin/bash
set -eu
checks=$(node -e 'const fs=require("fs");console.log(JSON.stringify(JSON.parse(fs.readFileSync("/opt/pandbox/environment/checks.json")).filter(c=>c.id==="go-native-workflow")))')
node /opt/pandbox/runtime/workspace-verify.mjs "$checks"
printf 'go-workspace-command-ok\n'
GO_CHECK
 chmod 0700 /workspace/.pandbox-go-contract/check.sh
 bash -lc /workspace/.pandbox-go-contract/check.sh
`
	started := time.Now()
	result, err := appRuntime.RunManaged(ctx, runtime, record.RuntimeIdentity(), appRuntime.RunRequest{Argv: []string{"/bin/bash", "-ceu", script}, WorkingDir: "/workspace/repo", Timeout: 100 * time.Second})
	if err != nil || result.ExitCode != 0 || !bytes.Contains(result.Stdout, []byte(`"steps":["identity","configuration","compile","run","test","race"]`)) || !bytes.Contains(result.Stdout, []byte("go-workspace-command-ok")) {
		t.Fatalf("native Go managed workflow: exit=%d stdout=%s stderr=%s err=%v", result.ExitCode, result.Stdout, result.Stderr, err)
	}
	var proof tools.WorkspaceVerification
	for _, line := range strings.Split(string(result.Stdout), "\n") {
		if strings.HasPrefix(line, "PANDBOX_WORKSPACE_VERIFICATION=") {
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "PANDBOX_WORKSPACE_VERIFICATION=")), &proof); err != nil {
				t.Fatal(err)
			}
		}
	}
	if proof.ProfileDigest != record.RuntimeProfile.Digest || len(proof.Checks) != 1 || proof.Checks[0].UID != 1000 || proof.Checks[0].Status != "verified" {
		t.Fatalf("Go runtime proof differs from frozen profile: %+v", proof)
	}
	t.Logf("Go user commands duration=%s stderr=%s", time.Since(started), result.Stderr)
	t.Logf("Go prerequisite package-install observation: %s", strings.Split(string(result.Stdout), "\n")[0])
	engine, err := client.New(client.FromEnv)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	prepared, err := engine.ImageInspect(ctx, profile.Ready.WorkspaceImage)
	if err != nil {
		t.Fatal(err)
	}
	base, err := engine.ImageInspect(ctx, profile.Ready.BaseImage)
	if err != nil {
		t.Fatal(err)
	}
	history, err := engine.ImageHistory(ctx, profile.Ready.WorkspaceImage)
	if err != nil {
		t.Fatal(err)
	}
	var prerequisiteBytes int64
	for _, layer := range history.Items {
		if strings.Contains(layer.CreatedBy, "apt-get install -y --no-install-recommends build-essential") {
			prerequisiteBytes += layer.Size
		}
	}
	if prerequisiteBytes <= 0 || prepared.Size <= base.Size {
		t.Fatal("Go prerequisite image-size evidence is absent")
	}
	t.Logf("PANDBOX_GO_IMAGE_SIZE version=%s image_virtual_bytes=%d base_virtual_bytes=%d workspace_virtual_delta_bytes=%d prerequisites_layer_bytes=%d", proof.Checks[0].Version, prepared.Size, base.Size, prepared.Size-base.Size, prerequisiteBytes)

	if terminal {
		response := apiRequest(t, baseURL, token, http.MethodPost, "/v1/sessions/"+record.ID+"/terminals", "go-terminal", map[string]any{"title": "Go native workflow", "columns": 100, "rows": 30}, http.StatusCreated)
		var opened struct {
			Terminal terminalDomain.Record `json:"terminal"`
		}
		decodeResponse(t, response, &opened)
		url := "ws" + strings.TrimPrefix(baseURL, "http") + "/v1/terminals/" + opened.Terminal.ID + "/attach?client_id=go-native&intent=attach&access=control"
		socket, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}}, Subprotocols: []string{terminalSubprotocol}})
		if err != nil {
			t.Fatal(err)
		}
		defer socket.CloseNow()
		waitTerminalReady(t, ctx, socket, "")
		if err := socket.Write(ctx, websocket.MessageBinary, []byte("bash -lc /workspace/.pandbox-go-contract/check.sh\n")); err != nil {
			t.Fatal(err)
		}
		// The managed cold run above populated this Sandbox's private cache. A new
		// fixture still runs all tests (-count=1); a success marker in shell echo is
		// deliberately avoided by sending only the script path.
		waitTerminalText(t, ctx, socket, "go-workspace-command-ok")
		response = apiRequestOneOf(t, baseURL, token, http.MethodDelete, "/v1/terminals/"+opened.Terminal.ID, "go-close", nil, http.StatusOK, http.StatusAccepted, http.StatusNoContent)
		response.Body.Close()
		waitTerminalClosed(t, ctx, baseURL, token, opened.Terminal.ID)
	}
	terminalResult := "not_requested"
	if terminal {
		terminalResult = "passed"
	}
	t.Logf("PANDBOX_GO_WORKSPACE_PASS version=%s uid=1000 managed=passed terminal=%s race=executed", proof.Checks[0].Version, terminalResult)
	t.Logf("PANDBOX_GO_WORKSPACE_RECEIPT version=%s uid=1000 managed=passed terminal=%t race=executed image=%s profile_digest=%s", proof.Checks[0].Version, terminal, record.SandboxImage, proof.ProfileDigest)
}

// Inspect the ordinary worker output: current base and dependency identity must
// survive materialization without a CI-provided parent or private manifest.
func assertEnvironmentDependencyLayers(t *testing.T, ctx context.Context, profile environment.Profile) {
	t.Helper()
	output, err := exec.CommandContext(ctx, "docker", "image", "inspect", profile.Ready.WorkspaceImage).Output()
	if err != nil {
		t.Fatal(err)
	}
	var images []struct {
		ID     string `json:"Id"`
		Size   int64
		RootFS struct{ Layers []string }
		Config struct{ Labels map[string]string }
	}
	if err := json.Unmarshal(output, &images); err != nil || len(images) != 1 {
		t.Fatalf("image inspection failed: %v", err)
	}
	current := images[0]
	if current.Config.Labels["io.pandbox.environment.base-image"] != profile.Ready.BaseImage {
		t.Fatal("assembly lost the current frozen base")
	}
	key := current.Config.Labels["io.pandbox.dependencies.key"]
	if _, err := hex.DecodeString(key); err != nil || len(key) != 64 || key != strings.ToLower(key) {
		t.Fatal("ordinary build lost its canonical dependency identity")
	}
	if len(current.RootFS.Layers) == 0 {
		t.Fatal("materialized workspace has no layers")
	}
	t.Logf("PANDBOX_DEPENDENCY_ASSEMBLY key=%s image=%s current_bytes=%d layers=%d current_base=%s", key, current.ID, current.Size, len(current.RootFS.Layers), profile.Ready.BaseImage)
}
