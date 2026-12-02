package sandboxctl

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/instanceenv"
	"github.com/kuasar-sandbox/sandboxer/pkg/memtrace"
	"github.com/kuasar-sandbox/sandboxer/pkg/restore"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
)

// prepare-run is a private runner transport. Only inherited pipes are used;
// there is no public listener on which another tenant can claim an idle VM.
// A runner supplies the image-free RuntimeSpec before entering its idle pool,
// then transfers exactly one normal run command after durable task assignment.
func prepareRunCmd(args []string) int {
	return prepareRunContext(context.Background(), args, nil)
}

func prepareRunContext(parent context.Context, args []string, files *PreparedFiles) int {
	memtrace.Mark("controller_enter")
	fs := flag.NewFlagSet("prepare-run", flag.ContinueOnError)
	stageFD := fs.Int("stage-fd", -1, "private registered-template preparation descriptor")
	specPath := fs.String("spec", "", "host-only RuntimeSpec JSON file")
	inputFD := fs.Int("launch-fd", -1, "inherited one-shot launch JSON pipe")
	cgroupPath := fs.String("cgroup-path", "", "inherited runner cgroup")
	runReadyFD := fs.Int("run-ready-fd", -1, "future task readiness pipe")
	readyFD := fs.Int("prepared-fd", -1, "inherited preparation result pipe")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *specPath == "" || *inputFD < 3 || *readyFD < 3 || *inputFD == *readyFD {
		fmt.Fprintln(os.Stderr, "prepare-run requires spec and distinct inherited launch/prepared descriptors")
		return 2
	}
	if err := validatePreparedDescriptors(*inputFD, *readyFD, *runReadyFD, *cgroupPath); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	var input, ready *os.File
	if files != nil {
		input, ready = files.Input, files.PreparedReady
	} else {
		input = os.NewFile(uintptr(*inputFD), "prepared-launch")
		ready = os.NewFile(uintptr(*readyFD), "prepared-ready")
	}
	defer input.Close()
	defer ready.Close()
	if *stageFD >= 0 {
		if files == nil && *stageFD != 7 {
			fmt.Fprintln(os.Stderr, "invalid stage descriptor")
			return 2
		}
		syscall.CloseOnExec(*stageFD)
	}
	// Descriptors are process-private capabilities, never inherited by CH.
	syscall.CloseOnExec(*inputFD)
	syscall.CloseOnExec(*readyFD)
	raw, err := os.ReadFile(*specPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var spec sandbox.RuntimeSpec
	if err = decodePreparedJSON(strings.NewReader(string(raw)), &spec); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if spec.SandboxID == "" || len(spec.Disks) == 0 || !spec.Disks[0].LateBindBase || spec.CurrentRun != nil {
		fmt.Fprintln(os.Stderr, "prepare-run requires a fresh image-independent runtime identity")
		return 2
	}
	memtrace.Mark("spec_decoded")
	var inheritedCgroup *os.File
	if *runReadyFD >= 3 {
		syscall.CloseOnExec(*runReadyFD)
	}
	if *cgroupPath != "" {
		var resolved string
		var inherited *os.File
		var err error
		if files != nil {
			inherited = files.Cgroup
			resolved, err = validateCgroupFile(inherited)
		} else {
			resolved, inherited, err = resolveCgroupPathArg(*cgroupPath)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		if inherited == nil {
			fmt.Fprintln(os.Stderr, "prepared cgroup must be inherited")
			return 2
		}
		inheritedCgroup = inherited
		defer inherited.Close()
		spec.Resources.Control.CgroupPath = resolved
		spec.Resources.Control.CgroupFD = int(inherited.Fd())
	}
	ctx, cancel := context.WithCancel(parent)
	if !instanceenv.Scoped(parent) {
		cancel()
		ctx, cancel = signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	}
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = input.Close() })
	defer stop()
	// The first immutable catalog read used to begin only after KVM was ready.
	// Like independent old-fork preparation work, overlap it with KVM creation;
	// neither side can advertise Ready without the normal final durable staging.
	var firstSource *slotCatalogSource
	if spec.RestoreOnly && files != nil && len(files.Catalogs) > 0 {
		source := prepareFirstSlotSource(ctx, files.Catalogs[0], spec.Network.MAC, len(files.Catalogs))
		firstSource = &source
		defer func() {
			if firstSource.close != nil {
				firstSource.close()
			}
		}()
	}
	var vm *sandbox.Runtime
	var restored *sandbox.PreparedRestore
	if spec.RestoreOnly {
		restored, err = sandbox.PrepareRestore(ctx, spec)
	} else {
		vm, err = sandbox.StartRuntime(ctx, spec)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if restored != nil {
		defer restored.Close()
	} else {
		defer vm.Close()
	}
	memtrace.Mark("kvm_prepared")
	var entries []slotCatalogEntry
	if files != nil && files.Catalogs != nil {
		entries, err = prepareSlotCatalogValuesWithFirst(ctx, files.Catalogs, spec, restored, firstSource)
		files.Catalogs = nil
	} else if files != nil {
		entries, err = prepareSlotCatalogsFile(ctx, files.Stages, spec, restored)
	} else {
		entries, err = prepareSlotCatalogs(ctx, *stageFD, spec, restored)
	}
	var runReady *os.File
	if files != nil {
		runReady = files.RunReady
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() {
		for _, entry := range entries {
			if entry.close != nil {
				entry.close()
			}
		}
	}()
	memtrace.Mark("catalogs_prepared")
	// Keep the authenticated plans, but return transient decoding/build buffers
	// before the slot becomes eligible for a request. No guest work is run here.
	if !instanceenv.Shared(ctx) {
		debug.FreeOSMemory()
	}
	memtrace.Mark("controller_after_gc")
	if _, err = io.WriteString(ready, "runtime_ready\n"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err = ready.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var launch preparedLaunch
	decoder := json.NewDecoder(io.LimitReader(input, (2<<20)+1))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&launch); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var sources *restore.PreparedSources
	if launch.Source != nil {
		if restored == nil || len(launch.Args) != 0 || validatePreparedLaunch(preparedLaunch{Args: []string{"source"}, Env: launch.Env}) != nil {
			fmt.Fprintln(os.Stderr, "invalid prepared source request")
			return 2
		}
		ctx, err = instanceenv.With(ctx, launch.Env)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}

		var candidates []*restore.PreparedSources
		for _, entry := range entries {
			candidates = append(candidates, entry.source)
		}
		sources, closeSource, sourceErr := prepareAssignedSourcesUsing(ctx, *launch.Source, candidates, nil, restored.PreparedNetworkMAC())
		if sourceErr != nil {
			fmt.Fprintln(os.Stderr, sourceErr)
			return 1
		}
		defer closeSource()
		for i := range entries {
			if entries[i].source != sources {
				entries[i].close()
				// Close releases handles, but the enclosing deferred cleanup
				// otherwise retains the source metadata for the VM's lifetime.
				entries[i] = slotCatalogEntry{}
			}
		}
		// Keep the source owner alive through the assigned runtime; the second
		// message is still required before any restore or writable disk creation.
		return finishPreparedSourceLaunch(ctx, runReady, decoder, vm, restored, sources, inheritedCgroup)
	}
	for _, entry := range entries {
		entry.close()
	}
	entries = nil
	return finishPreparedLaunch(ctx, runReady, decoder, launch, vm, restored, sources, inheritedCgroup)
}

func finishPreparedSourceLaunch(ctx context.Context, runReady *os.File, decoder *json.Decoder, vm *sandbox.Runtime, restored *sandbox.PreparedRestore, sources *restore.PreparedSources, inheritedCgroup *os.File) int {
	var launch preparedLaunch
	if err := decoder.Decode(&launch); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return finishPreparedLaunch(ctx, runReady, decoder, launch, vm, restored, sources, inheritedCgroup)
}

func finishPreparedLaunch(ctx context.Context, runReady *os.File, decoder *json.Decoder, launch preparedLaunch, vm *sandbox.Runtime, restored *sandbox.PreparedRestore, sources *restore.PreparedSources, inheritedCgroup *os.File) int {
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF || decoder.InputOffset() > 2<<20 || launch.Source != nil {
		fmt.Fprintln(os.Stderr, "invalid final prepared launch framing")
		return 2
	}
	if err := validatePreparedLaunch(launch); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	// One runner owns one VM for its entire life. Apply the authoritative task
	// environment only after assignment; idle slots contain no tenant secrets.
	var err error
	ctx, err = instanceenv.With(ctx, launch.Env)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}

	if handoff := restore.SourceHandoff(ctx); handoff != nil {
		if !instanceenv.Shared(ctx) {
			fmt.Fprintln(os.Stderr, "source handoff requires shared owner")
			return 2
		}
		select {
		case assigned := <-handoff:
			if assigned != nil {
				if sources != nil {
					fmt.Fprintln(os.Stderr, "ambiguous source capability")
					return 2
				}
				sources = assigned
			}
		case <-ctx.Done():
			return 1
		}
	}
	if inheritedCgroup != nil {
		return runCmdPreparedSourceContext(ctx, runReady, launch.Args, vm, restored, sources, inheritedCgroup)
	}
	return runCmdPreparedSourceContext(ctx, runReady, launch.Args, vm, restored, sources)
}

type preparedLaunch struct {
	Source *preparedSourceRequest `json:"source,omitempty"`
	Args   []string               `json:"args"`
	Env    []string               `json:"env"`
}

type preparedSourceRequest struct {
	stageFiles      map[string]restore.StageFileVersion
	shareCandidates bool
	Ref             string            `json:"ref"`
	SandboxHint     string            `json:"sandbox_hint,omitempty"`
	Locations       map[string]string `json:"locations"`
	ManifestConfig  string            `json:"manifest_config"`
}

func prepareAssignedSources(ctx context.Context, req preparedSourceRequest, networkMAC ...string) (*restore.PreparedSources, func(), error) {
	return prepareAssignedSourcesUsing(ctx, req, nil, nil, networkMAC...)
}

func prepareAssignedSourcesUsing(ctx context.Context, req preparedSourceRequest, candidates []*restore.PreparedSources, keyFn ingest.CustomerKeyFunc, networkMAC ...string) (*restore.PreparedSources, func(), error) {
	ref, err := manifest.ParseRef(req.Ref)
	if err != nil || ref.Scheme != manifest.RefSchemeFile {
		return nil, nil, errors.New("source preparation requires a local file reference")
	}
	locations := config.RefLocations{}
	for name, uri := range req.Locations {
		if err := locations.Set(name + "=" + uri); err != nil {
			return nil, nil, err
		}
	}
	path, err := locations.ResolveFile(ref, "")
	if err != nil {
		return nil, nil, err
	}
	// Relative legacy roots keep normal final-command resolution. The early
	// reader must not reinterpret them using the idle holder's working directory.
	if !filepath.IsAbs(path) {
		return nil, func() {}, nil
	}
	cfg, err := instanceenv.ManifestConfig(ctx, req.ManifestConfig)
	if err != nil && !errors.Is(err, manifest.ErrConfigNotProvided) {
		return nil, nil, err
	}
	var storage *artifact.ProcessStorage
	if keyFn == nil {
		storage, err = artifact.NewProcessStorageWithCustomerKey(cfg, instanceenv.CustomerKey(ctx, cfg))
	} else {
		storage, err = artifact.NewProcessStorageWithCustomerKey(cfg, keyFn)
	}
	if err != nil {
		return nil, nil, err
	}
	canonical := ""
	if ref.Location != "" || ref.Digest != "" {
		canonical = ref.String()
	}
	opts := restore.Options{SnapshotPath: path, SnapshotRef: canonical, SandboxRefHint: req.SandboxHint, RefLocations: locations, ManifestCfg: cfg,
		CandidateVersions: sharedCandidateVersions(req),
		Fetcher:           storage.Fetcher(), CustomerKeyFn: storage.CustomerKeyFunc(), LocalCodec: storage.LocalCodec(), LocalRequired: storage.LocalRequired()}
	for _, candidate := range candidates {
		match, matchErr := candidate.Matches(opts)
		if matchErr != nil {
			storage.Close()
			return nil, nil, matchErr
		}
		if match {
			return candidate, func() { storage.Close() }, nil
		}
	}
	sources, err := restore.PrepareSources(ctx, opts, networkMAC...)
	if err != nil {
		storage.Close()
		return nil, nil, err
	}
	return sources, func() { sources.Close(); storage.Close() }, nil
}

func validatePreparedLaunch(in preparedLaunch) error {
	if len(in.Args) == 0 {
		return errors.New("prepared launch requires run arguments")
	}
	seen := map[string]bool{}
	for _, item := range in.Env {
		key, value, ok := strings.Cut(item, "=")
		if !ok || key == "" || strings.ContainsRune(key, 0) || strings.ContainsRune(value, 0) || seen[key] {
			return errors.New("invalid or duplicate prepared environment key")
		}
		seen[key] = true
	}
	return nil
}
func decodePreparedJSON(r io.Reader, out any) error {
	dec := json.NewDecoder(io.LimitReader(r, (1<<20)+1))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("prepared transport requires exactly one JSON document")
	}
	if dec.InputOffset() > 1<<20 {
		return errors.New("prepared transport exceeds 1 MiB")
	}
	return nil
}

// Reject aliases before wrapping descriptors in os.File: each capability has
// exactly one owner and may be closed independently during runner teardown.
func validatePreparedDescriptors(launch, prepared, task int, cgroup string) error {
	descriptors := []int{launch, prepared}
	if task != -1 {
		descriptors = append(descriptors, task)
	}
	if cgroup != "" {
		raw, ok := strings.CutPrefix(cgroup, "fd=")
		fd, err := strconv.Atoi(raw)
		if !ok || err != nil {
			return errors.New("prepared cgroup must be an inherited descriptor")
		}
		descriptors = append(descriptors, fd)
	}
	seen := map[int]bool{}
	for _, fd := range descriptors {
		if fd < 3 || seen[fd] {
			return errors.New("prepared descriptors must be distinct and at least 3")
		}
		seen[fd] = true
	}
	return nil
}

// A single candidate already has a bounded O(slots) private plan. Keep its
// fully prepared handoff; late binding is useful when catalog entries multiply
// the private writer count. This decision depends on catalog cardinality only.
func sharedCandidateVersions(req preparedSourceRequest) map[string]restore.StageFileVersion {
	if req.shareCandidates {
		return req.stageFiles
	}
	return nil
}
