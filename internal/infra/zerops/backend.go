// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package zerops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/infra"
)

// Backend implements Zerops infrastructure operations. Persistent disk changes must
// target the volume hostname, not the runtime's ephemeral root filesystem.
type Backend struct {
	client                    *Client
	mu                        sync.Mutex
	operationLocks            *sync.Map
	ids                       map[string]string
	cachedAt                  time.Time
	pollInterval, waitTimeout time.Duration
	// retryNow is an optional clock for the terminal-deployment retry cadence.
	retryNow           func() time.Time
	maxInflightDeploys int
}

var _ infra.Backend = (*Backend)(nil)
var _ infra.SubdomainAccess = (*Backend)(nil)
var _ infra.PlatformSnapshotter = (*Backend)(nil)
var hostnamePattern = regexp.MustCompile(`^[a-z][a-z0-9]{0,24}$`)

// Zerops has no receipt CAS. Reconstructed backends in this control-plane
// process share exclusion for the same service, never for unrelated members.
var projectOperationLocks sync.Map

// contextMutex follows the backend's context-aware admission convention: a
// canceled waiter never waits for another request's artifact upload to finish.
type contextMutex struct {
	once sync.Once
	gate chan struct{}
}

func (m *contextMutex) Lock(ctx context.Context) error {
	m.once.Do(func() { m.gate = make(chan struct{}, 1) })
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			m.Unlock()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *contextMutex) Unlock() { <-m.gate }

func (b *Backend) operationLock(id string) *contextMutex {
	if lock, ok := b.operationLocks.Load(id); ok {
		return lock.(*contextMutex)
	}
	lock, _ := b.operationLocks.LoadOrStore(id, &contextMutex{})
	return lock.(*contextMutex)
}

func operationLocks(base, project string) *sync.Map {
	key := base + "\x00" + project
	if locks, ok := projectOperationLocks.Load(key); ok {
		return locks.(*sync.Map)
	}
	locks, _ := projectOperationLocks.LoadOrStore(key, &sync.Map{})
	return locks.(*sync.Map)
}

// New constructs a Zerops backend, using bounded context-cancelable waits for
// secrets and routing. SetEnvSecrets does not restart running database members.
func New(o Options) (*Backend, error) {
	limit, err := deploymentLimit(o.MaxInflightDeploys, os.Getenv("KARAKORAM_ZEROPS_MAX_INFLIGHT_DEPLOYS"))
	if err != nil {
		return nil, err
	}
	c, err := NewClient(o)
	if err != nil {
		return nil, err
	}
	if o.PollInterval <= 0 {
		o.PollInterval = 2 * time.Second
	}
	if o.WaitTimeout <= 0 {
		o.WaitTimeout = 5 * time.Minute
	}
	return &Backend{client: c, operationLocks: operationLocks(c.base, c.project), ids: make(map[string]string), pollInterval: o.PollInterval, waitTimeout: o.WaitTimeout, maxInflightDeploys: limit}, nil
}

// Name returns the infrastructure backend identifier.
func (b *Backend) Name() string { return "zerops" }

// PlatformSnapshot returns the project-wide snapshot shared by backend instances.
func (b *Backend) PlatformSnapshot() *infra.TargetSnapshot { return b.client.snapshot }

// Capabilities reports the optional Zerops platform features.
func (b *Backend) Capabilities() infra.Capabilities { return zeropsCapabilities }

// Layout describes the deployed artifact, volume mounts and runtime user.
func (b *Backend) Layout() infra.Layout { return zeropsLayout }

// SetToken swaps the live client's credential without restarting services.
func (b *Backend) SetToken(token string) { b.client.SetToken(token) }

// SudoMode reports whether the token can read sensitive variables. Karakoram
// never requires it: ownership uses recorded IDs and non-sensitive markers.
func (b *Backend) SudoMode(ctx context.Context) (bool, error) { return b.client.SudoMode(ctx) }

// ValidateProject confirms both project identity and service-list permissions.
func ValidateProject(ctx context.Context, o Options) (*Backend, infra.Project, error) {
	b, err := New(o)
	if err != nil {
		return nil, infra.Project{}, err
	}
	p, err := b.ProjectInfo(ctx)
	if err != nil {
		if IsAuthenticationError(err) {
			return nil, infra.Project{}, fmt.Errorf("zerops: token cannot access the project: %w", err)
		}
		return nil, infra.Project{}, fmt.Errorf("zerops: validate project access: %w", err)
	}
	if p.ID != o.ProjectID {
		return nil, infra.Project{}, &APIError{Code: "accessDenied", Message: "Authenticated project does not match the requested project"}
	}
	if _, err = b.ListServices(ctx, ""); err != nil {
		if IsAuthenticationError(err) {
			return nil, infra.Project{}, fmt.Errorf("zerops: token cannot list project services: %w", err)
		}
		return nil, infra.Project{}, fmt.Errorf("zerops: validate project service access: %w", err)
	}
	return b, p, nil
}

// ProjectInfo returns the project identity and public addresses.
func (b *Backend) ProjectInfo(ctx context.Context) (infra.Project, error) {
	p, err := b.client.ProjectInfo(ctx)
	return infra.Project{ID: p.ID, Name: p.Name, PublicIPv4: p.PublicIPv4, PublicIPv6: p.PublicIPv6}, err
}

// SupportsPublicIP uses a fresh project lookup; neither namespace identity nor
// previously observed addresses can establish current family availability.
func (b *Backend) SupportsPublicIP(ctx context.Context, family string) (bool, error) {
	project, err := b.ProjectInfo(ctx)
	if err != nil {
		return false, err
	}
	switch family {
	case "IPV4":
		return project.PublicIPv4 != "", nil
	case "IPV6":
		return project.PublicIPv6 != "", nil
	default:
		return false, &infra.RejectedError{Message: "zerops: public IP type must be IPV4 or IPV6"}
	}
}
func (b *Backend) invalidate(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.ids, name)
	b.cachedAt = time.Time{}
}
func (b *Backend) refresh(ctx context.Context) ([]ServiceStack, error) {
	list, err := b.client.ListServices(ctx)
	if err != nil {
		return nil, err
	}
	ids := make(map[string]string, len(list))
	for _, s := range list {
		if s.ProjectID != "" && s.ProjectID != b.client.project {
			return nil, errors.New("zerops: service belongs to another project")
		}
		ids[s.Name] = s.ID
	}
	b.mu.Lock()
	b.ids = ids
	b.cachedAt = time.Now()
	b.mu.Unlock()
	return list, nil
}

// maskedValue is how Zerops returns sensitive variables to tokens without
// sudo mode. It is never a value: it only means "not readable".
const maskedValue = "REDACTED"

// ownershipKeys are the only variables GetService exposes.
var ownershipKeys = map[string]bool{"KARAKORAM_OWNER": true, "KARAKORAM_CLUSTER": true, "KARAKORAM_MEMBER": true, "KARAKORAM_AGENT_TOKEN": true, "KARAKORAM_DATA_DIR": true, "KARAKORAM_RELAY_OWNER": true}

func (b *Backend) resolve(ctx context.Context, name string) (*ServiceStack, error) {
	if name == "core" {
		return nil, &infra.RejectedError{Message: "zerops: refusing protected service"}
	}
	if !hostnamePattern.MatchString(name) {
		return nil, &infra.RejectedError{Message: "zerops: invalid service hostname"}
	}
	for range 2 {
		b.mu.Lock()
		id := b.ids[name]
		fresh := time.Since(b.cachedAt) < time.Minute
		b.mu.Unlock()
		if id == "" || !fresh {
			if _, err := b.refresh(ctx); err != nil {
				return nil, err
			}
			b.mu.Lock()
			id = b.ids[name]
			b.mu.Unlock()
		}
		if id == "" {
			return nil, nil
		}
		s, err := b.client.GetService(ctx, id)
		if notFound(err) {
			b.invalidate(name)
			continue
		}
		if err != nil {
			return nil, err
		}
		if s.protected() {
			b.invalidate(name)
			return nil, &infra.RejectedError{Message: "zerops: refusing protected service"}
		}
		if s.Name != name {
			b.invalidate(name)
			continue
		}
		if s.ProjectID != "" && s.ProjectID != b.client.project {
			return nil, errors.New("zerops: service belongs to another project")
		}
		return &s, nil
	}
	return nil, nil
}
func (b *Backend) require(ctx context.Context, name string) (*ServiceStack, error) {
	s, err := b.resolve(ctx, name)
	if err == nil && s == nil {
		err = &classifiedError{cause: fmt.Errorf("zerops: service %s not found", name), class: infra.ErrNotFound}
	}
	return s, err
}
func processOp(p *Process, kind, id string) infra.Op {
	if p == nil {
		return infra.Op{Kind: kind, ServiceID: id}
	}
	return infra.Op{ID: p.ID, Kind: kind, ServiceID: id}
}

// ImportServices builds the no-inline-pipeline import YAML and aggregates all
// returned process IDs. Runtime commands and volumes belong in Deployment.
func (b *Backend) ImportServices(ctx context.Context, specs []infra.ServiceSpec) (infra.Op, error) {
	doc, data, err := buildImport(specs)
	if err != nil {
		return infra.Op{}, err
	}
	if len(specs) == 0 {
		return infra.Op{Kind: "import"}, nil
	}
	receipt := importReceipt(specs)
	if op, recovered, err := b.recoverImport(ctx, specs, receipt); err != nil || recovered {
		return op, err
	}
	if receipt != "" {
		data, err = receiptImportDocument(&doc, receipt)
		if err != nil {
			return infra.Op{}, err
		}
	}
	seen := make(map[string]bool, len(specs))
	for _, s := range specs {
		seen[s.Hostname] = true
	}
	var hostnames, attempts []string
	for _, s := range doc.Services {
		if len(attempts) == 2 {
			hostnames = append(hostnames, "...")
			break
		}
		hostnames = append(hostnames, s.Hostname)
		config := make(map[string]json.RawMessage)
		v := make(map[string]json.RawMessage)
		for key, value := range map[string]any{
			"cpuMode": s.Vertical.CPUMode, "startCpuCoreCount": s.Vertical.StartCPU,
			"minResource": map[string]float64{"cpuCoreCount": s.Vertical.MinCPU, "memoryGBytes": s.Vertical.MinRAM, "diskGBytes": s.Vertical.MinDisk},
			"maxResource": map[string]float64{"cpuCoreCount": s.Vertical.MaxCPU, "memoryGBytes": s.Vertical.MaxRAM, "diskGBytes": s.Vertical.MaxDisk},
		} {
			putJSON(v, key, value)
		}
		// Import omits zero bounds; distinguish them from values sent as zero.
		for _, key := range []string{"minResource", "maxResource"} {
			bounds, _ := decodeObject(v[key])
			for name, value := range bounds {
				if string(value) == "0" {
					delete(bounds, name)
				}
			}
			putJSON(v, key, bounds)
		}
		putJSON(config, "verticalAutoscaling", v)
		h := make(map[string]int)
		if s.MinContainers != 0 {
			h["minContainerCount"] = s.MinContainers
		}
		if s.MaxContainers != 0 {
			h["maxContainerCount"] = s.MaxContainers
		}
		putJSON(config, "horizontalAutoscaling", h)
		attempts = append(attempts, s.Hostname+" "+attemptedResources(config))
	}
	hostname := strings.Join(hostnames, ", ")
	attempted := truncateDiagnostic(strings.Join(attempts, "; "), 384)
	result, err := b.client.ImportServices(ctx, string(data))
	if err != nil {
		if op, recovered, recoveryErr := b.recoverImport(ctx, specs, receipt); recoveryErr == nil && recovered {
			return op, nil
		}
		return infra.Op{}, rejectedUpdate(err, "service import", hostname, attempted)
	}
	var ids []string
	created := make(map[string]string, len(result.ServiceStacks))
	for _, s := range result.ServiceStacks {
		for _, p := range s.Processes {
			if p.ID == "" {
				return infra.Op{}, errors.New("zerops: import returned empty process ID")
			}
			ids = append(ids, p.ID)
		}
		if s.ID != "" && seen[s.Name] {
			created[s.Name] = s.ID
		}
		b.invalidate(s.Name)
	}
	ids = slices.Compact(slices.Sorted(slices.Values(ids)))
	// JSON IDs are durable and unambiguous; no in-memory operation registry needed.
	encoded, _ := json.Marshal(ids)
	op := infra.Op{ID: "multi:" + string(encoded), Kind: "import", Hostname: hostname, AttemptedResources: attempted}
	if len(created) > 0 {
		op.Services = created
	}
	return op, nil
}
func decodeObject(raw json.RawMessage) (map[string]json.RawMessage, error) {
	m := map[string]json.RawMessage{}
	if len(raw) == 0 || string(raw) == "null" {
		return m, nil
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, errors.New("zerops: invalid autoscaling configuration")
	}
	return m, nil
}
func number(m map[string]json.RawMessage, k string) float64 {
	var n float64
	_ = json.Unmarshal(m[k], &n)
	return n
}
func observed(s ServiceStack) infra.Service {
	v, _ := decodeObject(s.CurrentAutoscaling["verticalAutoscaling"])
	low, _ := decodeObject(v["minResource"])
	high, _ := decodeObject(v["maxResource"])
	h, _ := decodeObject(s.CurrentAutoscaling["horizontalAutoscaling"])
	var mode string
	_ = json.Unmarshal(v["cpuMode"], &mode)
	r := infra.Resources{CPUMode: mode, MinCPU: number(low, "cpuCoreCount"), MaxCPU: number(high, "cpuCoreCount"), MinRAM: number(low, "memoryGBytes"), MaxRAM: number(high, "memoryGBytes"), MinDisk: number(low, "diskGBytes"), MaxDisk: number(high, "diskGBytes")}
	if raw := v["startCpuCoreCount"]; len(raw) > 0 && string(raw) != "null" {
		n := number(v, "startCpuCoreCount")
		r.StartCPU = &n
	}
	typ := s.Base
	if typ == "" {
		typ = s.ServiceStackTypeInfo.Version
	}
	kind := infra.KindRuntime
	if strings.HasPrefix(typ, "local-storage") {
		kind = infra.KindVolume
	}
	service := infra.Service{ID: s.ID, Hostname: s.Name, Kind: kind, Status: s.Status, Resources: r, MinContainers: int(number(h, "minContainerCount")), MaxContainers: int(number(h, "maxContainerCount"))}
	if kind == infra.KindRuntime && len(v) > 0 {
		service.Autoscaling = &r
	}
	return service
}

// GetService returns nil when absent, invalidating stale platform IDs as needed.
func (b *Backend) GetService(ctx context.Context, name string) (*infra.Service, error) {
	s, err := b.resolve(ctx, name)
	if err != nil || s == nil {
		return nil, err
	}
	v := observed(*s)
	items, err := b.client.Env(ctx, s.ID)
	if err != nil {
		return nil, err
	}
	v.Ownership = map[string]string{}
	for _, item := range items {
		if !ownershipKeys[item.Key] {
			continue
		}
		// A masked sensitive value is "unreadable", never a value to compare or keep.
		if item.Content == maskedValue {
			v.Masked = true
			continue
		}
		v.Ownership[item.Key] = item.Content
	}
	return &v, nil
}

// GetServiceByID bypasses name inventory: only the recorded stack's classified
// deletion proves absence. Generic HTTP 404s and other missing entities do not.
func (b *Backend) GetServiceByID(ctx context.Context, name, expectedID string) (*infra.Service, error) {
	if expectedID == "" || name == "core" || !hostnamePattern.MatchString(name) {
		return nil, infra.ErrRejected
	}
	s, err := b.client.GetService(ctx, expectedID)
	if err != nil {
		var api *APIError
		if errors.As(err, &api) {
			code, _ := missing(api)
			if code == codeServiceNotFound {
				return nil, nil
			}
		}
		return nil, err
	}
	if s.ID != expectedID || s.Name != name || s.ProjectID != b.client.project || s.protected() {
		return nil, infra.ErrConflict
	}
	v := observed(s)
	return &v, nil
}

// ListServices follows pagination and excludes system services before prefix filtering.
func (b *Backend) ListServices(ctx context.Context, prefix string) ([]infra.Service, error) {
	list, err := b.refresh(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]infra.Service, 0, len(list))
	for _, s := range list {
		if strings.HasPrefix(s.Name, prefix) {
			out = append(out, observed(s))
		}
	}
	return out, nil
}

// DeleteService schedules deletion; an already absent service is a completed no-op.
func (b *Backend) DeleteService(ctx context.Context, name string) (infra.Op, error) {
	s, err := b.resolve(ctx, name)
	if err != nil {
		return infra.Op{}, err
	}
	if s == nil {
		return infra.Op{Kind: "delete"}, nil
	}
	p, err := b.client.DeleteService(ctx, s.ID)
	b.invalidate(name)
	return processOp(&p, "delete", s.ID), err
}

// DeleteServiceByID fences deletion against hostname reuse. Resolve enforces the
// same protected-service refusals as ordinary engine operations.
func (b *Backend) DeleteServiceByID(ctx context.Context, name, expectedID string) (infra.Op, error) {
	s, err := b.resolve(ctx, name)
	if err != nil {
		return infra.Op{}, err
	}
	if s == nil {
		// Project listings intentionally hide protected services. A recorded
		// ID must not turn a hidden system service into an apparent absence.
		if expectedID != "" {
			recorded, err := b.client.GetService(ctx, expectedID)
			if err != nil && !notFound(err) {
				return infra.Op{}, err
			}
			if err == nil && recorded.protected() {
				return infra.Op{}, &infra.RejectedError{Message: "zerops: refusing protected service"}
			}
			if err == nil {
				if recorded.ID != expectedID || recorded.Name != name || (recorded.ProjectID != "" && recorded.ProjectID != b.client.project) {
					return infra.Op{}, &classifiedError{cause: errors.New("zerops: refusing deletion of mismatched service identity"), class: infra.ErrConflict}
				}
				s = &recorded
			}
		}
		if s == nil {
			return infra.Op{Kind: "delete"}, nil
		}
	}
	if expectedID == "" || s.ID != expectedID {
		return infra.Op{}, &classifiedError{cause: errors.New("zerops: refusing deletion of replaced service"), class: infra.ErrConflict}
	}
	p, err := b.client.DeleteService(ctx, s.ID)
	b.invalidate(name)
	return processOp(&p, "delete", s.ID), err
}

// Deploy streams a gzip-tar artifact, spooling only non-seekable readers to a
// private temporary file to supply the fixed Content-Length expected by Zerops.
func (b *Backend) Deploy(ctx context.Context, name string, d infra.Deployment) (infra.Op, error) {
	if err := d.Validate(); err != nil {
		return infra.Op{}, &infra.RejectedError{Message: err.Error()}
	}
	runtimeYAML, err := RenderYAML(name, b.Layout(), d.Artifact.Binary, d.Runtime)
	if err != nil {
		return infra.Op{}, err
	}
	s, err := b.require(ctx, name)
	if err != nil {
		return infra.Op{}, err
	}
	lock := b.operationLock(s.ID)
	if err := lock.Lock(ctx); err != nil {
		return infra.Op{}, err
	}
	defer lock.Unlock()
	var reader io.Reader = d.Artifact.Reader
	var size int64
	if seeker, ok := d.Artifact.Reader.(io.ReadSeeker); ok {
		start, e := seeker.Seek(0, io.SeekCurrent)
		if e != nil {
			return infra.Op{}, e
		}
		end, e := seeker.Seek(0, io.SeekEnd)
		if e != nil {
			return infra.Op{}, e
		}
		if _, e = seeker.Seek(start, io.SeekStart); e != nil {
			return infra.Op{}, e
		}
		size = end - start
	} else {
		f, e := os.CreateTemp("", "karakoram-artifact-*")
		if e != nil {
			return infra.Op{}, e
		}
		defer os.Remove(f.Name())
		defer f.Close()
		size, e = io.Copy(f, contextReader{ctx, d.Artifact.Reader})
		if e != nil {
			return infra.Op{}, e
		}
		if _, e = f.Seek(0, io.SeekStart); e != nil {
			return infra.Op{}, e
		}
		reader = f
	}
	return b.deployWithReceipt(ctx, s, name, d.Artifact.Name, runtimeYAML, reader, size, d.RetryEpoch)
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// SetEnvSecrets waits for user-data operations but deliberately does not restart
// members: engine providers own quorum-safe rolling restarts.
func (b *Backend) SetEnvSecrets(ctx context.Context, name string, kv map[string]string) error {
	return b.setUserData(ctx, name, kv, true)
}

// SetEnvVars writes non-sensitive variables, readable by tokens without sudo
// mode; existing sensitive entries with the same key become non-sensitive.
func (b *Backend) SetEnvVars(ctx context.Context, name string, kv map[string]string) error {
	return b.setUserData(ctx, name, kv, false)
}
func (b *Backend) setUserData(ctx context.Context, name string, kv map[string]string, sensitive bool) error {
	ctx, cancel := context.WithTimeout(ctx, b.waitTimeout)
	defer cancel()
	s, err := b.require(ctx, name)
	if err != nil {
		return err
	}
	items, err := b.client.Env(ctx, s.ID)
	if err != nil {
		return err
	}
	keys := make([]string, 0, len(kv))
	for k := range kv {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		var id string
		unchanged := false
		for _, item := range items {
			if item.Key == key {
				if item.Type != "USER" {
					return &infra.RejectedError{Message: "zerops: cannot replace system environment entry"}
				}
				// Only ownership markers may turn a sensitive entry into a
				// readable one; anything else could publish a secret.
				if item.Sensitive && !sensitive && !convertibleToPlain[key] {
					return &infra.RejectedError{Message: "zerops: refusing to make a sensitive variable readable"}
				}
				id = item.ID
				// A masked value never equals anything: rewrite it.
				unchanged = item.Content != maskedValue && item.Content == kv[key] && item.Sensitive == sensitive
				break
			}
		}
		if unchanged {
			continue
		}
		p, e := b.client.SetUserData(ctx, s.ID, id, key, kv[key], sensitive)
		if e != nil {
			return e
		}
		if e = b.waitOp(ctx, processOp(&p, "secret", s.ID)); e != nil {
			return e
		}
	}
	return nil
}

// convertibleToPlain lists the markers earlier versions stored as sensitive
// variables; they carry no secret and may be rewritten as readable.
var convertibleToPlain = map[string]bool{"KARAKORAM_OWNER": true, "KARAKORAM_RELAY_OWNER": true}

func (b *Backend) lifecycle(ctx context.Context, name, action string) (infra.Op, error) {
	s, err := b.require(ctx, name)
	if err != nil {
		return infra.Op{}, err
	}
	lock := b.operationLock(s.ID)
	if err := lock.Lock(ctx); err != nil {
		return infra.Op{}, err
	}
	defer lock.Unlock()
	return b.lifecycleWithReceipt(ctx, s, action)
}

// Start schedules runtime start.
func (b *Backend) Start(ctx context.Context, name string) (infra.Op, error) {
	return b.lifecycle(ctx, name, "start")
}

// Stop schedules runtime stop.
func (b *Backend) Stop(ctx context.Context, name string) (infra.Op, error) {
	return b.lifecycle(ctx, name, "stop")
}

// Restart schedules runtime restart without replaying the process-creating PUT.
func (b *Backend) Restart(ctx context.Context, name string) (infra.Op, error) {
	return b.lifecycle(ctx, name, "restart")
}

// SetSubdomainAccess schedules public HTTPS routing for a service's HTTP ports.
// Matching state is a completed no-op; returned process IDs survive backend restarts.
func (b *Backend) SetSubdomainAccess(ctx context.Context, name string, enabled bool) (infra.Op, error) {
	s, err := b.require(ctx, name)
	if err != nil {
		return infra.Op{}, err
	}
	kind := "disable-subdomain-access"
	if enabled {
		kind = "enable-subdomain-access"
	}
	if s.SubdomainAccess == enabled {
		return processOp(nil, kind, s.ID), nil
	}
	p, err := b.client.SetSubdomainAccess(ctx, s.ID, enabled)
	return processOp(&p, kind, s.ID), err
}

// SubdomainURLs derives enabled HTTPS URLs from effective ports and project identity.
// Zerops terminates TLS at its public L7 balancer; URLs have no explicit port.
func (b *Backend) SubdomainURLs(ctx context.Context, name string) ([]string, error) {
	s, err := b.require(ctx, name)
	if err != nil {
		return nil, err
	}
	if !s.SubdomainAccess {
		return nil, nil
	}
	count := 0
	for _, p := range s.Ports {
		if p.HTTPSupport || p.Scheme == "http" || p.Scheme == "https" {
			count++
		}
	}
	if count == 0 {
		return nil, nil
	}
	project, err := b.client.ProjectInfo(ctx)
	if err != nil {
		return nil, err
	}
	if project.ZeropsSubdomainHost == "" || s.NestID == "" {
		return nil, errors.New("zerops: missing subdomain routing identity")
	}
	urls := make([]string, 0, count)
	for _, p := range s.Ports {
		if p.HTTPSupport || p.Scheme == "http" || p.Scheme == "https" {
			urls = append(urls, fmt.Sprintf("https://%s-%s-%d.%s.zerops.app", s.Name, project.ZeropsSubdomainHost, p.Port, s.NestID))
		}
	}
	return urls, nil
}
func putJSON(m map[string]json.RawMessage, k string, v any) { m[k], _ = json.Marshal(v) }
func (b *Backend) resources(ctx context.Context, name string, r *infra.Resources, minCount, maxCount *int) (infra.Op, error) {
	s, err := b.require(ctx, name)
	if err != nil {
		return infra.Op{}, err
	}
	lock := b.operationLock(s.ID)
	if err := lock.Lock(ctx); err != nil {
		return infra.Op{}, err
	}
	defer lock.Unlock()
	if len(s.CurrentAutoscaling) == 0 {
		return infra.Op{}, errors.New("zerops: missing current autoscaling configuration")
	}
	config := maps.Clone(s.CurrentAutoscaling)
	v, err := decodeObject(config["verticalAutoscaling"])
	if err != nil {
		return infra.Op{}, err
	}
	low, err := decodeObject(v["minResource"])
	if err != nil {
		return infra.Op{}, err
	}
	high, err := decodeObject(v["maxResource"])
	if err != nil {
		return infra.Op{}, err
	}
	// Effective defaults are not necessarily valid PUT input: free RAM may have
	// unsupported precision, and start CPU may be outside newly requested bounds.
	// Preserve nullable custom values instead of freezing derived defaults.
	if s.CustomAutoscaling != nil {
		custom, e := decodeObject(s.CustomAutoscaling["verticalAutoscaling"])
		if e != nil {
			return infra.Op{}, e
		}
		for _, key := range []string{"minFreeResource", "startCpuCoreCount", "swapEnabled"} {
			if raw := custom[key]; len(raw) != 0 {
				v[key] = raw
			} else {
				v[key] = json.RawMessage("null")
			}
		}
	}
	if r != nil {
		if strings.HasPrefix(s.Base, "local-storage") || strings.HasPrefix(s.ServiceStackTypeInfo.Version, "local-storage") {
			if (r.MinDisk > 0 && r.MinDisk < 5) || (r.MaxDisk > 0 && r.MaxDisk < 5) {
				return infra.Op{}, &infra.RejectedError{Message: "zerops: volume disk bounds must be at least 5 GB"}
			}
		}
		for _, entry := range []struct {
			m map[string]json.RawMessage
			k string
			n float64
		}{{low, "cpuCoreCount", r.MinCPU}, {high, "cpuCoreCount", r.MaxCPU}, {low, "memoryGBytes", r.MinRAM}, {high, "memoryGBytes", r.MaxRAM}, {low, "diskGBytes", r.MinDisk}, {high, "diskGBytes", r.MaxDisk}} {
			if entry.n < 0 {
				return infra.Op{}, &infra.RejectedError{Message: "zerops: negative resource bound"}
			}
			if entry.n > 0 {
				putJSON(entry.m, entry.k, entry.n)
			}
		}
		if r.CPUMode != "" {
			putJSON(v, "cpuMode", r.CPUMode)
		}
		if r.StartCPU != nil {
			putJSON(v, "startCpuCoreCount", *r.StartCPU)
		}
		putJSON(v, "minResource", low)
		putJSON(v, "maxResource", high)
	}
	if (r == nil || r.StartCPU == nil) && len(v["startCpuCoreCount"]) != 0 && string(v["startCpuCoreCount"]) != "null" {
		start := number(v, "startCpuCoreCount")
		clamped := start
		if minCPU := number(low, "cpuCoreCount"); minCPU > 0 && clamped < minCPU {
			clamped = minCPU
		}
		if maxCPU := number(high, "cpuCoreCount"); maxCPU > 0 && clamped > maxCPU {
			clamped = maxCPU
		}
		if clamped != start {
			putJSON(v, "startCpuCoreCount", clamped)
		}
	}
	// Absolute headroom cannot exceed capacity. Reset only conflicting values;
	// percentages remain relative to capacity and need no adjustment.
	free, err := decodeObject(v["minFreeResource"])
	if err != nil {
		return infra.Op{}, err
	}
	freeChanged := false
	for _, key := range []string{"cpuCoreCount", "memoryGBytes"} {
		if capacity := number(high, key); capacity > 0 && number(free, key) > capacity {
			free[key] = json.RawMessage("null")
			freeChanged = true
		}
	}
	if freeChanged {
		putJSON(v, "minFreeResource", free)
	}
	putJSON(config, "verticalAutoscaling", v)
	if minCount != nil {
		h, e := decodeObject(config["horizontalAutoscaling"])
		if e != nil {
			return infra.Op{}, e
		}
		putJSON(h, "minContainerCount", *minCount)
		putJSON(h, "maxContainerCount", *maxCount)
		putJSON(config, "horizontalAutoscaling", h)
	}
	if s.Status == "ACTIVE" && strings.HasPrefix(s.Base, "ubuntu") {
		current, e := decodeObject(s.CurrentAutoscaling["verticalAutoscaling"])
		if e != nil {
			return infra.Op{}, e
		}
		if r == nil || r.CPUMode == "" || string(current["cpuMode"]) == fmt.Sprintf("%q", r.CPUMode) {
			return b.servingAutoscaling(ctx, s, config)
		}
	}
	prior, err := b.receipt(ctx, s.ID)
	if err != nil {
		return infra.Op{}, err
	}
	if prior.Action == "autoscaling" {
		return infra.Op{}, unknownOutcome(prior.Action, prior.Stage)
	}
	p, err := b.client.Autoscaling(ctx, s.ID, config)
	attempted := attemptedResources(config)
	op := processOp(p, "autoscaling", s.ID)
	op.Hostname, op.AttemptedResources = name, attempted
	return op, rejectedUpdate(err, "resource update", name, attempted)
}

// SetResources updates nonzero bounds, CPUMode and explicit StartCPU, preserving
// nullable custom defaults. Preserved start CPU is clamped to the resulting bounds;
// absolute free-resource thresholds exceeding capacity revert to platform defaults.
func (b *Backend) SetResources(ctx context.Context, name string, r infra.Resources) (infra.Op, error) {
	return b.resources(ctx, name, &r, nil, nil)
}

// SetContainerCount updates horizontal bounds while preserving complete vertical
// settings, including platform defaults, free-resource thresholds and swap.
func (b *Backend) SetContainerCount(ctx context.Context, name string, minCount, maxCount int) (infra.Op, error) {
	if minCount < 1 || maxCount < minCount {
		return infra.Op{}, &infra.RejectedError{Message: "zerops: invalid container bounds"}
	}
	return b.resources(ctx, name, nil, &minCount, &maxCount)
}
func routeEqual(a, b PublicPortRouting) bool {
	x, y := slices.Clone(a.FirewallIPRanges), slices.Clone(b.FirewallIPRanges)
	sort.Strings(x)
	sort.Strings(y)
	return a.InternalPort == b.InternalPort && a.PublicIPType == b.PublicIPType && a.PublicPort == b.PublicPort && a.InternalProtocol == b.InternalProtocol && a.FirewallPolicy == b.FirewallPolicy && a.FirewallAllowMyIP == b.FirewallAllowMyIP && slices.Equal(x, y)
}
func (b *Backend) syncRoutes(ctx context.Context) error {
	p, err := b.client.SyncPublicPorts(ctx)
	if err != nil {
		return err
	}
	return b.waitOp(ctx, processOp(&p, "routing", ""))
}

// ListPublicPorts observes every project's route, including services managed by
// other controllers. Staged/deleting routes stay reserved until they disappear.
func (b *Backend) ListPublicPorts(ctx context.Context) ([]infra.PublicPortRoute, error) {
	services, err := getPages[ServiceStack](ctx, b.client, b.client.projectPath("/service-stack"))
	if err != nil {
		return nil, err
	}
	var out []infra.PublicPortRoute
	for _, service := range services {
		routes, err := b.client.PublicPorts(ctx, service.ID)
		if err != nil {
			return nil, err
		}
		for _, route := range routes {
			out = append(out, infra.PublicPortRoute{Hostname: service.Name, PublicPort: infra.PublicPort{Port: route.PublicPort, TargetPort: route.InternalPort, Protocol: route.InternalProtocol, IPType: route.PublicIPType, Allowlist: route.FirewallIPRanges}})
		}
	}
	return out, nil
}

// EnsurePublicPort matches owned service routes by public or internal port,
// replaces changed rules and waits until the desired rule reports isSynced.
func (b *Backend) EnsurePublicPort(ctx context.Context, name string, p infra.PublicPort) error {
	ctx, cancel := context.WithTimeout(ctx, b.waitTimeout)
	defer cancel()
	s, err := b.require(ctx, name)
	if err != nil {
		return err
	}
	protocol := strings.ToLower(p.Protocol)
	if protocol == "" {
		protocol = "tcp"
	}
	if protocol != "tcp" {
		return &infra.RejectedError{Message: "zerops: only TCP public routing supported"}
	}
	ip := p.IPType
	switch ip {
	case "IPV6", "IP_V6":
		ip = "IP_V6"
	case "IPV4", "IP_V4":
		ip = "IP_V4"
	default:
		return &infra.RejectedError{Message: "zerops: public IP type required"}
	}
	if p.Port < 1 || p.Port > 65535 || p.TargetPort < 1 || p.TargetPort > 65535 {
		return &infra.RejectedError{Message: "zerops: invalid public port"}
	}
	wanted := PublicPortRouting{PublicIPType: ip, PublicPort: p.Port, InternalPort: p.TargetPort, InternalProtocol: protocol, FirewallPolicy: "WHITELIST", FirewallIPRanges: slices.Clone(p.Allowlist)}
	if wanted.FirewallIPRanges == nil {
		wanted.FirewallIPRanges = []string{}
	}
	routes, err := b.client.PublicPorts(ctx, s.ID)
	if err != nil {
		return err
	}
	found, needsSync := false, false
	for _, r := range routes {
		if r.InternalPort != p.TargetPort && r.PublicPort != p.Port {
			continue
		}
		if !r.DeleteOnSync && routeEqual(r, wanted) && !found {
			found = true
			needsSync = needsSync || !r.IsSynced
			continue
		}
		if !r.DeleteOnSync {
			if err = b.client.DeletePublicPort(ctx, r.ID); err != nil {
				return err
			}
		}
		needsSync = true
	}
	// Deletions must be activated before a replacement can reserve the same port.
	if needsSync {
		if err = b.syncRoutes(ctx); err != nil {
			return err
		}
	}
	if !found {
		if _, err = b.client.CreatePublicPort(ctx, s.ID, wanted); err != nil {
			return err
		}
		if err = b.syncRoutes(ctx); err != nil {
			return err
		}
	}
	for {
		routes, err = b.client.PublicPorts(ctx, s.ID)
		if err != nil {
			return err
		}
		for _, r := range routes {
			if r.InternalPort == p.TargetPort && !r.DeleteOnSync && r.IsSynced && routeEqual(r, wanted) {
				return nil
			}
		}
		if err = sleep(ctx, b.pollInterval); err != nil {
			return err
		}
	}
}

// DeletePublicPorts removes all service routes and verifies synchronized absence.
func (b *Backend) DeletePublicPorts(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeout(ctx, b.waitTimeout)
	defer cancel()
	s, err := b.resolve(ctx, name)
	if err != nil || s == nil {
		return err
	}
	routes, err := b.client.PublicPorts(ctx, s.ID)
	if err != nil {
		return err
	}
	if len(routes) == 0 {
		return nil
	}
	for _, r := range routes {
		if !r.DeleteOnSync {
			if err = b.client.DeletePublicPort(ctx, r.ID); err != nil {
				return err
			}
		}
	}
	if err = b.syncRoutes(ctx); err != nil {
		return err
	}
	for {
		routes, err = b.client.PublicPorts(ctx, s.ID)
		if err != nil {
			return err
		}
		if len(routes) == 0 {
			return nil
		}
		if err = sleep(ctx, b.pollInterval); err != nil {
			return err
		}
	}
}

// Containers returns all runtime containers; creation may yield empty hostnames.
func (b *Backend) Containers(ctx context.Context, name string) ([]infra.Container, error) {
	s, err := b.require(ctx, name)
	if err != nil {
		return nil, err
	}
	list, err := b.client.Containers(ctx, s.ID)
	if err != nil {
		return nil, err
	}
	out := make([]infra.Container, 0, len(list))
	for _, v := range list {
		out = append(out, infra.Container{ID: v.ID, Hostname: v.Hostname, Status: v.Status, IPv4: v.IPv4, IPv6: v.IPv6})
	}
	return out, nil
}

// Logs returns bounded application logs filtered by timestamp and container.
func (b *Backend) Logs(ctx context.Context, name string, q infra.LogQuery) ([]infra.LogLine, error) {
	s, err := b.require(ctx, name)
	if err != nil {
		return nil, err
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 10000 {
		limit = 10000
	}
	list, err := b.client.Logs(ctx, s.ID, limit)
	if err != nil {
		return nil, err
	}
	out := make([]infra.LogLine, 0, len(list))
	for _, v := range list {
		if !q.Since.IsZero() && v.Timestamp.Before(q.Since) {
			continue
		}
		if q.Container != "" && q.Container != v.Hostname {
			continue
		}
		message := v.Content
		if message == "" {
			message = v.Message
		}
		out = append(out, infra.LogLine{Timestamp: v.Timestamp, Container: v.Hostname, Stream: v.FacilityLabel, Message: message})
	}
	// The log service selects the newest N records with desc=1. Consumers
	// (including stateful credential redaction) need that tail oldest-first.
	// Keep source order for records whose timestamps cannot distinguish them.
	slices.SortStableFunc(out, func(a, b infra.LogLine) int { return a.Timestamp.Compare(b.Timestamp) })
	return out, nil
}

// OpStatus aggregates durable process IDs: only all FINISHED means success;
// FAILED or CANCELED wins even when a sibling process is still running. Zerops
// forgets processes after about a day; an expired process has an unknown
// outcome. Imports then finish as Expired so callers observe the services they
// may have created; any other expired action fails as Expired so the caller's
// bounded retry re-issues it instead of polling a missing process forever.
func (b *Backend) OpStatus(ctx context.Context, op infra.Op) (infra.OpState, error) {
	if op.Kind == "serving-autoscaling" {
		return b.servingAutoscalingStatus(ctx, op)
	}
	if receiptAction(op.Kind) && op.ServiceID != "" {
		lock := b.operationLock(op.ServiceID)
		if err := lock.Lock(ctx); err != nil {
			return infra.OpState{}, err
		}
		defer lock.Unlock()
	}
	if op.ID == "" {
		if receiptAction(op.Kind) && op.ServiceID != "" {
			if err := b.clearAutoscalingFailures(ctx, op.ServiceID); err != nil {
				return infra.OpState{}, err
			}
		}
		return infra.OpState{Done: true, Status: "FINISHED"}, nil
	}
	if strings.HasPrefix(op.ID, "version:") {
		return b.versionStatus(ctx, op)
	}
	if strings.HasPrefix(op.ID, "import-observe:") {
		return b.importedStatus(ctx, op)
	}
	ids := []string{op.ID}
	if strings.HasPrefix(op.ID, "multi:") {
		if err := json.Unmarshal([]byte(strings.TrimPrefix(op.ID, "multi:")), &ids); err != nil {
			return infra.OpState{}, &infra.RejectedError{Message: "zerops: invalid aggregate operation ID"}
		}
	}
	state := infra.OpState{Done: true, Status: "FINISHED"}
	expired := 0
	for _, id := range ids {
		p, err := b.client.GetProcess(ctx, id)
		if processExpired(err) {
			if state, handled, err := b.expiredReceiptStatus(ctx, op); handled {
				return state, err
			}
			expired++
			continue
		}
		if err != nil {
			return infra.OpState{}, err
		}
		if p.ServiceStackID != "" && !slices.Contains(state.ServiceIDs, p.ServiceStackID) {
			state.ServiceIDs = append(state.ServiceIDs, p.ServiceStackID)
		}
		switch p.Status {
		case "FINISHED":
		case "FAILED", "CANCELED":
			msg := p.Status
			if len(p.Error) > 0 && string(p.Error) != "null" {
				b.client.tokenMu.RLock()
				token := b.client.token
				b.client.tokenMu.RUnlock()
				if detail := processErrorSummary(p.Error, token); detail != "" {
					msg = detail
				}
			}
			if op.Kind == "autoscaling" || op.Kind == "import" {
				hostname := op.Hostname
				serviceID := p.ServiceStackID
				if serviceID == "" {
					serviceID = op.ServiceID
				}
				for name, id := range op.Services {
					if id == serviceID {
						hostname = name
						break
					}
				}
				if hostname == "" && serviceID != "" {
					if s, err := b.client.GetService(ctx, serviceID); err == nil && hostnamePattern.MatchString(s.Name) {
						hostname = s.Name
					}
				}
				action := "resource update"
				if op.Kind == "import" {
					action = "service import"
				}
				msg = rejectedUpdateMessage(action, hostname, msg, op.AttemptedResources)
			}
			if err := b.clearReceipt(ctx, op); err != nil {
				return infra.OpState{}, err
			}
			return infra.OpState{Done: true, Failed: true, Status: p.Status, Message: msg}, nil
		default:
			state.Done = false
			state.Status = p.Status
			if op.Kind == "delete" {
				state.Message, err = b.deleteProgress(ctx, op, p)
				if err != nil {
					return state, err
				}
			}
		}
	}
	if expired > 0 {
		state.Expired = true
		if !state.Done {
			return state, nil
		}
		state.Status = "EXPIRED"
		if op.Kind != "import" {
			state.Failed = true
			state.Message = "platform process expired before its outcome was observed; retrying the action"
		}
	}
	if state.Done && !state.Expired {
		if err := b.clearReceipt(ctx, op); err != nil {
			return infra.OpState{}, err
		}
		if receiptAction(op.Kind) {
			if err := b.clearAutoscalingFailures(ctx, op.ServiceID); err != nil {
				return infra.OpState{}, err
			}
		}
	}
	return state, nil
}
func (b *Backend) waitOp(ctx context.Context, op infra.Op) error {
	for attempt := 0; ; attempt++ {
		state, err := b.OpStatus(ctx, op)
		if err != nil {
			return err
		}
		if state.Failed {
			if op.Kind == "autoscaling" || op.Kind == "import" {
				return errors.New(state.Message)
			}
			return errors.New(boundedDiagnostic(fmt.Sprintf("zerops: process %s: %s", state.Status, state.Message)))
		}
		if state.Done {
			return nil
		}
		if err = sleep(ctx, b.waitOpInterval(op, attempt == 0)); err != nil {
			return err
		}
	}
}

func (b *Backend) waitOpInterval(op infra.Op, first bool) time.Duration {
	// Receipt/env writes normally finish in tens of milliseconds. A single
	// early observation avoids imposing deployment-scale latency on every
	// durable checkpoint. Slow writes fall back to the configured cadence;
	// deployment/import/routing polls and platform admission are unchanged.
	if first && (op.Kind == "receipt" || op.Kind == "secret") {
		return min(b.pollInterval, 100*time.Millisecond)
	}
	return b.pollInterval
}
