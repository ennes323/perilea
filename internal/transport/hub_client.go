package transport

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
)

type HubClient struct {
	rpc rpcClient
}

func NewHubClient(socketPath string) *HubClient {
	return NewHubClientWithHTTP(unixBaseURL, NewUnixHTTPClient(socketPath, 0))
}

func NewHubClientWithHTTP(baseURL string, client *http.Client) *HubClient {
	return &HubClient{rpc: newRPCClient(baseURL, client)}
}

func (c *HubClient) Health(ctx context.Context) (HubHealthResponse, error) {
	return callJSON[HubHealthResponse](ctx, c.rpc, http.MethodGet, "/v1/health", nil)
}

// RequireCapability fails with domain.ErrPrecondition unless the Hub advertises cap.
// A Hub that omits capabilities counts as lacking every capability.
func (c *HubClient) RequireCapability(ctx context.Context, cap string) error {
	need := "--repo-path"
	switch cap {
	case CapabilityLedgerLifecycle:
		need = "rename, archive, unarchive, delete, and --include-archived"
	case CapabilityArtifactProtection:
		need = "--pin-artifact and artifact pull"
	}
	return RequireCapability(ctx, c, cap, need)
}

type HealthReader interface {
	Health(context.Context) (HubHealthResponse, error)
}

// RequireCapability checks health before a request using the caller's name for the feature.
func RequireCapability(ctx context.Context, client HealthReader, cap, need string) error {
	health, err := client.Health(ctx)
	if err != nil {
		return err
	}
	if !health.HasCapability(cap) {
		return fmt.Errorf("%w: Hub (version %s) does not support %q (required for %s); upgrade the Hub", domain.ErrPrecondition, health.Version, cap, need)
	}
	return nil
}

func (c *HubClient) RegisterNode(ctx context.Context, req RegisterNodeRequest) (domain.Node, error) {
	return callJSON[domain.Node](ctx, c.rpc, http.MethodPost, "/v1/nodes", req)
}

func (c *HubClient) ListNodes(ctx context.Context) ([]domain.Node, error) {
	return callJSON[[]domain.Node](ctx, c.rpc, http.MethodGet, "/v1/nodes", nil)
}

func (c *HubClient) UpsertExperiment(ctx context.Context, req UpsertExperimentRequest) (domain.Experiment, error) {
	return callJSON[domain.Experiment](ctx, c.rpc, http.MethodPost, "/v1/experiments", req)
}

func (c *HubClient) GetExperiment(ctx context.Context, nameOrID string) (domain.Experiment, error) {
	return callJSON[domain.Experiment](ctx, c.rpc, http.MethodGet, "/v1/experiments/"+url.PathEscape(nameOrID), nil)
}

func (c *HubClient) SnapshotVariant(ctx context.Context, req SnapshotVariantRequest) (SnapshotVariantResponse, error) {
	return callJSON[SnapshotVariantResponse](ctx, c.rpc, http.MethodPost, "/v1/variants/snapshot", req)
}

func (c *HubClient) GetVariant(ctx context.Context, experimentName, variantName string) (domain.Variant, error) {
	path := "/v1/experiments/" + url.PathEscape(experimentName) + "/variants/" + url.PathEscape(variantName)
	return callJSON[domain.Variant](ctx, c.rpc, http.MethodGet, path, nil)
}

func (c *HubClient) SubmitRun(ctx context.Context, req SubmitRunRequest) (domain.Run, error) {
	return callJSON[domain.Run](ctx, c.rpc, http.MethodPost, "/v1/runs", req)
}

func (c *HubClient) GetRun(ctx context.Context, runID string) (domain.Run, error) {
	return callJSON[domain.Run](ctx, c.rpc, http.MethodGet, "/v1/runs/"+url.PathEscape(runID), nil)
}

func (c *HubClient) CancelRun(ctx context.Context, runID string, req CancelRequest) (domain.Run, error) {
	return callJSON[domain.Run](ctx, c.rpc, http.MethodPost, "/v1/runs/"+url.PathEscape(runID)+"/cancel", req)
}

func (c *HubClient) GetRunLogs(ctx context.Context, runID string, req LogsTailRequest) (LogsTailResponse, error) {
	return callJSON[LogsTailResponse](ctx, c.rpc, http.MethodGet, logsURL(runID, req), nil)
}

func (c *HubClient) SubmitPlan(ctx context.Context, req SubmitPlanRequest) (SubmitPlanResponse, error) {
	return callJSON[SubmitPlanResponse](ctx, c.rpc, http.MethodPost, "/v1/plans", req)
}

func (c *HubClient) GetPlan(ctx context.Context, planID string) (PlanDetailResponse, error) {
	return callJSON[PlanDetailResponse](ctx, c.rpc, http.MethodGet, "/v1/plans/"+url.PathEscape(planID), nil)
}

func (c *HubClient) ControlPlan(ctx context.Context, req ControlPlanRequest) (ControlPlanResponse, error) {
	return callJSON[ControlPlanResponse](ctx, c.rpc, http.MethodPost, "/v1/control", req)
}

func (c *HubClient) WaitEvent(ctx context.Context, req WaitEventRequest) (WaitEventResponse, error) {
	query := url.Values{}
	if req.AfterSeq != 0 {
		query.Set("after_seq", strconv.FormatInt(req.AfterSeq, 10))
	}
	if req.PlanID != "" {
		query.Set("plan_id", req.PlanID)
	}
	if req.RunID != "" {
		query.Set("run_id", req.RunID)
	}
	if req.ExperimentID != "" {
		query.Set("experiment_id", req.ExperimentID)
	}
	if req.TimeoutSeconds != 0 {
		query.Set("timeout", strconv.Itoa(req.TimeoutSeconds))
	}
	path := "/v1/events/wait"
	if len(query) != 0 {
		path += "?" + query.Encode()
	}
	return callJSON[WaitEventResponse](ctx, c.rpc, http.MethodGet, path, nil)
}

func (c *HubClient) Conclude(ctx context.Context, req ConcludeRequest) (ConcludeResponse, error) {
	return callJSON[ConcludeResponse](ctx, c.rpc, http.MethodPost, "/v1/conclude", req)
}

type ConclusionWriter interface {
	Conclude(context.Context, ConcludeRequest) (ConcludeResponse, error)
}

// ConcludeWithEvidenceCheck checks the recorded axes only after a successful call.
// The CLI compares sets of axes while MCP requires the normalized order.
func ConcludeWithEvidenceCheck(ctx context.Context, client ConclusionWriter, req ConcludeRequest, check func(requested, echoed []string) error) (ConcludeResponse, error) {
	resp, err := client.Conclude(ctx, req)
	if err != nil || req.CompareQuery == nil || len(req.CompareQuery.GroupBy) == 0 {
		return resp, err
	}
	var echoed []string
	if resp.Record != nil && resp.Record.Evidence != nil {
		echoed = resp.Record.Evidence.Query.GroupBy
	}
	if err := check(req.CompareQuery.GroupBy, echoed); err != nil {
		return ConcludeResponse{}, err
	}
	return resp, nil
}

func (c *HubClient) Brief(ctx context.Context, req BriefRequest) (domain.BriefReport, error) {
	query := url.Values{"experiment": {req.ExperimentName}}
	if req.VariantName != "" {
		query.Set("variant", req.VariantName)
	}
	return callJSON[domain.BriefReport](ctx, c.rpc, http.MethodGet, "/v1/brief?"+query.Encode(), nil)
}

func (c *HubClient) ManageLedger(ctx context.Context, req ManageLedgerRequest) (ManageLedgerResponse, error) {
	return callJSON[ManageLedgerResponse](ctx, c.rpc, http.MethodPost, "/v1/ledger/manage", req)
}

func (c *HubClient) ManageNode(ctx context.Context, req ManageNodeRequest) (ManageNodeResponse, error) {
	return callJSON[ManageNodeResponse](ctx, c.rpc, http.MethodPost, "/v1/nodes/manage", req)
}

func (c *HubClient) SyncNode(ctx context.Context, req SyncNodeRequest) (SyncNodeResponse, error) {
	return callJSON[SyncNodeResponse](ctx, c.rpc, http.MethodPost, "/v1/nodes/sync", req)
}

func (c *HubClient) GetStatus(ctx context.Context, req StatusRequest) (domain.StatusSummary, error) {
	query := url.Values{
		"experiment": {req.ExperimentName},
		"plan_id":    {req.PlanID},
		"run_id":     {req.RunID},
	}
	if req.Target != "" {
		query.Set("target", req.Target)
	}
	return callJSON[domain.StatusSummary](ctx, c.rpc, http.MethodGet, "/v1/status?"+query.Encode(), nil)
}

func (c *HubClient) Compare(ctx context.Context, req CompareRequest) (domain.CompareReport, error) {
	report, err := callJSON[domain.CompareReport](ctx, c.rpc, http.MethodPost, "/v1/compare", req)
	if err != nil {
		return report, err
	}
	if req.PlanID != "" && report.PlanID != req.PlanID {
		return domain.CompareReport{}, fmt.Errorf("Hub did not apply requested plan_id %q (possible Hub/CLI version skew)", req.PlanID)
	}
	return report, nil
}

func (c *HubClient) Diff(ctx context.Context, req DiffRequest) (domain.DiffReport, error) {
	return callJSON[domain.DiffReport](ctx, c.rpc, http.MethodPost, "/v1/diff", req)
}

func (c *HubClient) PinArtifact(ctx context.Context, req PinArtifactRequest) (domain.Artifact, error) {
	return callJSON[domain.Artifact](ctx, c.rpc, http.MethodPost, "/v1/artifacts/pin", req)
}

func (c *HubClient) PullArtifact(ctx context.Context, req PullArtifactRequest) (domain.Artifact, error) {
	return callJSON[domain.Artifact](ctx, c.rpc, http.MethodPost, "/v1/artifacts/pull", req)
}

func (c *HubClient) FetchArtifact(ctx context.Context, runID, name string, dst io.Writer) error {
	query := url.Values{"name": {name}}
	path := "/v1/runs/" + url.PathEscape(runID) + "/artifact?" + query.Encode()
	return c.download(ctx, path, dst)
}

type ArtifactFetcher interface {
	FetchArtifact(ctx context.Context, runID, name string, dst io.Writer) error
}

type ArtifactMetadata struct {
	SizeBytes int64
	SHA256    string
}

// FetchArtifactFile replaces target only after a complete transfer. Pass nil for
// metadata to skip hashing and the file size lookup.
func FetchArtifactFile(ctx context.Context, client ArtifactFetcher, runID, name, target string, metadata *ArtifactMetadata) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".perilea-artifact-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())

	var dst io.Writer = file
	var digest hash.Hash
	if metadata != nil {
		digest = sha256.New()
		dst = io.MultiWriter(file, digest)
	}
	err = client.FetchArtifact(ctx, runID, name, dst)
	var info os.FileInfo
	if err == nil && metadata != nil {
		info, err = file.Stat()
	}
	if err := errors.Join(err, file.Close(), ctx.Err()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), target); err != nil {
		return err
	}
	if metadata != nil {
		*metadata = ArtifactMetadata{SizeBytes: info.Size(), SHA256: hex.EncodeToString(digest.Sum(nil))}
	}
	return nil
}

func (c *HubClient) CheckoutRun(ctx context.Context, runID string, dst io.Writer) error {
	return c.download(ctx, "/v1/runs/"+url.PathEscape(runID)+"/checkout", dst)
}

func (c *HubClient) BackupHub(ctx context.Context, dst io.Writer) error {
	return c.download(ctx, "/v1/backup", dst)
}

var (
	ErrUnsafeCheckoutPath       = errors.New("unsafe tar path")
	ErrUnsupportedCheckoutEntry = errors.New("unsupported tar entry")
	checkoutBuffers             = sync.Pool{New: func() any { return new([64 * 1024]byte) }}
)

// ExtractCheckoutTar extracts directories, regular files, and confined relative
// symlinks into an existing directory. It creates files and links exclusively
// and creates links only after it has checked the link graph of the complete archive.
func ExtractCheckoutTar(r io.Reader, dest string) error {
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer root.Close()

	tr := tar.NewReader(checkoutTarStream{bufio.NewReaderSize(r, 256*1024)})
	buf := checkoutBuffers.Get().(*[64 * 1024]byte)
	defer checkoutBuffers.Put(buf)
	tree := domain.NewLinkTree()
	createdDirs := map[string]struct{}{".": {}}
	dirModes := make(map[string]fs.FileMode)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if errors.Is(err, tar.ErrInsecurePath) {
			return fmt.Errorf("%w: %q", ErrUnsafeCheckoutPath, hdr.Name)
		}
		if err != nil {
			return fmt.Errorf("read checkout tar: %w", err)
		}
		// Git archives can include a global PAX comment before any filesystem entries.
		if hdr.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		name := strings.TrimPrefix(hdr.Name, "./")
		if hdr.Typeflag == tar.TypeDir {
			name = strings.TrimSuffix(name, "/")
			if name == "." || hdr.Name == "./" {
				continue
			}
		}
		if !fs.ValidPath(name) || name == "." || !filepath.IsLocal(filepath.FromSlash(name)) {
			return fmt.Errorf("%w: %q", ErrUnsafeCheckoutPath, hdr.Name)
		}
		mode := fs.FileMode(hdr.Mode).Perm()
		local := filepath.FromSlash(name)
		dir := path.Dir(name)
		switch hdr.Typeflag {
		case tar.TypeDir:
			dir = name
			dirModes[name] = mode
			err = tree.AddDir(local)
		case tar.TypeReg:
			err = tree.AddFile(local)
		case tar.TypeSymlink:
			err = tree.AddLink(local, hdr.Linkname)
		default:
			return fmt.Errorf("%w: %q (type %d)", ErrUnsupportedCheckoutEntry, hdr.Name, hdr.Typeflag)
		}
		if err != nil {
			return fmt.Errorf("%w: %w", ErrUnsafeCheckoutPath, err)
		}
		if hdr.Typeflag == tar.TypeSymlink {
			continue
		}
		if err := makeCheckoutDirs(root, filepath.FromSlash(dir), createdDirs); err != nil {
			return fmt.Errorf("extract checkout entry %q: %w", hdr.Name, err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		file, err := root.OpenFile(local, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
		if err != nil {
			return fmt.Errorf("extract checkout entry %q: %w", hdr.Name, err)
		}
		_, err = io.CopyBuffer(struct{ io.Writer }{file}, tr, buf[:])
		if err == nil {
			err = file.Chmod(mode)
		}
		if err := errors.Join(err, file.Close()); err != nil {
			return fmt.Errorf("extract checkout entry %q: %w", hdr.Name, err)
		}
	}

	// Links that already exist in dest take part in the resolution of archive links.
	if err := tree.Check(domain.FSLinkReader(root.FS())); err != nil {
		return fmt.Errorf("%w: %w", ErrUnsupportedCheckoutEntry, err)
	}
	for _, name := range tree.Links() {
		if err := makeCheckoutDirs(root, filepath.Dir(name), createdDirs); err != nil {
			return fmt.Errorf("extract checkout entry %q: %w", name, err)
		}
	}
	if _, err := createCheckoutLinks(root, tree); err != nil {
		return err
	}

	dirs := make([]string, 0, len(dirModes))
	for dir := range dirModes {
		dirs = append(dirs, dir)
	}
	// Apply restricted parent modes after the children have been extracted and chmodded.
	slices.Sort(dirs)
	for i := len(dirs) - 1; i >= 0; i-- {
		dir := dirs[i]
		f, err := root.Open(dir)
		if err != nil {
			return fmt.Errorf("extract checkout entry %q: %w", dir, err)
		}
		if err := errors.Join(f.Chmod(dirModes[dir]), f.Close()); err != nil {
			return fmt.Errorf("extract checkout entry %q: %w", dir, err)
		}
	}
	return nil
}

// makeCheckoutDirs creates the missing components of dir and refuses an
// existing component that is not a directory, so that no write follows a link.
func makeCheckoutDirs(root *os.Root, dir string, created map[string]struct{}) error {
	if _, ok := created[dir]; ok {
		return nil
	}
	var current string
	for part := range strings.SplitSeq(dir, string(filepath.Separator)) {
		current = filepath.Join(current, part)
		if _, ok := created[current]; ok {
			continue
		}
		if err := root.Mkdir(current, 0o755); errors.Is(err, fs.ErrExist) {
			info, err := root.Lstat(current)
			if err != nil {
				return err
			}
			if !info.IsDir() {
				return checkoutConflict(current, info)
			}
		} else if err != nil {
			return err
		}
		created[current] = struct{}{}
	}
	return nil
}

type checkoutTarStream struct{ io.Reader }

func (r checkoutTarStream) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		// Require the end marker, which makes tar.Reader return its own EOF.
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (c *HubClient) RunGC(ctx context.Context, req GCRequest) (domain.GCReport, error) {
	return callJSON[domain.GCReport](ctx, c.rpc, http.MethodPost, "/v1/gc", req)
}

func (c *HubClient) ListRuns(ctx context.Context, req ListRunsRequest) ([]domain.Run, error) {
	query := url.Values{
		"experiment":         {req.ExperimentName},
		"variant":            {req.VariantName},
		"plan_id":            {req.PlanID},
		"scope":              {string(req.Scope)},
		"step":               {req.StepName},
		"include_superseded": {strconv.FormatBool(req.IncludeSuperseded)},
		"include_scratch":    {strconv.FormatBool(req.IncludeScratch)},
		"limit":              {strconv.Itoa(req.Limit)},
	}
	return callJSON[[]domain.Run](ctx, c.rpc, http.MethodGet, "/v1/runs?"+query.Encode(), nil)
}

func (c *HubClient) ListArtifacts(ctx context.Context, runID string) ([]domain.Artifact, error) {
	path := "/v1/runs/" + url.PathEscape(runID) + "/artifacts"
	return callJSON[[]domain.Artifact](ctx, c.rpc, http.MethodGet, path, nil)
}

func (c *HubClient) OpenWorkspace(ctx context.Context, req OpenWorkspaceRequest) (OpenWorkspaceResponse, error) {
	return callJSON[OpenWorkspaceResponse](ctx, c.rpc, http.MethodPost, "/v1/workspaces/open", req)
}

func (c *HubClient) ListWorkspaces(ctx context.Context, experimentName string) (ListWorkspacesResponse, error) {
	query := url.Values{"experiment": {experimentName}}
	return callJSON[ListWorkspacesResponse](ctx, c.rpc, http.MethodGet, "/v1/workspaces?"+query.Encode(), nil)
}

func (c *HubClient) CloseWorkspace(ctx context.Context, req CloseWorkspaceRequest) (CloseWorkspaceResponse, error) {
	return callJSON[CloseWorkspaceResponse](ctx, c.rpc, http.MethodPost, "/v1/workspaces/close", req)
}

func (c *HubClient) download(ctx context.Context, path string, dst io.Writer) error {
	resp, err := c.rpc.request(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = copyStream(dst, resp.Body)
	return err
}
