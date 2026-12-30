package domain

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
)

type EnvFiles struct {
	PyProject     string `json:"pyproject"`
	UVLock        string `json:"uv_lock"`
	PythonVersion string `json:"python_version,omitempty"`
	Python        string `json:"python,omitempty"`
}

func (f EnvFiles) Hash() string {
	var versionSHA256 string
	if f.PythonVersion != "" {
		versionSHA256 = digestHex([]byte(f.PythonVersion))
	}
	data, err := marshalCanonical(struct {
		Kind    string    `json:"kind"`
		Project string    `json:"pyproject_sha256"`
		Python  string    `json:"python"`
		Version string    `json:"python_version_sha256"`
		Args    [2]string `json:"sync_args"`
		Lock    string    `json:"uv_lock_sha256"`
		V       int       `json:"v"`
	}{"uv", digestHex([]byte(f.PyProject)), f.Python, versionSHA256,
		[2]string{"--frozen", "--no-install-project"}, digestHex([]byte(f.UVLock)), 1}, nil)
	if err != nil {
		panic(err)
	}
	return digestHex(data)
}

// CanonicalJSON sorts object keys at every level while preserving array order and JSON numbers.
func CanonicalJSON(v any) ([]byte, error) {
	// encoding/json already sorts string keys and writes scalars into a pooled buffer.
	return marshalCanonical(v, v)
}

// Structs and custom marshalers may emit unsorted fields or duplicate keys.
func directlyCanonical(v any, depth int) bool {
	// Leave deeply nested or cyclic inputs to the standard encoder's checks.
	if depth > 64 {
		return false
	}
	switch x := v.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr, float32, float64, json.Number, string, []string, map[string]string:
		return true
	case map[string]any:
		for _, value := range x {
			if !directlyCanonical(value, depth+1) {
				return false
			}
		}
	case []any:
		for _, value := range x {
			if !directlyCanonical(value, depth+1) {
				return false
			}
		}
	case []map[string]any:
		for _, row := range x {
			if !directlyCanonical(row, depth+1) {
				return false
			}
		}
	default:
		return false
	}
	return true
}

// Static payload fields are in lexical order. Check the dynamic subtree
// for other encoders and the output for replacement characters, since
// invalid UTF-8 can merge or reorder object keys during decoding.
func marshalCanonical(payload, dynamic any) ([]byte, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if directlyCanonical(dynamic, 0) && !bytes.Contains(data, []byte("�")) && !bytes.Contains(data, []byte(`\ufffd`)) {
		return data, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var document any
	if err := decoder.Decode(&document); err != nil {
		return nil, err
	}
	return json.Marshal(document)
}

type UpstreamBinding struct {
	RunID          string `json:"run_id"`
	ArtifactName   string `json:"artifact_name"`
	ArtifactSHA256 string `json:"artifact_sha256"`
	Alias          string `json:"alias"`
}

type IdempotencyKeyInput struct {
	ExperimentID      string            `json:"experiment_id"`
	VariantKey        string            `json:"variant_key"`
	CodeTreeHash      string            `json:"code_tree_hash"`
	StepName          string            `json:"step_name"`
	MatrixVars        map[string]any    `json:"matrix_vars"`
	ResolvedCommand   []string          `json:"resolved_command"`
	DeclaredEnvHash   string            `json:"declared_env_hash"`
	DatasetManifests  map[string]string `json:"dataset_manifests"`
	BaseWeightsSHA256 map[string]string `json:"base_weights_sha256"`
	UpstreamBindings  []UpstreamBinding `json:"upstream_bindings"`
}

func ComputeIdempotencyKey(in IdempotencyKeyInput) (string, error) {
	if in.MatrixVars == nil {
		in.MatrixVars = map[string]any{}
	}
	if in.ResolvedCommand == nil {
		in.ResolvedCommand = []string{}
	}
	if in.DatasetManifests == nil {
		in.DatasetManifests = map[string]string{}
	}
	if in.BaseWeightsSHA256 == nil {
		in.BaseWeightsSHA256 = map[string]string{}
	}
	if in.UpstreamBindings == nil {
		in.UpstreamBindings = []UpstreamBinding{}
	} else {
		in.UpstreamBindings = slices.Clone(in.UpstreamBindings)
	}
	slices.SortFunc(in.UpstreamBindings, func(a, b UpstreamBinding) int {
		return cmp.Or(
			strings.Compare(a.RunID, b.RunID),
			strings.Compare(a.ArtifactName, b.ArtifactName),
			strings.Compare(a.ArtifactSHA256, b.ArtifactSHA256),
			strings.Compare(a.Alias, b.Alias),
		)
	})
	type binding struct {
		Alias  string `json:"alias"`
		Name   string `json:"artifact_name"`
		SHA256 string `json:"artifact_sha256"`
		RunID  string `json:"run_id"`
	}
	bindings := make([]binding, len(in.UpstreamBindings))
	for i, b := range in.UpstreamBindings {
		bindings[i] = binding{b.Alias, b.ArtifactName, b.ArtifactSHA256, b.RunID}
	}
	payload := struct {
		BaseWeightsSHA256 map[string]string `json:"base_weights_sha256"`
		CodeTreeHash      string            `json:"code_tree_hash"`
		DatasetManifests  map[string]string `json:"dataset_manifests"`
		DeclaredEnvHash   string            `json:"declared_env_hash"`
		ExperimentID      string            `json:"experiment_id"`
		MatrixVars        map[string]any    `json:"matrix_vars"`
		ResolvedCommand   []string          `json:"resolved_command"`
		StepName          string            `json:"step_name"`
		Bindings          []binding         `json:"upstream_bindings"`
		VariantKey        string            `json:"variant_key"`
	}{in.BaseWeightsSHA256, in.CodeTreeHash, in.DatasetManifests, in.DeclaredEnvHash, in.ExperimentID, in.MatrixVars, in.ResolvedCommand, in.StepName, bindings, in.VariantKey}
	digest, err := orderedSHA256(payload, in.MatrixVars)
	if err != nil {
		return "", err
	}
	return "v1:" + digest, nil
}

type FingerprintInput struct {
	CodeTreeHash      string            `json:"code_tree_hash"`
	StepName          string            `json:"step_name,omitempty"`
	Command           []string          `json:"command"`
	MatrixVars        map[string]any    `json:"matrix_vars,omitempty"`
	DeclaredEnvHash   string            `json:"declared_env_hash"`
	DatasetManifests  map[string]string `json:"dataset_manifests"`
	BaseWeightsSHA256 map[string]string `json:"base_weights_sha256"`
	UpstreamSHA256    map[string]string `json:"upstream_sha256,omitempty"`
	IgnoreArgs        []string          `json:"-"`
}

func ComputeFingerprint(in FingerprintInput) (string, error) {
	if in.Command == nil {
		in.Command = []string{}
	}
	if in.DatasetManifests == nil {
		in.DatasetManifests = map[string]string{}
	}
	if in.BaseWeightsSHA256 == nil {
		in.BaseWeightsSHA256 = map[string]string{}
	}
	if len(in.MatrixVars) == 0 {
		in.MatrixVars = nil
	}
	upstream := make(map[string]string, len(in.UpstreamSHA256))
	for alias, sha := range in.UpstreamSHA256 {
		if sha != "" {
			upstream[alias] = sha
		}
	}
	in.Command = FingerprintCommand(in.Command, in.IgnoreArgs)
	payload := struct {
		BaseWeightsSHA256 map[string]string `json:"base_weights_sha256"`
		CodeTreeHash      string            `json:"code_tree_hash"`
		Command           []string          `json:"command"`
		DatasetManifests  map[string]string `json:"dataset_manifests"`
		DeclaredEnvHash   string            `json:"declared_env_hash"`
		MatrixVars        map[string]any    `json:"matrix_vars,omitempty"`
		StepName          string            `json:"step_name,omitempty"`
		UpstreamSHA256    map[string]string `json:"upstream_sha256,omitempty"`
	}{in.BaseWeightsSHA256, in.CodeTreeHash, in.Command, in.DatasetManifests, in.DeclaredEnvHash, in.MatrixVars, in.StepName, upstream}
	return orderedSHA256(payload, in.MatrixVars)
}

// FingerprintCommand returns the command template after applying ignore_args.
// With no filtering the returned slice aliases argv.
func FingerprintCommand(argv, ignoreArgs []string) []string {
	if len(argv) > 1 && len(ignoreArgs) > 0 {
		command := make([]string, 1, len(argv))
		command[0] = argv[0]
		for i := 1; i < len(argv); i++ {
			arg := argv[i]
			if arg == "--" {
				command = append(command, argv[i:]...)
				break
			}
			name, _, inlineValue := strings.Cut(arg, "=")
			if !strings.HasPrefix(name, "-") || name == "-" || !slices.Contains(ignoreArgs, name) {
				command = append(command, arg)
				continue
			}
			if !inlineValue && i+1 < len(argv) && isArgumentValue(argv[i+1]) {
				i++
			}
		}
		return command
	}
	return argv
}

func isArgumentValue(arg string) bool {
	if !strings.HasPrefix(arg, "-") || arg == "-" {
		return true
	}
	_, err := strconv.ParseFloat(arg, 64)
	return err == nil
}

func orderedSHA256(payload any, vars map[string]any) (string, error) {
	data, err := marshalCanonical(payload, vars)
	if err != nil {
		return "", err
	}
	return digestHex(data), nil
}

func digestHex(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}
