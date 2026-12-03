package session

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"strings"
	"time"

	"github.com/abcdlsj/ryn"
)

// FingerprintInput contains all dimensions that pin a resumable provider session.
// Any change in these fields invalidates a stored session so stale credentials,
// models, working directories, isolation modes, or system prompts never cross-talk.
type FingerprintInput struct {
	Provider         ryn.Provider      `json:"provider"`
	CommandPrefix    []string          `json:"command_prefix"`
	Model            string            `json:"model"`
	Effort           string            `json:"effort"`
	WorkDir          string            `json:"workdir"`
	IsolationMode    ryn.IsolationMode `json:"isolation_mode"`
	SystemPromptHash string            `json:"system_prompt_hash"`
}

// HashSystemPrompt returns a deterministic SHA-256 hex digest of prompt,
// or "" if prompt is empty/whitespace.
func HashSystemPrompt(prompt string) string {
	trimmed := strings.TrimSpace(prompt)
	if trimmed == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:])
}

// ComputeFingerprint returns a deterministic SHA-256 hex fingerprint for in.
func ComputeFingerprint(in FingerprintInput) string {
	normalizedCmd := make([]string, 0, len(in.CommandPrefix))
	for _, part := range in.CommandPrefix {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			normalizedCmd = append(normalizedCmd, trimmed)
		}
	}

	workDir := strings.TrimSpace(in.WorkDir)
	if workDir != "" {
		workDir = filepath.Clean(workDir)
	}

	isoMode := in.IsolationMode
	if isoMode == "" {
		isoMode = ryn.IsolationInheritHost
	}

	canonical := FingerprintInput{
		Provider:         in.Provider,
		CommandPrefix:    normalizedCmd,
		Model:            strings.TrimSpace(in.Model),
		Effort:           strings.ToLower(strings.TrimSpace(in.Effort)),
		WorkDir:          workDir,
		IsolationMode:    isoMode,
		SystemPromptHash: strings.TrimSpace(in.SystemPromptHash),
	}

	raw, _ := json.Marshal(canonical)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// FingerprintFromConfig computes a Fingerprint directly from ryn.Config and systemPrompt.
func FingerprintFromConfig(cfg ryn.Config, systemPrompt string) string {
	return ComputeFingerprint(FingerprintInput{
		Provider:         cfg.Provider,
		CommandPrefix:    cfg.Command,
		Model:            cfg.Model,
		Effort:           cfg.Effort,
		WorkDir:          cfg.WorkDir,
		IsolationMode:    cfg.Isolation.EffectiveMode(),
		SystemPromptHash: HashSystemPrompt(systemPrompt),
	})
}

// ResumePolicy controls how ResolveResume handles missing or mismatched stored sessions.
type ResumePolicy string

const (
	// ResumeFallback invalidates mismatched records and signals starting a fresh session.
	ResumeFallback ResumePolicy = "fallback"
	// ResumeStrict returns ErrResumeFailed when no matching stored session exists.
	ResumeStrict ResumePolicy = "strict"
)

// ResumeAction describes the decision made by ResolveResume.
type ResumeAction string

const (
	ResumeActionUse      ResumeAction = "use"
	ResumeActionFresh    ResumeAction = "fresh"
	ResumeActionRecreate ResumeAction = "recreate"
)

// ResumeDecision is the structured outcome of ResolveResume.
type ResumeDecision struct {
	Action            ResumeAction
	ProviderSessionID string
	Reason            string
	Invalidated       bool
}

// ResolveResume inspects store for key and compares its fingerprint against expectedFingerprint.
//
//   - If a matching record exists with a non-empty ProviderSessionID, returns ResumeActionUse.
//   - If no record exists: returns ResumeActionFresh under ResumeFallback, or ErrResumeFailed under ResumeStrict.
//   - If the stored fingerprint does not match: automatically deletes the stale record from store
//     and returns ResumeActionRecreate (with ErrResumeFailed under ResumeStrict).
func ResolveResume(
	store ryn.SessionStore,
	provider ryn.Provider,
	key string,
	expectedFingerprint string,
	policy ResumePolicy,
) (ResumeDecision, error) {
	if policy == "" {
		policy = ResumeFallback
	}
	if store == nil || strings.TrimSpace(key) == "" {
		return ResumeDecision{
			Action: ResumeActionFresh,
			Reason: "session persistence not configured",
		}, nil
	}

	rec, found, err := store.Get(key)
	if err != nil {
		return ResumeDecision{}, ryn.WrapError(ryn.ErrResumeFailed, provider, "resolve_resume", "failed to read session store", err)
	}
	if !found || rec == nil {
		if policy == ResumeStrict {
			return ResumeDecision{
				Action: ResumeActionFresh,
				Reason: "no stored session found",
			}, ryn.NewError(ryn.ErrResumeFailed, provider, "resolve_resume", "no stored session found for strict resume")
		}
		return ResumeDecision{
			Action: ResumeActionFresh,
			Reason: "no stored session found",
		}, nil
	}

	if rec.Fingerprint == expectedFingerprint && strings.TrimSpace(rec.ProviderSessionID) != "" {
		return ResumeDecision{
			Action:            ResumeActionUse,
			ProviderSessionID: rec.ProviderSessionID,
		}, nil
	}

	// Invalidate stale or incomplete record so it is never resumed again.
	if err := store.Delete(key); err != nil {
		return ResumeDecision{}, ryn.WrapError(ryn.ErrResumeFailed, provider, "resolve_resume", "failed to invalidate stale session", err)
	}

	reason := "session fingerprint mismatch; invalidated stale record"
	if strings.TrimSpace(rec.ProviderSessionID) == "" {
		reason = "stored session missing provider_session_id; invalidated record"
	}

	decision := ResumeDecision{
		Action:      ResumeActionRecreate,
		Reason:      reason,
		Invalidated: true,
	}
	if policy == ResumeStrict {
		return decision, ryn.NewError(ryn.ErrResumeFailed, provider, "resolve_resume", reason)
	}
	return decision, nil
}

// Save persists a provider session ID and its fingerprint into store.
func Save(store ryn.SessionStore, key, providerSessionID, fingerprint string) error {
	if store == nil || strings.TrimSpace(key) == "" {
		return nil
	}
	return store.Put(key, ryn.SessionRecord{
		ProviderSessionID: providerSessionID,
		Fingerprint:       fingerprint,
		UpdatedAt:         time.Now().UTC(),
	})
}
