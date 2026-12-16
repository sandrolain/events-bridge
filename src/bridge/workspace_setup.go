package bridge

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/workspace"
)

func (b *EventsBridge) prepareRunnerWorkspace(ctx context.Context, msg *message.RunnerMessage, neutral bool) error {
	var err error
	if neutral {
		err = b.ensureNeutralWorkspace(ctx, msg)
	} else {
		err = b.ensureWorkspace(ctx, msg)
	}
	if err != nil {
		return fmt.Errorf("create message workspace: %w", err)
	}
	payload, err := msg.GetData()
	if err != nil {
		return fmt.Errorf("read current runner payload: %w", err)
	}
	w := msg.GetWorkspace()
	if err := w.RefreshPayload(payload, payload != nil); err != nil {
		return fmt.Errorf("refresh runner payload: %w", err)
	}
	w.InvalidatePatch()
	return nil
}

func (b *EventsBridge) ensureWorkspace(ctx context.Context, msg *message.RunnerMessage) error {
	return b.ensureWorkspaceMode(ctx, msg, false)
}

func (b *EventsBridge) ensureNeutralWorkspace(ctx context.Context, msg *message.RunnerMessage) error {
	return b.ensureWorkspaceMode(ctx, msg, true)
}

func (b *EventsBridge) ensureWorkspaceMode(ctx context.Context, msg *message.RunnerMessage, neutral bool) error {
	if msg.GetWorkspace() != nil {
		return nil
	}
	metadata, err := msg.GetMetadata()
	if err != nil {
		return fmt.Errorf("read workspace metadata: %w", err)
	}
	var setup workspaceSetup
	if neutral && !hasLegacyRepositoryReference(metadata, b.cfg.Workspace) {
		setup.tempDir, setup.policy, setup.maxSnapshotBytes = workspacePolicy(b.cfg.Workspace)
	} else {
		setup, err = b.resolveWorkspaceSetup(metadata)
		if err != nil {
			return err
		}
	}
	sourceData, err := msg.GetSourceData()
	if err != nil {
		return fmt.Errorf("read original source data for workspace: %w", err)
	}
	payload, err := msg.GetData()
	if err != nil {
		return fmt.Errorf("read current pipeline payload for workspace: %w", err)
	}
	messageID := hex.EncodeToString(msg.GetID())
	audit := func(event workspace.AuditEvent) {
		b.logger.Debug("workspace file operation",
			"messageId", messageID,
			"repositoryId", setup.repositoryID,
			"commit", setup.commitID,
			"operation", event.Operation,
			"path", event.Path,
			"bytes", event.Bytes,
			"error", event.Err,
		)
	}
	var w *workspace.Workspace
	if setup.repositoryID == "" {
		w, err = workspace.NewTemp(setup.tempDir, setup.policy, audit)
	} else {
		w, err = workspace.NewGitSnapshot(ctx, setup.tempDir, setup.repositoryID, setup.repositoryPath, setup.commitID, setup.policy, setup.maxSnapshotBytes, audit)
	}
	if err != nil {
		return err
	}
	if err := attachWorkspaceEventData(w, sourceData); err != nil {
		return errors.Join(err, w.Close())
	}
	if err := attachWorkspaceSourceFiles(w, msg); err != nil {
		return errors.Join(err, w.Close())
	}
	if err := attachWorkspacePayload(w, payload); err != nil {
		return errors.Join(err, w.Close())
	}
	msg.SetWorkspace(w)
	return nil
}

func hasLegacyRepositoryReference(metadata map[string]string, cfg *config.WorkspaceConfig) bool {
	repositoryKey := "git.repository"
	if cfg != nil && cfg.RepositoryMetadataKey != "" {
		repositoryKey = cfg.RepositoryMetadataKey
	}
	repositoryID := metadata[repositoryKey]
	return repositoryID != "" && !strings.Contains(repositoryID, "://")
}

type workspaceSetup struct {
	repositoryID     string
	commitID         string
	repositoryPath   string
	tempDir          string
	maxSnapshotBytes int64
	policy           workspace.Policy
}

func (b *EventsBridge) resolveWorkspaceSetup(metadata map[string]string) (workspaceSetup, error) {
	cfg := b.cfg.Workspace
	repositoryKey, commitKey := "git.repository", "git.commit"
	if cfg != nil {
		if cfg.RepositoryMetadataKey != "" {
			repositoryKey = cfg.RepositoryMetadataKey
		}
		if cfg.CommitMetadataKey != "" {
			commitKey = cfg.CommitMetadataKey
		}
	}
	setup := workspaceSetup{repositoryID: metadata[repositoryKey], commitID: metadata[commitKey]}
	if setup.repositoryID != "" && setup.commitID == "" {
		return workspaceSetup{}, fmt.Errorf("workspace Git context requires both metadata keys %q and %q", repositoryKey, commitKey)
	}
	if setup.repositoryID != "" {
		if cfg == nil || len(cfg.Repositories) == 0 {
			return workspaceSetup{}, fmt.Errorf("workspace repositories are not configured for metadata %q", repositoryKey)
		}
		var ok bool
		setup.repositoryPath, ok = cfg.Repositories[setup.repositoryID]
		if !ok {
			return workspaceSetup{}, fmt.Errorf("message metadata %q identifies unconfigured repository %q", repositoryKey, setup.repositoryID)
		}
	}
	setup.tempDir, setup.policy, setup.maxSnapshotBytes = workspacePolicy(cfg)
	return setup, nil
}

func workspacePolicy(cfg *config.WorkspaceConfig) (string, workspace.Policy, int64) {
	if cfg == nil {
		return "", workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxRead: 1 << 20, MaxWrite: 1 << 20}, 0
	}
	readPaths, writePaths := cfg.ReadPaths, cfg.WritePaths
	if len(readPaths) == 0 {
		readPaths = []string{"."}
	}
	if len(writePaths) == 0 {
		writePaths = []string{"."}
	}
	maxRead, maxWrite := cfg.MaxReadBytes, cfg.MaxWriteBytes
	if maxRead <= 0 {
		maxRead = 1 << 20
	}
	if maxWrite <= 0 {
		maxWrite = 1 << 20
	}
	return cfg.TempDir, workspace.Policy{ReadPaths: readPaths, WritePaths: writePaths, MaxRead: maxRead, MaxWrite: maxWrite, MaxPatch: cfg.MaxPatchBytes}, cfg.MaxSnapshotBytes
}

func attachWorkspaceEventData(w *workspace.Workspace, data []byte) error {
	if data == nil {
		return nil
	}
	if err := w.SetEventData(data); err != nil {
		return fmt.Errorf("attach original source data to workspace: %w", err)
	}
	return nil
}

func attachWorkspaceSourceFiles(w *workspace.Workspace, msg *message.RunnerMessage) error {
	provider, ok := msg.GetOriginal().(message.SourceFilesProvider)
	if !ok {
		return nil
	}
	for _, file := range provider.GetSourceFiles() {
		if err := w.WriteFile(file.Path, file.Data); err != nil {
			return fmt.Errorf("attach source file %q to workspace: %w", file.Path, err)
		}
	}
	return nil
}

func attachWorkspacePayload(w *workspace.Workspace, payload []byte) error {
	if payload == nil {
		return nil
	}
	if err := w.SetPayload(payload); err != nil {
		return fmt.Errorf("attach current pipeline payload to workspace: %w", err)
	}
	return nil
}
