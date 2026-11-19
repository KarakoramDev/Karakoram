// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

const galeraStartHoldMarker = "galera-start-hold"

type galeraStartHold struct {
	Reason          string    `json:"reason"`
	Position        string    `json:"position,omitempty"`
	SafeToBootstrap bool      `json:"safeToBootstrap"`
	At              time.Time `json:"at"`
}

func readGaleraStartHold(p paths) (*galeraStartHold, error) {
	raw, err := os.ReadFile(filepath.Join(p.root, galeraStartHoldMarker))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var hold galeraStartHold
	if err := json.Unmarshal(raw, &hold); err != nil {
		return nil, err
	}
	return &hold, nil
}

// Only the first applicable cold-start observation may acquire this hold.
// Ordinary Apply retries must not reacquire it after explicit CP admission.
func (e *Runner) checkGaleraStartHold(s myspec.Spec, p paths, pid int) (*galeraStartHold, error) {
	if s.Role != myspec.RoleData || s.Galera == nil {
		return nil, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.startHoldChecked {
		return nil, nil
	}
	if pid != 0 {
		e.startHoldChecked = true
		return nil, nil
	}
	if existing, err := readGaleraStartHold(p); err != nil {
		return nil, err
	} else if existing != nil {
		e.startHoldChecked = true
		return nil, nil
	}
	id, err := readIdentity(p)
	if err != nil {
		return nil, err
	}
	if !id.Initialized {
		e.startHoldChecked = true
		return nil, nil
	}
	hold := galeraStartHold{Reason: "agent-restart", At: time.Now().UTC()}
	raw, err := os.ReadFile(filepath.Join(p.data, "grastate.dat"))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	uuid, seqno := "", ""
	for _, line := range strings.Split(string(raw), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		switch strings.TrimSpace(key) {
		case "uuid":
			uuid = value
		case "seqno":
			seqno = value
		case "safe_to_bootstrap":
			hold.SafeToBootstrap = value == "1"
		}
	}
	history := uuid != "" && uuid != galeraTransferRequiredUUID
	if history {
		if seq, err := strconv.ParseInt(seqno, 10, 64); err == nil && seq >= 0 {
			hold.Position = fmt.Sprintf("%s:%d", uuid, seq)
		}
	}
	if !history {
		raw, err = os.ReadFile(filepath.Join(p.root, "galera-state-uuid"))
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		history = strings.TrimSpace(string(raw)) != ""
	}
	if history {
		if err := durableJSON(filepath.Join(p.root, galeraStartHoldMarker), hold); err != nil {
			return nil, err
		}
	}
	e.startHoldChecked = true
	if !history {
		return nil, nil
	}
	return &hold, nil
}

func clearGaleraStartHold(p paths) error {
	name := filepath.Join(p.root, galeraStartHoldMarker)
	hold, err := readGaleraStartHold(p)
	if err != nil || hold == nil {
		return err
	}
	// Open the parent before unlink so failure to open cannot lose the hold.
	dir, err := os.Open(p.root)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := os.Remove(name); err != nil {
		return err
	}
	if err := dir.Sync(); err != nil {
		// A refused start must retain its admission fence, even if fsync fails.
		if restoreErr := durableJSON(name, hold); restoreErr != nil {
			return fmt.Errorf("clear Galera start hold: %w; restore hold: %v", err, restoreErr)
		}
		return err
	}
	return nil
}

func (h *galeraStartHold) diagnostic() error {
	position := h.Position
	if position == "" {
		position = "unknown"
	}
	return fmt.Errorf("PXC member held stopped after agent restart: awaiting control-plane rejoin admission or full-outage bootstrap; last recorded Galera position %s (safe_to_bootstrap=%t)", position, h.SafeToBootstrap)
}
