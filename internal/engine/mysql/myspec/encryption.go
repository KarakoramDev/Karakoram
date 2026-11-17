// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package myspec

// EncryptionRotationRequest designates the sole GR InnoDB executor. A barrier
// request only verifies application; it never rotates any keys.
type EncryptionRotationRequest struct {
	RotateInnoDB       bool   `json:"rotateInnoDB,omitempty"`
	ExpectedServerUUID string `json:"expectedServerUUID,omitempty"`
	BarrierGTID        string `json:"barrierGTID,omitempty"`
}

type EncryptionRotationResponse struct {
	ServerUUID    string `json:"serverUUID"`
	InnoDBRotated bool   `json:"innoDBRotated"`
	GTIDExecuted  string `json:"gtidExecuted,omitempty"`
}
