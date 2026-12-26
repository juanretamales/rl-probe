package archive

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Manifest represents the metadata and signatures of a sealed segment
type Manifest struct {
	SegmentID           string `json:"segment_id"`
	ProbeID             string `json:"probe_id"`
	CreatedAt           string `json:"created_at"`
	ClosedAt            string `json:"closed_at,omitempty"`
	Records             int    `json:"records"`
	PreviousSegmentHash string `json:"previous_segment_hash"`
	ContentSHA256       string `json:"content_sha256"`
	Signature           string `json:"signature"`
}

// Segment represents an active or closed chunk of the audit log
type Segment struct {
	ID                  string
	ProbeID             string
	FilePath            string
	PreviousSegmentHash string
	SecretKey           string
	CreatedAt           time.Time
	Records             int
	file                *os.File
}

// NewSegment creates a new Segment tracker
func NewSegment(probeID, id, filePath, previousHash, secretKey string) *Segment {
	return &Segment{
		ID:                  id,
		ProbeID:             probeID,
		FilePath:            filePath,
		PreviousSegmentHash: previousHash,
		SecretKey:           secretKey,
		CreatedAt:           time.Now().UTC(),
	}
}

// Open opens the active file for appending
func (s *Segment) Open() error {
	f, err := os.OpenFile(s.FilePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	s.file = f
	return nil
}

// WriteEvent writes a raw JSONL event and increments the record counter
func (s *Segment) WriteEvent(eventData []byte) error {
	_, err := s.file.Write(eventData)
	if err != nil {
		return err
	}
	s.Records++
	return nil
}

// CloseAndSeal closes the file, generates hashes and signatures, and creates the manifest
func (s *Segment) CloseAndSeal() (*Manifest, error) {
	if s.file != nil {
		s.file.Close()
	}

	content, err := os.ReadFile(s.FilePath)
	if err != nil {
		return nil, err
	}

	// Calculate Content SHA-256
	hash := sha256.Sum256(content)
	contentHashStr := hex.EncodeToString(hash[:])

	manifest := &Manifest{
		SegmentID:           s.ID,
		ProbeID:             s.ProbeID,
		CreatedAt:           s.CreatedAt.Format(time.RFC3339),
		ClosedAt:            time.Now().UTC().Format(time.RFC3339),
		Records:             s.Records,
		PreviousSegmentHash: s.PreviousSegmentHash,
		ContentSHA256:       contentHashStr,
	}

	// Generate Signature
	// For V1, HMAC-SHA-256 of the manifest (excluding the signature itself)
	sigData := []string{
		manifest.SegmentID,
		manifest.ProbeID,
		manifest.CreatedAt,
		manifest.ClosedAt,
		manifest.PreviousSegmentHash,
		manifest.ContentSHA256,
	}
	
	h := hmac.New(sha256.New, []byte(s.SecretKey))
	h.Write([]byte(strings.Join(sigData, "|")))
	manifest.Signature = "hmac-sha256=" + hex.EncodeToString(h.Sum(nil))

	// Write Manifest File
	manifestData, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}

	dir := filepath.Dir(s.FilePath)
	manifestPath := filepath.Join(dir, "audit-"+s.ID+".manifest.json")
	if err := os.WriteFile(manifestPath, manifestData, 0644); err != nil {
		return nil, err
	}

	return manifest, nil
}
