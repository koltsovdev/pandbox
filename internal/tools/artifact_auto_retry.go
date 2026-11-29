package tools

import (
	"crypto/sha256"
	"encoding/binary"
	"strconv"
	"time"
)

// ArtifactAutoRetryInterval is the minimum spacing between automatic retries
// of a failed workspace candidate. A per-artifact spread keeps candidates that
// failed together (for example after one upstream release) from requeueing at
// the same instant; the existing queue capacity bounds the rest.
const (
	ArtifactAutoRetryInterval = time.Hour
	artifactAutoRetrySpread   = 10 * time.Minute
)

// ArtifactAutoRetryAt reports when a failed artifact may be requeued without
// user action. Cleanup still owning the failed attempt postpones the retry.
func ArtifactAutoRetryAt(a Artifact) (time.Time, bool) {
	// A released artifact is prepared on demand, not by schedule.
	if a.Status != ArtifactFailed || a.CleanupPending || a.Evicted() || a.EvictionRemoving() {
		return time.Time{}, false
	}
	return a.UpdatedAt.Add(ArtifactAutoRetryInterval + artifactAutoRetryOffset(a.BuildKey)), true
}

func artifactAutoRetryOffset(buildKey string) time.Duration {
	digest := sha256.Sum256([]byte(buildKey))
	return time.Duration(binary.BigEndian.Uint64(digest[:8]) % uint64(artifactAutoRetrySpread))
}

// artifactAutoRetryOperation is shared by every profile using the artifact, so
// concurrent reconcilers coalesce on one retry receipt per failed generation.
func artifactAutoRetryOperation(a Artifact) string {
	return "auto-retry:" + a.BuildKey + ":" + strconv.FormatInt(a.Generation, 10)
}
