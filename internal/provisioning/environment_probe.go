package provisioning

import (
	"context"

	"github.com/koltsovdev/pandbox/internal/credentials"
	"github.com/koltsovdev/pandbox/internal/repositories"
	"github.com/koltsovdev/pandbox/internal/session"
)

// ProbeGitToken is public fixture data. It is never looked up in the vault.
const ProbeGitToken = "pandbox-environment-probe-fixture"

type EnvironmentProbeCredentials struct {
	Source CredentialSource
}

func (c EnvironmentProbeCredentials) Get(ctx context.Context, owner, provider, name string) ([]byte, error) {
	if owner != session.EnvironmentProbeOwner {
		return c.Source.Get(ctx, owner, provider, name)
	}
	if name == "default" && (provider == repositories.SourceGitHub || provider == repositories.SourceGitLab) {
		return []byte(ProbeGitToken), nil
	}
	return nil, credentials.ErrNotFound
}
