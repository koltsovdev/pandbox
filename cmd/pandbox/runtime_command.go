package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/config"
	appRuntime "github.com/koltsovdev/pandbox/internal/runtime"
	dockerRuntime "github.com/koltsovdev/pandbox/internal/runtime/docker"
	"io"
	"log/slog"
	"time"
)

func runRuntimeVerification(parent context.Context, args []string, getenv config.Getenv, stdout io.Writer) error {
	if len(args) > 0 && args[0] == "verify-local-image" {
		flags := flag.NewFlagSet("verify-local-image", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		installation := flags.String("installation-id", "", "")
		engineID := flags.String("engine-id", "", "")
		imageID := flags.String("image-id", "", "")
		platform := flags.String("platform", "", "")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		identity := artifact.LocalImage{EngineID: *engineID, ImageID: *imageID, Platform: *platform}
		if err := identity.Validate(); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(parent, 30*time.Second)
		defer cancel()
		runtime, err := dockerRuntime.OpenWithMutationContext(ctx, *installation, slog.New(slog.NewJSONHandler(io.Discard, nil)))
		if err != nil {
			return err
		}
		defer runtime.Close()
		if err := runtime.VerifyLocalImage(ctx, identity); err != nil {
			return err
		}
		return json.NewEncoder(stdout).Encode(identity)
	}
	if len(args) != 3 || args[0] != "verify" || args[1] != "--installation-id" || args[2] == "" {
		return errors.New("usage: pandbox runtime verify --installation-id ID")
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	runtime, err := dockerRuntime.OpenWithMutationContext(ctx, args[2], slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		return err
	}
	defer runtime.Close()
	if err := runtime.VerifyCapabilities(ctx, getenv("PANDBOX_SANDBOX_BASE_IMAGE")); err != nil {
		return fmt.Errorf("manager Docker capabilities unavailable (%s): %w", appRuntime.ProvisioningReason(err), err)
	}
	return json.NewEncoder(stdout).Encode(map[string]string{"status": "ready", "installation_id": args[2]})
}
