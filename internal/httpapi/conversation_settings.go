package httpapi

import (
	"errors"
	"net/http"

	"github.com/koltsovdev/pandbox/internal/conversation"
)

// The owner's conversation limits live at /v1/settings/pair: the path and
// the error codes keep the name the setting was introduced with.
func (api conversationAPI) getSettings(w http.ResponseWriter, r *http.Request, ownerID string) {
	settings, err := api.service.Settings(r.Context(), ownerID)
	api.respondSettings(w, r, settings, err)
}

func (api conversationAPI) saveSettings(w http.ResponseWriter, r *http.Request, ownerID string) {
	var input struct {
		Expected int64 `json:"expected_revision"`
		conversation.Settings
	}
	if !decodeJSON(w, r, &input) {
		return
	}
	settings, err := api.service.SaveSettings(r.Context(), ownerID, input.Settings, input.Expected)
	api.respondSettings(w, r, settings, err)
}

func (api conversationAPI) respondSettings(w http.ResponseWriter, r *http.Request, settings conversation.Settings, err error) {
	switch {
	case errors.Is(err, conversation.ErrInvalidInput):
		writeAPIError(w, http.StatusBadRequest, "invalid_pair_settings", "Pair settings are out of range")
	case errors.Is(err, conversation.ErrSettingsConflict):
		writeAPIError(w, http.StatusConflict, "revision_conflict", "Pair settings changed; reload before saving")
	case err != nil:
		logRequestError(r, "pair settings", err)
		writeAPIError(w, http.StatusServiceUnavailable, "pair_settings_unavailable", "Pair settings are unavailable")
	default:
		writeJSON(w, http.StatusOK, map[string]any{"settings": settings, "limits": conversation.SettingsLimits()})
	}
}
