package registry

import (
	"os"
	"slices"
	"testing"

	"github.com/MoeForge/moego/json"
)

func TestCodexPaidModelFallbacksYieldToRemoteCatalog(t *testing.T) {
	original := getModels()
	t.Cleanup(func() {
		modelsCatalogStore.mu.Lock()
		modelsCatalogStore.data = original
		modelsCatalogStore.mu.Unlock()
	})

	var remote map[string][]map[string]any
	if errUnmarshal := json.Unmarshal(embeddedModelsJSON, &remote); errUnmarshal != nil {
		t.Fatalf("decode embedded models: %v", errUnmarshal)
	}
	remote["claude"][0]["display_name"] = "Remote Claude"
	for _, tier := range []string{"codex-free", "codex-team", "codex-plus", "codex-pro"} {
		remote[tier] = slices.DeleteFunc(remote[tier], func(model map[string]any) bool {
			return model["id"] == "gpt-5.5" || model["id"] == "gpt-6.2-sol" || model["id"] == "gpt-6.2-astra" || model["id"] == "gpt-6.3-astra"
		})
		remote[tier] = append(remote[tier], map[string]any{
			"id": "gpt-5.5", "object": "model", "owned_by": "openai", "type": "openai",
			"description": "Remote gpt-5.5",
		})
	}
	remote["codex-pro"] = append(remote["codex-pro"], map[string]any{
		"id": "gpt-6.2-sol", "object": "model", "owned_by": "openai", "type": "openai",
		"description": "Upstream Sol",
	}, map[string]any{
		"id": "gpt-6.3-astra", "object": "model", "owned_by": "openai", "type": "openai",
		"description": "Upstream Astra 6.3",
	})
	data, errMarshal := json.Marshal(remote)
	if errMarshal != nil {
		t.Fatalf("encode remote models: %v", errMarshal)
	}
	if _, errPublish := publishCatalogBytes(data); errPublish != nil {
		t.Fatalf("publish remote models: %v", errPublish)
	}

	if got := GetClaudeModels()[0].DisplayName; got != "Remote Claude" {
		t.Fatalf("Claude display name = %q, want remote change", got)
	}
	if model := LookupStaticModelInfoByChannel("gpt-6.2-astra", "codex"); model == nil {
		t.Fatal("Codex channel lookup omitted the Astra fallback")
	}
	if model := LookupStaticModelInfoByChannel("gpt-6.3-astra", "codex"); model == nil {
		t.Fatal("Codex channel lookup omitted the Astra 6.3 fallback")
	}
	tiers := map[string][]*ModelInfo{
		"free": GetCodexFreeModels(),
		"team": GetCodexTeamModels(),
		"plus": GetCodexPlusModels(),
		"pro":  GetCodexProModels(),
	}
	for tier, models := range tiers {
		byID := make(map[string]*ModelInfo, len(models))
		for _, model := range models {
			if _, exists := byID[model.ID]; exists {
				t.Fatalf("%s: duplicate model %q", tier, model.ID)
			}
			byID[model.ID] = model
		}
		if got := byID["gpt-5.5"]; got == nil || got.Description != "Remote gpt-5.5" {
			t.Fatalf("%s: gpt-5.5 = %+v, want remote change", tier, got)
		}
		sol, astra, astra63 := byID["gpt-6.2-sol"], byID["gpt-6.2-astra"], byID["gpt-6.3-astra"]
		if tier == "free" {
			if sol != nil || astra != nil || astra63 != nil {
				t.Fatalf("free exposes paid models")
			}
			continue
		}
		if sol == nil || astra == nil || astra63 == nil {
			t.Fatalf("%s: paid models missing", tier)
		}
		wantSol := "Latest workhorse model for coding and everyday work."
		if tier == "pro" {
			wantSol = "Upstream Sol"
		}
		if sol.Description != wantSol {
			t.Fatalf("%s: gpt-6.2-sol description = %q, want %q", tier, sol.Description, wantSol)
		}
		if astra.NativeCapabilities == nil || astra.NativeCapabilities.WebSearch == nil ||
			!*astra.NativeCapabilities.WebSearch ||
			!astra.SupportConfigurationUpdate || !slices.Contains(astra.Thinking.Modes, "ultra") {
			t.Fatalf("%s: gpt-6.2-astra lost native metadata: %+v", tier, astra)
		}
		if tier == "pro" {
			if astra63.Description != "Upstream Astra 6.3" {
				t.Fatalf("pro: gpt-6.3-astra description = %q, want upstream", astra63.Description)
			}
			continue
		}
		if astra63.ContextLength != 272000 || astra63.MaxCompletionTokens != 128000 {
			t.Fatalf("%s: gpt-6.3-astra limits = %d/%d, want 272000/128000", tier, astra63.ContextLength, astra63.MaxCompletionTokens)
		}
		for _, modality := range []string{"text", "image", "audio"} {
			if !slices.Contains(astra63.SupportedInputModalities, modality) {
				t.Fatalf("%s: gpt-6.3-astra input modalities = %v, want %q", tier, astra63.SupportedInputModalities, modality)
			}
		}
		if astra63.Thinking == nil || !slices.Equal(astra63.Thinking.Levels, []string{"low", "medium", "high", "xhigh", "max"}) ||
			!slices.Equal(astra63.Thinking.Modes, []string{"ultra", "persistent"}) {
			t.Fatalf("%s: gpt-6.3-astra thinking = %+v, want five levels and both modes", tier, astra63.Thinking)
		}
		if astra63.NativeCapabilities == nil || astra63.NativeCapabilities.WebSearch == nil ||
			!*astra63.NativeCapabilities.WebSearch || !astra63.SupportConfigurationUpdate {
			t.Fatalf("%s: gpt-6.3-astra lost native metadata: %+v", tier, astra63)
		}
	}

	for _, model := range tiers["team"] {
		if model.ID == "gpt-6.2-astra" {
			model.ID = "mutated"
		}
	}
	for _, model := range GetCodexTeamModels() {
		if model.ID == "mutated" {
			t.Fatal("caller mutation reached shared fallback models")
		}
	}
}

func TestCodexClientModelFallbacksYieldToRemoteCatalog(t *testing.T) {
	original, _ := GetCodexClientModelsSnapshot()
	t.Cleanup(func() {
		if _, errRestore := loadCodexClientModelsFromBytes(original, "test cleanup"); errRestore != nil {
			t.Fatalf("restore original catalog: %v", errRestore)
		}
	})

	fallbackData, errRead := os.ReadFile("models/codex_client_model_fallbacks.json")
	if errRead != nil {
		t.Fatalf("read native fallback fixture: %v", errRead)
	}
	var fallbacks []map[string]any
	if errUnmarshal := json.Unmarshal(fallbackData, &fallbacks); errUnmarshal != nil {
		t.Fatalf("decode fallbacks: %v", errUnmarshal)
	}
	fallbackBySlug := make(map[string]map[string]any, len(fallbacks))
	for _, fallback := range fallbacks {
		fallbackBySlug[fallback["slug"].(string)] = fallback
	}
	var embedded struct {
		Models []map[string]any `json:"models"`
	}
	if errUnmarshal := json.Unmarshal(embeddedCodexClientModelsJSON, &embedded); errUnmarshal != nil {
		t.Fatalf("decode embedded catalog: %v", errUnmarshal)
	}
	remoteModels := slices.DeleteFunc(embedded.Models, func(model map[string]any) bool {
		_, isFallback := fallbackBySlug[model["slug"].(string)]
		return isFallback
	})
	for _, model := range remoteModels {
		if model["slug"] == "gpt-5.5" {
			model["description"] = "Remote gpt-5.5"
		}
	}
	load := func(models []map[string]any) ([]byte, uint64) {
		t.Helper()
		data, errMarshal := json.Marshal(map[string]any{"etag": "remote", "models": models})
		if errMarshal != nil {
			t.Fatalf("encode remote catalog: %v", errMarshal)
		}
		if _, errLoad := loadCodexClientModelsFromBytes(data, "test"); errLoad != nil {
			t.Fatalf("load remote catalog: %v", errLoad)
		}
		snapshot, revision := GetCodexClientModelsSnapshot()
		if _, errReload := loadCodexClientModelsFromBytes(data, "test reload"); errReload != nil {
			t.Fatalf("reload remote catalog: %v", errReload)
		}
		reloaded, reloadedRevision := GetCodexClientModelsSnapshot()
		if string(reloaded) != string(snapshot) || reloadedRevision != revision {
			t.Fatalf("identical reload changed snapshot: revision %d -> %d", revision, reloadedRevision)
		}
		return snapshot, revision
	}
	decode := func(snapshot []byte) (map[string]any, []map[string]any) {
		t.Helper()
		var catalog map[string]any
		var payload struct {
			Models []map[string]any `json:"models"`
		}
		if errUnmarshal := json.Unmarshal(snapshot, &catalog); errUnmarshal != nil {
			t.Fatalf("decode snapshot: %v", errUnmarshal)
		}
		if errUnmarshal := json.Unmarshal(snapshot, &payload); errUnmarshal != nil {
			t.Fatalf("decode snapshot models: %v", errUnmarshal)
		}
		return catalog, payload.Models
	}
	bySlug := func(models []map[string]any) map[string]map[string]any {
		t.Helper()
		indexed := make(map[string]map[string]any, len(models))
		for _, model := range models {
			indexed[model["slug"].(string)] = model
		}
		return indexed
	}

	snapshot, revision := load(remoteModels)
	catalog, models := decode(snapshot)
	if catalog["etag"] != "remote" {
		t.Fatalf("top-level field lost: %v", catalog["etag"])
	}
	want := append(append([]map[string]any(nil), remoteModels...), fallbacks...)
	wantData, _ := json.Marshal(want)
	gotData, _ := json.Marshal(models)
	if string(gotData) != string(wantData) {
		t.Fatal("snapshot models are not the remote models followed by every fallback")
	}
	if errValidate := ValidateCodexClientModelsJSON(snapshot); errValidate != nil {
		t.Fatalf("merged snapshot invalid: %v", errValidate)
	}
	for _, slug := range []string{"gpt-6.2-sol", "gpt-6.3-astra"} {
		if !CodexClientModelUsesResponsesLite(slug) {
			t.Fatalf("CodexClientModelUsesResponsesLite omitted merged fallback %s", slug)
		}
	}
	for _, slug := range []string{"gpt-6.2-sol", "gpt-6.2-astra"} {
		levels := CodexClientModelThinkingLevels(slug)
		if !slices.Contains(levels, "ultra") {
			t.Fatalf("CodexClientModelThinkingLevels(%q) = %v, want fallback levels including ultra", slug, levels)
		}
	}
	if levels := CodexClientModelThinkingLevels("gpt-6.3-astra"); !slices.Equal(levels, []string{"low", "medium", "high", "xhigh", "max", "ultra", "persistent"}) {
		t.Fatalf("CodexClientModelThinkingLevels(gpt-6.3-astra) = %v, want all seven levels", levels)
	}

	upstreamSol := testCodexClientModel("gpt-6.2-sol", 1)
	upstreamSol["description"] = "Upstream Sol"
	upstreamAstra63 := testCodexClientModel("gpt-6.3-astra", 2)
	upstreamAstra63["description"] = "Upstream Astra 6.3"
	snapshot, upstreamRevision := load(append(remoteModels, upstreamSol, upstreamAstra63))
	if upstreamRevision == revision {
		t.Fatalf("upstream models did not bump revision %d", revision)
	}
	_, models = decode(snapshot)
	merged := bySlug(models)
	if len(merged) != len(models) {
		t.Fatal("merged catalog contains duplicate slugs")
	}
	if merged["gpt-6.2-sol"]["description"] != "Upstream Sol" {
		t.Fatal("upstream gpt-6.2-sol did not supersede fallback")
	}
	if merged["gpt-6.3-astra"]["description"] != "Upstream Astra 6.3" {
		t.Fatal("upstream gpt-6.3-astra did not supersede fallback")
	}
	if astra := merged["gpt-6.2-astra"]; astra == nil || astra["base_instructions"] != fallbackBySlug["gpt-6.2-astra"]["base_instructions"] {
		t.Fatal("fallback gpt-6.2-astra lost native instructions")
	}
}
