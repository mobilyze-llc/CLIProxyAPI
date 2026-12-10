package registry

import (
	"reflect"
	"testing"
)

func TestGetAgyPoolModels(t *testing.T) {
	want := map[string]struct {
		levels      []string
		outputLimit int
	}{
		"gemini-4-hydrogen": {[]string{"low", "medium", "high", "xhigh"}, 65536},
		"gemini-4-neon":     {[]string{"low", "medium", "high", "xhigh"}, 262144},
		"gemini-4-carbon":   {[]string{"low", "medium", "high"}, 65536},
	}
	models := map[string]*ModelInfo{}
	for _, model := range GetAgyPoolModels() {
		if _, duplicate := models[model.ID]; duplicate {
			t.Fatalf("duplicate model %s", model.ID)
		}
		models[model.ID] = model
	}
	count := 0
	for family, spec := range want {
		base := models[family]
		if base == nil || base.Thinking == nil || !reflect.DeepEqual(base.Thinking.Levels, spec.levels) {
			t.Fatalf("%s base model = %+v, want thinking levels %v", family, base, spec.levels)
		}
		ids := []string{family}
		for _, level := range spec.levels {
			variant := models[family+"-"+level]
			if variant == nil {
				t.Fatalf("missing %s-%s", family, level)
			}
			if variant.Thinking != nil {
				t.Fatalf("%s carries thinking levels %v", variant.ID, variant.Thinking.Levels)
			}
			ids = append(ids, variant.ID)
		}
		for _, id := range ids {
			model := models[id]
			if model.OutputTokenLimit != spec.outputLimit || model.InputTokenLimit != 1048576 {
				t.Fatalf("%s limits = %d in / %d out, want 1048576 / %d", id, model.InputTokenLimit, model.OutputTokenLimit, spec.outputLimit)
			}
			if model.Type != "gemini" || model.Name != "models/"+id {
				t.Fatalf("%s type/name = %s / %s", id, model.Type, model.Name)
			}
		}
		count += len(ids)
	}
	for _, id := range []string{"gemini-3.1-flash-image", "gemini-nano-banana-2.1", "gemini-3-pro-image-preview", "gemini-nano-banana-3"} {
		model := models[id]
		if model == nil {
			t.Fatalf("missing %s", id)
		}
		if model.Thinking != nil || !reflect.DeepEqual(model.SupportedOutputModalities, []string{"IMAGE"}) {
			t.Fatalf("%s thinking/output = %v / %v, want nil / [IMAGE]", id, model.Thinking, model.SupportedOutputModalities)
		}
		if model.OutputTokenLimit != 65536 || model.InputTokenLimit != 1048576 || model.Type != "gemini" || model.OwnedBy != "google" {
			t.Fatalf("%s = %+v", id, model)
		}
		count++
	}
	if name := models["gemini-nano-banana-3"].DisplayName; name != "Gemini Nano Banana 3" {
		t.Fatalf("gemini-nano-banana-3 display name = %q, want %q", name, "Gemini Nano Banana 3")
	}
	if len(models) != count || count != 18 {
		t.Fatalf("GetAgyPoolModels returned %d models, want %d (18)", len(models), count)
	}
}
