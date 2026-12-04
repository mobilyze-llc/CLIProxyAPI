package registry

var agyPoolFamilies = []struct {
	id, name    string
	levels      []string
	outputLimit int
}{
	{"gemini-4-hydrogen", "Gemini 4 Hydrogen", []string{"low", "medium", "high", "xhigh"}, 65536},
	{"gemini-4-neon", "Gemini 4 Neon", []string{"low", "medium", "high", "xhigh"}, 262144},
	{"gemini-4-carbon", "Gemini 4 Carbon", []string{"low", "medium", "high"}, 65536},
}

// GetAgyPoolModels returns the models the agy ACP sidecar serves: each family's base ID,
// which takes a thinking level, and one ID per level.
func GetAgyPoolModels() []*ModelInfo {
	var models []*ModelInfo
	for _, family := range agyPoolFamilies {
		base := agyPoolModel(family.id, family.name, family.outputLimit)
		base.Thinking = &ThinkingSupport{Levels: append([]string(nil), family.levels...)}
		models = append(models, base)
		for _, level := range family.levels {
			models = append(models, agyPoolModel(family.id+"-"+level, family.name+" ("+level+")", family.outputLimit))
		}
	}
	return models
}

func agyPoolModel(id, name string, outputLimit int) *ModelInfo {
	return &ModelInfo{
		ID:                         id,
		Object:                     "model",
		Created:                    1764806400,
		OwnedBy:                    "google",
		Type:                       "gemini",
		DisplayName:                name,
		Name:                       "models/" + id,
		InputTokenLimit:            1048576,
		OutputTokenLimit:           outputLimit,
		SupportedGenerationMethods: []string{"generateContent"},
		SupportedInputModalities:   []string{"TEXT", "IMAGE"},
		SupportedOutputModalities:  []string{"TEXT"},
	}
}
