package schemameta

import "github.com/lychee-technology/forma/internal/schemaledger"

// RecordAdmitted records the generation the generation gate admitted each
// schema of the cache on. LoadMetadata records what its gate answered; a
// test that builds a cache by hand records what its fixture stands for.
func (mc *MetadataCache) RecordAdmitted(admitted map[int16]schemaledger.Generation) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if mc.admitted == nil {
		mc.admitted = make(map[int16]schemaledger.Generation, len(admitted))
	}
	for id, gen := range admitted {
		mc.admitted[id] = gen
	}
}

// AdmittedGeneration answers the generation the gate admitted schemaID on.
func (mc *MetadataCache) AdmittedGeneration(schemaID int16) (schemaledger.Generation, bool) {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	gen, ok := mc.admitted[schemaID]
	return gen, ok
}

// LoadedGeneration answers the number of the generation the gate admitted
// schemaID on: the generation a process built on this cache loaded, which
// the EAV-to-bound promotion's write fence holds every write to (#742).
func (mc *MetadataCache) LoadedGeneration(schemaID int16) (int64, bool) {
	gen, ok := mc.AdmittedGeneration(schemaID)
	return gen.Number, ok
}
