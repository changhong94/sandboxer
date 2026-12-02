package restore

import (
	"sync"
)

type shapeParameters struct {
	cpu                   int
	capacity, archiveBase uint64
	private               bool
}

// Keep only the scalar validation result, not another decoded device tree.
// This memo belongs to one credential/version-scoped immutable candidate.
// Different requested shapes must run the normal validator, not adopt the
// first caller's result. An invalid first caller cannot poison another shape.
type candidateShape struct {
	once       sync.Once
	parameters shapeParameters
	result     preparedShape
	err        error
}

func (s *candidateShape) resolve(parameters shapeParameters, validate func() (preparedShape, error)) (preparedShape, error) {
	s.once.Do(func() {
		s.parameters = parameters
		s.result, s.err = validate()
	})
	if s.parameters != parameters {
		return validate()
	}
	return s.result, s.err
}

func (p *PreparedSources) stagedShape(cpu int, capacity uint64) (preparedShape, error) {
	opts := p.opts
	opts.PrivateRAMFork = true
	validate := func() (preparedShape, error) {
		return resolvePreparedShapeReceipt(p.snapshot.ConfigJSON, p.snapshot.StateJSON,
			cpu, capacity, p.snapshot.ArchiveBase, opts, true)
	}
	if p.shared == nil {
		return validate()
	}
	return p.shared.shape.resolve(shapeParameters{cpu, capacity, p.snapshot.ArchiveBase, true}, validate)
}
