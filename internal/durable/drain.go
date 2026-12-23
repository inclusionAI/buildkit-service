package durable

import (
	"context"
	"time"
)

// ScopeWork counts accepted work and outstanding external effects. It excludes
// uncommitted HTTP uploads, which each intake reports using its local counter.
type ScopeWork struct {
	Queued              int64 `json:"queued"`
	Running             int64 `json:"running"`
	Publishing          int64 `json:"publishing"`
	SuspectSolves       int64 `json:"suspect_solves"`
	UnknownPublications int64 `json:"unknown_publications"`
}

func (v ScopeWork) Idle() bool {
	return v == (ScopeWork{})
}

func (s *Store) ScopeWork(ctx context.Context, scope string) (ScopeWork, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var v ScopeWork
	err := s.pool.QueryRow(ctx, `SELECT
 count(*) FILTER(WHERE state='queued'),
 count(*) FILTER(WHERE state='running' AND NOT publishing),
 count(*) FILTER(WHERE publishing),count(*) FILTER(WHERE publication_unknown),
 (SELECT count(*) FROM execution_suspects q JOIN builds b ON b.id=q.build_id WHERE b.entry_scope=$1)
 FROM builds WHERE entry_scope=$1 AND (state IN ('queued','running') OR publication_unknown)`, scope).
		Scan(&v.Queued, &v.Running, &v.Publishing, &v.UnknownPublications, &v.SuspectSolves)
	return v, err
}
