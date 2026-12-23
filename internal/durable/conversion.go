package durable

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/opencontainers/go-digest"
)

// A second entry must not charge another queue slot or return a staging ID
// before the first entry has a durable receipt. Never hold a connection while
// waiting on the file service. The caller supplies the admission deadline.
func (s *Store) reserveConversion(ctx context.Context, r *UploadReservation) (*BuildRecord, error) {
	for delay := 10 * time.Millisecond; ; delay = min(delay*2, 250*time.Millisecond) {
		var rec *BuildRecord
		var pending bool
		err := s.retryReadOnly(ctx, func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			var err error
			rec, err = s.admissionTx(ctx, func(tx pgx.Tx) (*BuildRecord, error) {
				pending = false
				// Serialize short reservations for the same scope and tag only.
				if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 1))", r.EntryScope+"\n"+r.Image); err != nil {
					return nil, err
				}
				var id, state string
				// Retain the row lock even for a duplicate. Its WAL record makes
				// this COMMIT wait for replication past the original admission.
				err := tx.QueryRow(ctx, `SELECT u.build_id,u.state FROM conversion_requests c
                    JOIN uploads u ON u.build_id=c.upload_id
                    WHERE c.entry_scope=$1 AND c.image=$2 FOR UPDATE OF u`, r.EntryScope, r.Image).Scan(&id, &state)
				if err != nil && !errors.Is(err, pgx.ErrNoRows) {
					return nil, err
				}
				switch state {
				case "staging":
					// Fence a crashed writer before replacing its reservation.
					tag, err := tx.Exec(ctx, `UPDATE uploads SET state='reaping',reap_after=now()
                        WHERE build_id=$1 AND expires_at<=clock_timestamp()`, id)
					if err != nil {
						return nil, err
					}
					if tag.RowsAffected() == 0 {
						pending = true
						return nil, nil
					}
				case "committed":
					previous, err := scanBuild(tx.QueryRow(ctx, selectBuild+` AND id=$1 AND entry_scope=$2 AND state IN ('queued','running')`, id, r.EntryScope))
					if err == nil {
						return previous, nil
					}
					if !errors.Is(err, pgx.ErrNoRows) {
						return nil, err
					}
				}
				// Start a fresh object lifetime after waiting for a crashed writer.
				r.ObjectKey = uploadObjectKey(r.BuildID, time.Now().Add(r.ExpiresIn))
				if err := reserveUpload(ctx, tx, *r); err != nil {
					return nil, err
				}
				_, err = tx.Exec(ctx, `INSERT INTO conversion_requests(entry_scope,image,upload_id) VALUES($1,$2,$3)
                    ON CONFLICT (entry_scope,image) DO UPDATE SET upload_id=EXCLUDED.upload_id`, r.EntryScope, r.Image, r.BuildID)
				return nil, err
			})
			return err
		})
		if err != nil || !pending {
			return rec, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (b *activeExecution) isConversion() bool {
	var opts struct {
		Conversion bool `json:"conversion"`
	}
	return b.push && b.imageType == "nydus" && json.Unmarshal(b.options, &opts) == nil && opts.Conversion
}

// Pin the checked manifest before the first Solve. A new owner must never
// silently follow a moved source tag after a crash or registry retry.
func (s *Store) PinConversionSource(ctx context.Context, l *ExecutionLease, source string) error {
	if _, err := digest.Parse(source); err != nil {
		return err
	}
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		if !b.isConversion() || b.stage != "" {
			return errors.New("invalid conversion checkpoint")
		}
		tag, err := tx.Exec(ctx, `UPDATE builds SET options=jsonb_set(options,'{source_digest}',to_jsonb($2::text))
            WHERE id=$1 AND (NOT (options ? 'source_digest') OR options->>'source_digest'=$2)`, b.id, source)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("conversion source already pinned")
		}
		return nil
	})
}

// SkipConversionPublication handles a sibling that appeared after preflight.
// Serialize with AdvancePublication. Never label a different digest as verified
// and never release a tag for which an earlier PUT might still be in flight.
func (s *Store) SkipConversionPublication(ctx context.Context, p Publication) (bool, error) {
	changed := false
	err := s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, `SELECT id FROM builds WHERE id=$1 AND publishing AND
            options @> '{"conversion":true}' AND deadline_at>clock_timestamp()
            AND cancel_requested_at IS NULL FOR NO KEY UPDATE`, p.ID).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM execution_outputs WHERE build_id=$1 AND stage='nydus'
            AND target=$2 AND digest=$3 AND phase='selected'`, id, p.Target, p.Digest)
		if err != nil || tag.RowsAffected() != 1 {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE builds SET publishing=false,state='succeeded',
            finished_at=clock_timestamp() WHERE id=$1`, id); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "DELETE FROM publication_targets WHERE build_id=$1", id)
		changed = err == nil
		return err
	})
	return changed, err
}
