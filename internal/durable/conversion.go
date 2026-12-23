package durable

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/opencontainers/go-digest"
)

// ErrConversionActive acknowledges work owned by a different entry without
// exposing its build or file identifiers.
var ErrConversionActive = errors.New("conversion already active in another scope")

var errConversionConfirming = errors.New("conversion awaiting publication confirmation")

// A second entry must not charge another queue slot or return a staging ID
// before the first entry has a durable receipt. Never hold a connection while
// waiting on the file service. The caller supplies the admission deadline.
func (s *Store) reserveConversion(ctx context.Context, r *UploadReservation, key string) (*BuildRecord, error) {
	for delay := 10 * time.Millisecond; ; delay = min(delay*2, 250*time.Millisecond) {
		var rec *BuildRecord
		var pending bool
		err := s.retryReadOnly(ctx, func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			var err error
			rec, err = s.admissionTx(ctx, func(tx pgx.Tx) (*BuildRecord, error) {
				pending = false
				// Only the reservation uses the shared (empty) namespace.
				// The build and upload retain their original entry scope.
				if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 1))", key); err != nil {
					return nil, err
				}
				var id, state string
				// Retain the row lock even for a duplicate. Its WAL record makes
				// this COMMIT wait for replication past the original admission.
				err := tx.QueryRow(ctx, `SELECT u.build_id,u.state FROM conversion_requests c
                    JOIN uploads u ON u.build_id=c.upload_id
                    WHERE c.entry_scope='' AND c.image=$1 FOR UPDATE OF u`, key).Scan(&id, &state)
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
					previous, err := scanBuild(tx.QueryRow(ctx, selectBuild+` AND id=$1 AND (state IN ('queued','running') OR publishing) AND deadline_at>clock_timestamp()`, id))
					if err == nil {
						return previous, nil
					}
					if !errors.Is(err, pgx.ErrNoRows) {
						return nil, err
					}
					if err := retireExpiredConversion(ctx, tx, id); err != nil {
						return nil, err
					}
				}
				// Start a fresh object lifetime after waiting for a crashed writer.
				r.ObjectKey = uploadObjectKey(r.BuildID, time.Now().Add(r.ExpiresIn))
				if err := reserveUpload(ctx, tx, *r); err != nil {
					return nil, err
				}
				_, err = tx.Exec(ctx, `INSERT INTO conversion_requests(entry_scope,image,upload_id) VALUES('',$1,$2)
                    ON CONFLICT (entry_scope,image) DO UPDATE SET upload_id=EXCLUDED.upload_id`, key, r.BuildID)
				return nil, err
			})
			return err
		})
		if err == nil && rec != nil && rec.EntryScope != r.EntryScope {
			return nil, ErrConversionActive
		}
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

// The original scope may be offline. Retire only this expired conversion
// under its admission key, before charging the replacement to the queue.
func retireExpiredConversion(ctx context.Context, tx pgx.Tx, id string) error {
	var owned, publishing bool
	err := tx.QueryRow(ctx, `SELECT execution_owner IS NOT NULL, publishing
		FROM builds WHERE id=$1 AND options @> '{"conversion":true}'
		AND deadline_at<=clock_timestamp() AND (state IN ('queued','running') OR publishing)
		FOR NO KEY UPDATE`, id).Scan(&owned, &publishing)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	switch {
	case publishing:
		// Check for a pending PUT after locking the build against AdvancePublication.
		tag, err := tx.Exec(ctx, expireConversionPublication, id)
		if err == nil && tag.RowsAffected() == 0 {
			return errConversionConfirming
		}
		return err
	case owned:
		b, err := lockExecution(ctx, tx, id)
		if err != nil {
			return err
		}
		outcome := ExecutionCanceled
		if b.stage != "" {
			// Preserve suspect worker capacity until the old Solve is reconciled.
			outcome = ExecutionUncertain
		}
		return b.finish(ctx, tx, outcome, "execution deadline exceeded", 0)
	default:
		_, err = tx.Exec(ctx, `UPDATE builds SET state='canceled',finished_at=clock_timestamp(),
			error='context deadline exceeded' WHERE id=$1`, id)
	}
	return err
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

// SkipConversionPublication accepts a verified alternative without claiming
// our output was verified. Only immutable referrers can coexist after a PUT.
// A tag must still be in the selected phase.
func (s *Store) SkipConversionPublication(ctx context.Context, p Publication) (bool, error) {
	changed := false
	err := s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, `SELECT id FROM builds WHERE id=$1 AND publishing AND
            options @> '{"conversion":true}' AND cancel_requested_at IS NULL AND
            (($2='selected' AND deadline_at>clock_timestamp()) OR
             ($2='sending' AND options->>'referrer_digest'=$3 AND deadline_at+interval '45 seconds'>clock_timestamp()))
            FOR NO KEY UPDATE`, p.ID, p.Phase, p.Referrer).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM execution_outputs WHERE build_id=$1 AND stage='nydus'
            AND target=$2 AND digest=$3 AND phase=$4`, id, p.Target, p.Digest, p.Phase)
		if err != nil || tag.RowsAffected() != 1 {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE builds SET publishing=false,state='succeeded',
            finished_at=clock_timestamp() WHERE id=$1`, id); err != nil {
			return err
		}
		changed = true
		return nil
	})
	return changed, err
}

// RejectReferrer releases only a definitively denied first PUT. A later
// denial cannot rule out an earlier write whose receipt was lost.
func (s *Store) RejectReferrer(ctx context.Context, p Publication, detail string, info BuildFailureInfo) error {
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE builds b SET publishing=false,
            state='failed',finished_at=clock_timestamp(),error=$3,failure_info=$4
            WHERE id=$1 AND publishing AND options->>'referrer_digest'=$2 AND EXISTS (
                SELECT 1 FROM execution_outputs o WHERE o.build_id=b.id AND o.stage='nydus'
                AND o.phase='sending' AND o.send_count=1)`, p.ID, p.Referrer, detail, info)
		return err
	})
}
