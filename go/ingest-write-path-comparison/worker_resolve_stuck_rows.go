package main

import (
	"context"
	"database/sql"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// resolveStuckRows handles rows left in 'init' for over 10 seconds in patterns A and B.
// Such a row means the gateway stopped between the INSERT and the UPDATE: if the
// object exists the row is finished, otherwise it is dropped.
func resolveStuckRows(ctx context.Context, db *sql.DB, store *s3.Client) error {
	rows, err := db.QueryContext(ctx,
		`SELECT id, object_key FROM readings WHERE state = 'init' AND received_at < NOW(3) - INTERVAL 10 SECOND`)
	if err != nil {
		return err
	}
	type stuck struct {
		id  int64
		key sql.NullString
	}
	var found []stuck
	for rows.Next() {
		var s stuck
		if err := rows.Scan(&s.id, &s.key); err != nil {
			rows.Close()
			return err
		}
		found = append(found, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	for _, s := range found {
		key := s.key.String
		if !s.key.Valid {
			key = dbKey(s.id)
		}
		_, err := store.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		var notFound *types.NotFound
		switch {
		case err == nil:
			_, err = db.ExecContext(ctx,
				`UPDATE readings SET object_key = ?, state = 'ready', ready_at = NOW(3) WHERE id = ?`, key, s.id)
		case errors.As(err, &notFound):
			_, err = db.ExecContext(ctx, `DELETE FROM readings WHERE id = ? AND state = 'init'`, s.id)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
