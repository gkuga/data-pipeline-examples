package main

import (
	"context"
	"database/sql"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// drainInbox adds a 'ready' row for each inbox marker, one INSERT per page, and
// then deletes those markers. A marker is deleted only after its row is in, so
// a failure leaves it for the next pass.
func drainInbox(ctx context.Context, db *sql.DB, store *s3.Client) error {
	return listPages(ctx, store, inboxPrefix, "", func(markers []types.Object) error {
		rows := make([]readyRow, len(markers))
		ids := make([]types.ObjectIdentifier, len(markers))
		for i, m := range markers {
			rows[i] = readyRow{strings.TrimPrefix(*m.Key, inboxPrefix), *m.LastModified}
			ids[i] = types.ObjectIdentifier{Key: m.Key}
		}
		if err := insertReadyRows(ctx, db, rows); err != nil {
			return err
		}
		_, err := store.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(bucket),
			Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)},
		})
		return err
	})
}
