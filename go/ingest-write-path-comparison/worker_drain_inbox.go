package main

import (
	"context"
	"database/sql"
	"io"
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
		return deleteObjects(ctx, store, ids)
	})
}

// drainInboxBatches is drainInbox for pattern E_Batch, whose markers hold the
// keys in their body instead of their name, so each marker needs a GET.
func drainInboxBatches(ctx context.Context, db *sql.DB, store *s3.Client) error {
	return listPages(ctx, store, inboxPrefix, "", func(markers []types.Object) error {
		var rows []readyRow
		ids := make([]types.ObjectIdentifier, len(markers))
		for i, m := range markers {
			body, err := getObject(ctx, store, *m.Key)
			if err != nil {
				return err
			}
			for _, key := range strings.Split(string(body), "\n") {
				rows = append(rows, readyRow{key, *m.LastModified})
			}
			ids[i] = types.ObjectIdentifier{Key: m.Key}
		}
		if err := insertReadyRows(ctx, db, rows); err != nil {
			return err
		}
		return deleteObjects(ctx, store, ids)
	})
}

func getObject(ctx context.Context, store *s3.Client, key string) ([]byte, error) {
	out, err := store.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return nil, err
	}
	defer out.Body.Close()
	return io.ReadAll(out.Body)
}

func deleteObjects(ctx context.Context, store *s3.Client, ids []types.ObjectIdentifier) error {
	_, err := store.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: aws.String(bucket),
		Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)},
	})
	return err
}
