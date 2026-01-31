// Package mongodb provides event repository implementation.
package mongodb

import (
	"context"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/domain/event"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// EventRepository implements the event.Repository interface.
type EventRepository struct {
	collection *mongo.Collection
}

// NewEventRepository creates a new event repository.
func NewEventRepository(client *Client) *EventRepository {
	return &EventRepository{
		collection: client.Collection("events"),
	}
}

// Save persists a single event.
func (r *EventRepository) Save(ctx context.Context, evt *event.Event) error {
	_, err := WithMetrics("insert", "events", func() (*mongo.InsertOneResult, error) {
		return r.collection.InsertOne(ctx, evt)
	})
	return err
}

// SaveBatch persists multiple events.
func (r *EventRepository) SaveBatch(ctx context.Context, events []*event.Event) error {
	if len(events) == 0 {
		return nil
	}

	docs := make([]interface{}, len(events))
	for i, evt := range events {
		docs[i] = evt
	}

	opts := options.InsertMany().SetOrdered(false) // Continue on duplicate errors

	_, err := WithMetrics("insert_many", "events", func() (*mongo.InsertManyResult, error) {
		return r.collection.InsertMany(ctx, docs, opts)
	})

	// Ignore duplicate key errors for idempotent writes
	if mongo.IsDuplicateKeyError(err) {
		return nil
	}

	return err
}

// FindByID retrieves an event by its ID.
func (r *EventRepository) FindByID(ctx context.Context, id string) (*event.Event, error) {
	var evt event.Event

	_, err := WithMetrics("find_one", "events", func() (*event.Event, error) {
		err := r.collection.FindOne(ctx, bson.M{"event_id": id}).Decode(&evt)
		return &evt, err
	})

	if err == mongo.ErrNoDocuments {
		return nil, event.ErrEventNotFound
	}
	if err != nil {
		return nil, err
	}

	return &evt, nil
}

// FindByPartitionAndOffset retrieves an event by partition and offset.
func (r *EventRepository) FindByPartitionAndOffset(ctx context.Context, partition int, offset int64) (*event.Event, error) {
	var evt event.Event

	filter := bson.M{
		"partition": partition,
		"offset":    offset,
	}

	_, err := WithMetrics("find_one", "events", func() (*event.Event, error) {
		err := r.collection.FindOne(ctx, filter).Decode(&evt)
		return &evt, err
	})

	if err == mongo.ErrNoDocuments {
		return nil, event.ErrEventNotFound
	}
	if err != nil {
		return nil, err
	}

	return &evt, nil
}

// FindByTimeRange retrieves events within a time range.
func (r *EventRepository) FindByTimeRange(ctx context.Context, query event.TimeRangeQuery) ([]*event.Event, error) {
	filter := bson.M{
		"timestamp": bson.M{
			"$gte": time.UnixMilli(query.StartTime),
			"$lte": time.UnixMilli(query.EndTime),
		},
	}

	if query.Partition != nil {
		filter["partition"] = *query.Partition
	}
	if query.Source != "" {
		filter["source"] = query.Source
	}

	opts := options.Find().
		SetLimit(int64(query.Limit)).
		SetSkip(int64(query.Offset))

	if query.OrderByDesc {
		opts.SetSort(bson.D{{Key: "timestamp", Value: -1}})
	} else {
		opts.SetSort(bson.D{{Key: "timestamp", Value: 1}})
	}

	cursor, err := WithMetrics("find", "events", func() (*mongo.Cursor, error) {
		return r.collection.Find(ctx, filter, opts)
	})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var events []*event.Event
	if err := cursor.All(ctx, &events); err != nil {
		return nil, err
	}

	return events, nil
}

// FindByType retrieves events of a specific type within a time range.
func (r *EventRepository) FindByType(ctx context.Context, query event.TypeQuery) ([]*event.Event, error) {
	filter := bson.M{
		"type": query.EventType,
		"timestamp": bson.M{
			"$gte": time.UnixMilli(query.StartTime),
			"$lte": time.UnixMilli(query.EndTime),
		},
	}

	if query.Source != "" {
		filter["source"] = query.Source
	}

	opts := options.Find().
		SetLimit(int64(query.Limit)).
		SetSkip(int64(query.Offset)).
		SetSort(bson.D{{Key: "timestamp", Value: -1}})

	cursor, err := WithMetrics("find", "events", func() (*mongo.Cursor, error) {
		return r.collection.Find(ctx, filter, opts)
	})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var events []*event.Event
	if err := cursor.All(ctx, &events); err != nil {
		return nil, err
	}

	return events, nil
}

// Count returns the total number of events matching criteria.
func (r *EventRepository) Count(ctx context.Context, query event.CountQuery) (int64, error) {
	filter := bson.M{}

	if query.EventType != "" {
		filter["type"] = query.EventType
	}
	if query.Source != "" {
		filter["source"] = query.Source
	}
	if query.StartTime > 0 || query.EndTime > 0 {
		timeFilter := bson.M{}
		if query.StartTime > 0 {
			timeFilter["$gte"] = time.UnixMilli(query.StartTime)
		}
		if query.EndTime > 0 {
			timeFilter["$lte"] = time.UnixMilli(query.EndTime)
		}
		filter["timestamp"] = timeFilter
	}

	count, err := WithMetrics("count", "events", func() (int64, error) {
		return r.collection.CountDocuments(ctx, filter)
	})

	return count, err
}

// GetLatestOffset returns the latest offset for a partition.
func (r *EventRepository) GetLatestOffset(ctx context.Context, partition int) (int64, error) {
	var result struct {
		Offset int64 `bson:"offset"`
	}

	opts := options.FindOne().
		SetSort(bson.D{{Key: "offset", Value: -1}}).
		SetProjection(bson.M{"offset": 1})

	err := r.collection.FindOne(ctx, bson.M{"partition": partition}, opts).Decode(&result)
	if err == mongo.ErrNoDocuments {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	return result.Offset, nil
}

// DeleteOlderThan removes events older than the specified timestamp.
func (r *EventRepository) DeleteOlderThan(ctx context.Context, before int64) (int64, error) {
	filter := bson.M{
		"received_at": bson.M{
			"$lt": time.UnixMilli(before),
		},
	}

	result, err := WithMetrics("delete_many", "events", func() (*mongo.DeleteResult, error) {
		return r.collection.DeleteMany(ctx, filter)
	})
	if err != nil {
		return 0, err
	}

	return result.DeletedCount, nil
}

// OffsetRepository implements the event.OffsetRepository interface.
type OffsetRepository struct {
	collection *mongo.Collection
}

// NewOffsetRepository creates a new offset repository.
func NewOffsetRepository(client *Client) *OffsetRepository {
	return &OffsetRepository{
		collection: client.Collection("offsets"),
	}
}

// GetOffset retrieves the committed offset for a consumer group and partition.
func (r *OffsetRepository) GetOffset(ctx context.Context, group string, partition int) (int64, error) {
	var result struct {
		Offset int64 `bson:"offset"`
	}

	filter := bson.M{
		"group":     group,
		"partition": partition,
	}

	err := r.collection.FindOne(ctx, filter).Decode(&result)
	if err == mongo.ErrNoDocuments {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	return result.Offset, nil
}

// SetOffset commits an offset for a consumer group and partition.
func (r *OffsetRepository) SetOffset(ctx context.Context, group string, partition int, offset int64) error {
	filter := bson.M{
		"group":     group,
		"partition": partition,
	}

	update := bson.M{
		"$set": bson.M{
			"offset":     offset,
			"updated_at": time.Now().UTC(),
		},
	}

	opts := options.Update().SetUpsert(true)

	_, err := WithMetrics("update_one", "offsets", func() (*mongo.UpdateResult, error) {
		return r.collection.UpdateOne(ctx, filter, update, opts)
	})

	return err
}

// GetAllOffsets retrieves all committed offsets for a consumer group.
func (r *OffsetRepository) GetAllOffsets(ctx context.Context, group string) (map[int]int64, error) {
	cursor, err := WithMetrics("find", "offsets", func() (*mongo.Cursor, error) {
		return r.collection.Find(ctx, bson.M{"group": group})
	})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	offsets := make(map[int]int64)
	for cursor.Next(ctx) {
		var doc struct {
			Partition int   `bson:"partition"`
			Offset    int64 `bson:"offset"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		offsets[doc.Partition] = doc.Offset
	}

	return offsets, cursor.Err()
}

// DeleteOffsets removes all offsets for a consumer group.
func (r *OffsetRepository) DeleteOffsets(ctx context.Context, group string) error {
	_, err := WithMetrics("delete_many", "offsets", func() (*mongo.DeleteResult, error) {
		return r.collection.DeleteMany(ctx, bson.M{"group": group})
	})
	return err
}
