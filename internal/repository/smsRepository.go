package repository

import (
	"context"
	"time"

	"sms-store/internal/models"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type SMSRepository struct {
	collection *mongo.Collection
}

func NewSMSRepository(db *mongo.Database) *SMSRepository {
	return &SMSRepository{
		collection: db.Collection("messages"),
	}
}

func (r *SMSRepository) GetByUserID(
	ctx context.Context,
	userID string,
) ([]models.SMSRecord, error) {

	filter := bson.M{"user_id": userID}

	cursor, err := r.collection.Find(ctx, filter)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var records []models.SMSRecord
	if err := cursor.All(ctx, &records); err != nil {
		return nil, err
	}

	return records, nil
}

func (r *SMSRepository) Insert(ctx context.Context, rec models.SMSRecord) (primitive.ObjectID, error) {
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now().UTC()
	}
	res, err := r.collection.InsertOne(ctx, rec)
	if err != nil {
		return primitive.NilObjectID, err
	}
	oid, ok := res.InsertedID.(primitive.ObjectID)
	if !ok {
		return primitive.NilObjectID, nil
	}
	return oid, nil
}
