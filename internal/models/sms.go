package models

import (
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type SMSRecord struct {
	ID          primitive.ObjectID `bson:"_id,omitempty" json:"id"`
	UserID      string             `bson:"user_id" json:"user_id"`
	PhoneNumber string             `bson:"phone_number" json:"phone_number"`
	Message     string             `bson:"message" json:"message"`
	Status      string             `bson:"status" json:"status"`
	CreatedAt   time.Time          `bson:"created_at" json:"created_at"`
}
