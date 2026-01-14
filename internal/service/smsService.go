package service

import (
	"context"

	"sms-store/internal/models"
	"sms-store/internal/repository"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type SMSService struct {
	repo *repository.SMSRepository
}

func NewSMSService(repo *repository.SMSRepository) *SMSService {
	return &SMSService{repo: repo}
}

func (s *SMSService) GetUserMessages(
	ctx context.Context,
	userID string,
) ([]models.SMSRecord, error) {

	return s.repo.GetByUserID(ctx, userID)
}

func (s *SMSService) SaveSMS(ctx context.Context, rec models.SMSRecord) (primitive.ObjectID, error) {
	return s.repo.Insert(ctx, rec)
}
