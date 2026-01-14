// mongo-init/init-sms-data.js
print(">>> Running mongo-init script: seeding smsdb.messages");

const dbName = 'smsdb';
const collName = 'messages';
const db = db.getSiblingDB(dbName);

db[collName].insertMany([
  {
    user_id: "user1",
    phone_number: "+919800000001",
    message: "Welcome to our service, user1!",
    status: "SUCCESS",
    created_at: new Date()
  },
  {
    user_id: "user1",
    phone_number: "+919800000001",
    message: "Your OTP is 123456",
    status: "SUCCESS",
    created_at: new Date(Date.now() - 1000 * 60 * 60) // 1 hour ago
  },
  {
    user_id: "user2",
    phone_number: "+919800000002",
    message: "Hello user2, promo code: SAVE20",
    status: "FAIL",
    created_at: new Date(Date.now() - 1000 * 60 * 5) // 5 minutes ago
  },
  {
    user_id: "user3",
    phone_number: "+919800000003",
    message: "Reminder: your subscription renews tomorrow",
    status: "SUCCESS",
    created_at: new Date(Date.now() - 1000 * 60 * 60 * 24) // 1 day ago
  }
]);

print(">>> Seed complete.");
