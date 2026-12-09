from django.db import models


class Notification(models.Model):
    event_id = models.CharField(max_length=36, unique=True)  # idempotency key
    booking_id = models.IntegerField()
    email = models.EmailField()
    event_type = models.CharField(max_length=50)
    subject = models.CharField(max_length=200)
    created_at = models.DateTimeField(auto_now_add=True)
