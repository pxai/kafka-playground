from django.db import models


class Payment(models.Model):
    request_event_id = models.CharField(max_length=36, unique=True)  # idempotency key
    booking_id = models.IntegerField()
    email = models.EmailField()
    amount = models.DecimalField(max_digits=10, decimal_places=2)
    status = models.CharField(max_length=20)  # SUCCEEDED / FAILED
    reason = models.CharField(max_length=200, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
