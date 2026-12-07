from django.db import models


class Booking(models.Model):
    PENDING, CONFIRMED, CANCELLED = "PENDING", "CONFIRMED", "CANCELLED"
    STATUSES = [(s, s) for s in (PENDING, CONFIRMED, CANCELLED)]

    room_id = models.IntegerField()
    room_name = models.CharField(max_length=200)
    guest_name = models.CharField(max_length=200)
    email = models.EmailField()
    nights = models.PositiveIntegerField()
    amount = models.DecimalField(max_digits=10, decimal_places=2)
    status = models.CharField(max_length=20, choices=STATUSES, default=PENDING)
    reason = models.CharField(max_length=200, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    def as_event(self):
        return {
            "booking_id": self.id,
            "room_id": self.room_id,
            "room_name": self.room_name,
            "guest_name": self.guest_name,
            "email": self.email,
            "nights": self.nights,
            "amount": str(self.amount),
            "status": self.status,
            "reason": self.reason,
        }
